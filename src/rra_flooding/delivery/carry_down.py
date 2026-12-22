"""Put a delivered option on a more detailed location hierarchy.

A delivery (``notebooks/EOD_results/create_df_backbone.ipynb``) is made on FHS
locations. In it every most-detailed FHS location has a treatment: the
adjustment its values are read from, the climate models left out of its mean,
and, for a listed few, a value of zero. This module applies the same
treatments to every location of a hierarchy that goes further down
(``lsae_1285``, to admin 2):

- a location that is a most-detailed delivered location, or sits below one,
  takes that location's treatment, applied to its own per-model values;
- a location above a treatment that differs from the default is the sum of
  its children, as in the delivery;
- every other location keeps the default adjustment and all models.

Because all locations below a delivered location keep the same models, the
values below it sum to the delivered value. ``compare_with_delivery`` checks
that, and nothing is written when it fails.
"""

from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path

import click
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

MODELS = (
    "ACCESS-CM2",
    "EC-Earth3",
    "INM-CM5-0",
    "MIROC6",
    "IPSL-CM6A-LR",
    "NorESM2-MM",
    "MRI-ESM2-0",
)
SCENARIOS = ("ssp126", "ssp245", "ssp585")

# The adjustment a location has when the delivery made no choice for it
DEFAULT_ADJUSTMENT = "shifted0.1"

# Years up to and including this one are labelled "historical" and are read
# from HISTORICAL_SCENARIO for every scenario; later years are read from, and
# labelled with, their own scenario.
LAST_HISTORICAL_YEAR = 2023
HISTORICAL_SCENARIO = "ssp245"
HISTORICAL_LABEL = "historical"

# Labels the delivery gives a parent that is the sum of its children
MIXED_ADJUSTMENT = "mixed"
FROM_CHILDREN_METHOD = "from_children"

VALUE_PREFIX = "people_flood_days_"
MEAN_COLUMN = "people_flood_days_mean"
PER_CAPITA_COLUMN = "people_flood_days_mean_per_capita"
KEYS = ["location_id", "year_id"]

RESULT_FILE_TEMPLATE = "fldfrc_{adjustment}_sum_{scenario}_{model}_r1i1p1f1.parquet"


def model_columns(models: Sequence[str]) -> list[str]:
    """Names of the per-model value columns, in model order."""
    return [f"{VALUE_PREFIX}{model}" for model in models]


def _none_where_missing(labels: pd.Series) -> pd.Series:
    """Labels as an object column in which every missing value is ``None``.

    A location without a method has ``None`` in the delivery; NaN would compare
    unequal to it and would not be written as a missing string.
    """
    values = [label if pd.notna(label) else None for label in labels]
    return pd.Series(values, index=labels.index, dtype=object)


def extract_treatments(delivered: pd.DataFrame, models: Sequence[str]) -> pd.DataFrame:
    """Read the treatment of every most-detailed location from a delivered file.

    A model counts as dropped where its column is missing in every row of the
    location. The delivery applies one treatment to all years and scenarios of
    a location, so anything that varies within a location is an error.

    Returns one row per most-detailed location: ``location_id``,
    ``adjustment``, ``method`` and ``dropped`` (tuple of model names).
    """
    value_columns = model_columns(models)
    has_parent = delivered["parent_id"] != delivered["location_id"]
    parent_ids = set(delivered.loc[has_parent, "parent_id"])
    leaves = delivered.loc[~delivered["location_id"].isin(parent_ids)]
    by_location = leaves.groupby("location_id", sort=True)

    label_counts = by_location[["adjustment", "method"]].nunique(dropna=False)
    varying = label_counts.index[(label_counts > 1).any(axis=1)].tolist()
    if varying:
        msg = f"adjustment or method varies within delivered locations {varying}"
        raise ValueError(msg)

    missing = leaves[value_columns].isna().groupby(leaves["location_id"], sort=True)
    always_missing = missing.all()
    partly_missing = always_missing.index[
        (always_missing != missing.any()).any(axis=1)
    ].tolist()
    if partly_missing:
        msg = f"a model is missing in some rows only for delivered locations {partly_missing}"
        raise ValueError(msg)

    treatments = by_location[["adjustment", "method"]].first()
    treatments["method"] = _none_where_missing(treatments["method"])
    mixed = treatments.index[treatments["adjustment"] == MIXED_ADJUSTMENT].tolist()
    if mixed:
        msg = f"most-detailed delivered locations are labelled '{MIXED_ADJUSTMENT}': {mixed}"
        raise ValueError(msg)
    treatments["dropped"] = [
        tuple(
            model
            for model, column in zip(models, value_columns, strict=True)
            if always_missing.at[location_id, column]
        )
        for location_id in treatments.index
    ]
    return treatments.reset_index()


def assign_treatments(
    hierarchy: pd.DataFrame,
    treatments: pd.DataFrame,
    default_adjustment: str = DEFAULT_ADJUSTMENT,
    zero_out_location_ids: Iterable[int] = (),
) -> pd.DataFrame:
    """Give every location of ``hierarchy`` a treatment.

    ``treatments`` holds the delivered most-detailed locations (the carriers).
    A location with a carrier on its path to the top, itself included, takes
    the carrier's treatment. A location above a carrier whose treatment
    differs from the default becomes the sum of its children. Any other
    location gets the default.

    Returns one row per location: ``location_id``, ``parent_id``, ``level``,
    ``carrier_id`` (missing where no carrier applies), ``adjustment``,
    ``method``, ``dropped``, ``zero_out`` and ``from_children``.
    """
    carriers = {
        row.location_id: (row.adjustment, row.method, tuple(row.dropped))
        for row in treatments.itertuples(index=False)
    }
    zero_out_ids = set(zero_out_location_ids)
    unknown = sorted(set(carriers) - set(hierarchy["location_id"]))
    if unknown:
        msg = f"{len(unknown)} delivered most-detailed locations are not in the hierarchy: {unknown}"
        raise ValueError(msg)
    not_carriers = sorted(zero_out_ids - set(carriers))
    if not_carriers:
        msg = f"zero-out locations are not most-detailed delivered locations: {not_carriers}"
        raise ValueError(msg)
    swapped_ids = {
        location_id
        for location_id, (adjustment, _, dropped) in carriers.items()
        if adjustment != default_adjustment or dropped or location_id in zero_out_ids
    }

    carrier_of: dict[int, int] = {}
    above_swap: set[int] = set()
    for location_id, path_text in zip(
        hierarchy["location_id"], hierarchy["path_to_top_parent"], strict=True
    ):
        path = [int(part) for part in str(path_text).split(",")]
        on_path = [part for part in path if part in carriers]
        if len(on_path) > 1:
            msg = f"location {location_id} sits under more than one delivered most-detailed location: {on_path}"
            raise ValueError(msg)
        if on_path:
            carrier_of[location_id] = on_path[0]
            if on_path[0] in swapped_ids:
                above_swap.update(path[: path.index(on_path[0])])

    rows = []
    for location_id, parent_id, level in zip(
        hierarchy["location_id"],
        hierarchy["parent_id"],
        hierarchy["level"],
        strict=True,
    ):
        carrier_id = carrier_of.get(location_id)
        if carrier_id is not None:
            adjustment, method, dropped = carriers[carrier_id]
            zero_out, from_children = carrier_id in zero_out_ids, False
        elif location_id in above_swap:
            adjustment, method, dropped = MIXED_ADJUSTMENT, FROM_CHILDREN_METHOD, ()
            zero_out, from_children = False, True
        else:
            adjustment, method, dropped = default_adjustment, None, ()
            zero_out, from_children = False, False
        rows.append(
            (
                location_id,
                parent_id,
                level,
                carrier_id,
                adjustment,
                method,
                dropped,
                zero_out,
                from_children,
            )
        )
    assignment = pd.DataFrame(
        rows,
        columns=[
            "location_id",
            "parent_id",
            "level",
            "carrier_id",
            "adjustment",
            "method",
            "dropped",
            "zero_out",
            "from_children",
        ],
    )
    assignment["carrier_id"] = assignment["carrier_id"].astype("Int64")
    assignment["method"] = _none_where_missing(assignment["method"])
    return assignment


def source_adjustments(assignment: pd.DataFrame, default_adjustment: str) -> pd.Series:
    """Adjustment each location's per-model values are read from, by location.

    A location that is the sum of its children keeps per-model values from the
    default adjustment, as its row does in the delivery.
    """
    source = assignment.set_index("location_id")["adjustment"]
    return source.where(source != MIXED_ADJUSTMENT, default_adjustment)


def read_model_values(
    results_dir: Path,
    adjustment: str,
    scenario: str,
    models: Sequence[str],
    min_year: int,
    location_ids: Iterable[int] | None = None,
) -> pd.DataFrame:
    """Read per-model people flood days for one adjustment and scenario.

    Returns a frame indexed by (location_id, year_id) with one float32 column
    per model. A missing value is read as zero, as the delivery does: values
    are missing where a location has no population in a year.
    """
    filters: list[tuple[str, str, object]] = [("year_id", ">=", min_year)]
    if location_ids is not None:
        filters.append(("location_id", "in", sorted(int(i) for i in location_ids)))
    index: pd.MultiIndex | None = None
    columns: dict[str, np.ndarray] = {}
    for model in models:
        path = Path(results_dir) / RESULT_FILE_TEMPLATE.format(
            adjustment=adjustment, scenario=scenario, model=model
        )
        table = pd.read_parquet(
            path, columns=[*KEYS, "people_flood_days"], filters=filters
        ).set_index(KEYS)
        if not table.index.is_unique:
            msg = f"{path} has more than one row for a location and year"
            raise ValueError(msg)
        if index is None:
            index = table.index
        elif not table.index.equals(index):
            msg = f"{path} does not hold the same locations and years as the files of the other models"
            raise ValueError(msg)
        columns[f"{VALUE_PREFIX}{model}"] = (
            table["people_flood_days"].fillna(0.0).to_numpy(dtype="float32")
        )
    return pd.DataFrame(columns, index=index)


def read_population(
    results_dir: Path, adjustment: str, scenario: str, model: str, min_year: int
) -> pd.Series:
    """Read population by (location_id, year_id) from one results file.

    Population is the same in every model and adjustment file of a scenario,
    so one file is enough.
    """
    path = Path(results_dir) / RESULT_FILE_TEMPLATE.format(
        adjustment=adjustment, scenario=scenario, model=model
    )
    table = pd.read_parquet(
        path, columns=[*KEYS, "population"], filters=[("year_id", ">=", min_year)]
    ).set_index(KEYS)
    return table["population"].fillna(0.0).astype("float32")


def blend_model_values(
    values_by_adjustment: Mapping[str, pd.DataFrame],
    assignment: pd.DataFrame,
    models: Sequence[str],
    default_adjustment: str = DEFAULT_ADJUSTMENT,
) -> pd.DataFrame:
    """Build the per-model columns of every location from its treatment.

    Each location's values come from the frame of its adjustment. Dropped
    models are set to missing and zero-out locations to zero, in that order,
    as in the delivery.
    """
    value_columns = model_columns(models)
    blended = values_by_adjustment[default_adjustment][value_columns].copy()
    locations = blended.index.get_level_values("location_id")
    absent = sorted(set(assignment["location_id"]) - set(locations))
    if absent:
        msg = f"{len(absent)} hierarchy locations have no {default_adjustment} values: {absent[:20]}"
        raise ValueError(msg)

    source = source_adjustments(assignment, default_adjustment)
    for adjustment in sorted(set(source) - {default_adjustment}):
        rows = locations.isin(source.index[source == adjustment])
        wanted = blended.index[rows]
        alternate = values_by_adjustment[adjustment]
        not_found = wanted.difference(alternate.index)
        if len(not_found) > 0:
            msg = f"{len(not_found)} location-years have no {adjustment} values, e.g. {not_found[:5].tolist()}"
            raise ValueError(msg)
        blended.loc[rows, value_columns] = alternate.reindex(wanted)[
            value_columns
        ].to_numpy()

    has_dropped = assignment["dropped"].map(len) > 0
    for dropped in sorted(set(assignment.loc[has_dropped, "dropped"])):
        # map, not ==: comparing a column of tuples with a tuple compares element by element
        same_dropped = assignment["dropped"].map(
            lambda value, target=dropped: value == target
        )
        location_ids = assignment.loc[same_dropped, "location_id"]
        blended.loc[locations.isin(location_ids), model_columns(dropped)] = np.nan

    zero_ids = assignment.loc[assignment["zero_out"], "location_id"]
    blended.loc[locations.isin(zero_ids), value_columns] = 0.0
    return blended


def add_model_mean(frame: pd.DataFrame, models: Sequence[str]) -> pd.DataFrame:
    """Add the mean over the models a row still has."""
    out = frame.copy()
    out[MEAN_COLUMN] = (
        out[model_columns(models)].astype("float64").mean(axis=1, skipna=True)
    )
    return out


def roll_up_from_children(
    frame: pd.DataFrame, assignment: pd.DataFrame
) -> pd.DataFrame:
    """Replace the mean of every ``from_children`` location by the sum of its children.

    ``frame`` is indexed by (location_id, year_id). Deeper parents are filled
    first, so a parent of parents sums values that are already rolled up.
    """
    out = frame.copy()
    locations = out.index.get_level_values("location_id")
    years = out.index.get_level_values("year_id")
    is_child = assignment["parent_id"] != assignment["location_id"]
    parents = assignment.loc[assignment["from_children"]].sort_values(
        "level", ascending=False
    )
    for parent_id in parents["location_id"]:
        child_ids = assignment.loc[
            is_child & (assignment["parent_id"] == parent_id), "location_id"
        ]
        child_rows = locations.isin(child_ids)
        child_sum = out.loc[child_rows, MEAN_COLUMN].groupby(years[child_rows]).sum()
        parent_rows = locations == parent_id
        out.loc[parent_rows, MEAN_COLUMN] = years[parent_rows].map(child_sum).to_numpy()
    return out


def add_per_capita(frame: pd.DataFrame) -> pd.DataFrame:
    """Add mean people flood days per person; missing where population is zero."""
    out = frame.copy()
    population = out["population"].astype("float64")
    out[PER_CAPITA_COLUMN] = (out[MEAN_COLUMN] / population).where(population != 0)
    return out


def label_scenarios(
    frames: Mapping[str, pd.DataFrame],
    historical_scenario: str,
    last_historical_year: int,
    first_year: int,
) -> pd.DataFrame:
    """Stack the scenario frames into one, with historical years taken once.

    Years through ``last_historical_year`` come from ``historical_scenario``
    only and are labelled ``historical``; later years come from every scenario
    under its own name. Years before ``first_year`` are left out.
    """
    historical = frames[historical_scenario]
    parts = [
        historical.loc[historical["year_id"] <= last_historical_year].assign(
            scenario=HISTORICAL_LABEL
        )
    ]
    parts.extend(
        frame.loc[frame["year_id"] > last_historical_year].assign(scenario=scenario)
        for scenario, frame in frames.items()
    )
    stacked = pd.concat(parts, ignore_index=True)
    stacked = stacked.loc[stacked["year_id"] >= first_year]
    return stacked.sort_values(["year_id", "scenario", "location_id"]).reset_index(
        drop=True
    )


def build_scenario_frame(
    results_dir: Path,
    scenario: str,
    assignment: pd.DataFrame,
    models: Sequence[str],
    default_adjustment: str,
    min_year: int,
) -> pd.DataFrame:
    """Compute every location's treated values for one scenario, from ``min_year`` on."""
    source = source_adjustments(assignment, default_adjustment)
    values = {
        default_adjustment: read_model_values(
            results_dir, default_adjustment, scenario, models, min_year
        )
    }
    for adjustment in sorted(set(source) - {default_adjustment}):
        values[adjustment] = read_model_values(
            results_dir,
            adjustment,
            scenario,
            models,
            min_year,
            location_ids=source.index[source == adjustment],
        )
    frame = blend_model_values(values, assignment, models, default_adjustment)
    population = read_population(
        results_dir, default_adjustment, scenario, models[0], min_year
    )
    if not population.index.equals(frame.index):
        msg = f"population and flood values of {scenario} do not hold the same locations and years"
        raise ValueError(msg)
    frame.insert(0, "population", population.to_numpy())
    frame = add_model_mean(frame, models)
    frame = roll_up_from_children(frame, assignment)
    frame = add_per_capita(frame)
    labels = assignment.set_index("location_id")[["adjustment", "method"]]
    return frame.join(labels, on="location_id").reset_index()


def comparable_locations(delivered: pd.DataFrame, hierarchy: pd.DataFrame) -> list[int]:
    """Delivered locations whose rows the result has to reproduce.

    These are the delivered locations that exist in the hierarchy and are
    either most-detailed in the delivery or have the same children in both. A
    parent with other children in the hierarchy (Global, whose children there
    are countries the delivery does not hold) sums something else.
    """

    def children(frame: pd.DataFrame) -> dict[int, frozenset[int]]:
        pairs = frame.loc[
            frame["parent_id"] != frame["location_id"], ["location_id", "parent_id"]
        ].drop_duplicates()
        return pairs.groupby("parent_id")["location_id"].agg(frozenset).to_dict()

    delivered_children = children(delivered)
    hierarchy_children = children(hierarchy)
    shared = sorted(set(delivered["location_id"]) & set(hierarchy["location_id"]))
    return [
        location_id
        for location_id in shared
        if location_id not in delivered_children
        or delivered_children[location_id] == hierarchy_children.get(location_id)
    ]


def compare_with_delivery(
    result: pd.DataFrame,
    delivered: pd.DataFrame,
    hierarchy: pd.DataFrame,
    models: Sequence[str],
    historical_scenario: str = HISTORICAL_SCENARIO,
    rtol: float = 1e-5,
) -> pd.DataFrame:
    """Check that the result reproduces the delivered rows of comparable locations.

    A ``historical`` row is matched on the scenario it was read from, so the
    two files may place the last historical year differently. Every result row
    of a comparable location must have a delivered row with the same values
    and labels; otherwise a ``ValueError`` lists what differs.

    Returns one row per compared column with the number of rows compared and
    the largest relative difference.
    """
    location_ids = comparable_locations(delivered, hierarchy)

    def keyed(frame: pd.DataFrame) -> pd.DataFrame:
        subset = frame.loc[frame["location_id"].isin(location_ids)]
        source = subset["scenario"].where(
            subset["scenario"] != HISTORICAL_LABEL, historical_scenario
        )
        return subset.assign(source_scenario=source)

    keys = [*KEYS, "source_scenario"]
    merged = keyed(result).merge(
        keyed(delivered),
        on=keys,
        how="left",
        suffixes=("", "_delivered"),
        indicator=True,
        validate="one_to_one",
    )
    unmatched = int((merged["_merge"] != "both").sum())
    if unmatched:
        msg = f"{unmatched} result rows of delivered locations have no delivered row to compare with"
        raise ValueError(msg)

    problems = []
    summary = []
    for column in [
        "population",
        *model_columns(models),
        MEAN_COLUMN,
        PER_CAPITA_COLUMN,
    ]:
        ours = merged[column].to_numpy(dtype="float64")
        theirs = merged[f"{column}_delivered"].to_numpy(dtype="float64")
        close = np.isclose(ours, theirs, rtol=rtol, atol=0.0, equal_nan=True)
        with np.errstate(divide="ignore", invalid="ignore"):
            relative = np.abs(ours - theirs) / np.abs(theirs)
        relative = relative[np.isfinite(relative)]
        summary.append(
            {
                "column": column,
                "rows": len(merged),
                "max_relative_difference": float(relative.max())
                if len(relative)
                else 0.0,
            }
        )
        if not close.all():
            problems.append(f"{column}: {int((~close).sum())} rows differ")
    for column in ["adjustment", "method"]:
        ours_label = merged[column]
        theirs_label = merged[f"{column}_delivered"]
        same = (ours_label == theirs_label) | (ours_label.isna() & theirs_label.isna())
        summary.append(
            {"column": column, "rows": len(merged), "max_relative_difference": 0.0}
        )
        if not same.all():
            problems.append(f"{column}: {int((~same).sum())} rows differ")
    if problems:
        msg = "result does not reproduce the delivery: " + "; ".join(problems)
        raise ValueError(msg)
    return pd.DataFrame(summary)


def children_sum_gaps(result: pd.DataFrame, hierarchy: pd.DataFrame) -> pd.DataFrame:
    """Compare every parent's mean with the sum of its children's means.

    Returns one row per parent: the largest absolute gap over its years and
    scenarios, and the largest gap relative to the parent's own value.
    """
    has_parent = hierarchy["parent_id"] != hierarchy["location_id"]
    parent_of = hierarchy.loc[has_parent].set_index("location_id")["parent_id"]
    means = result[["location_id", "year_id", "scenario", MEAN_COLUMN]]
    children = means.assign(parent_id=means["location_id"].map(parent_of)).dropna(
        subset=["parent_id"]
    )
    # The top location has no parent, so the mapped column came back as float
    children = children.astype({"parent_id": "int64"})
    children_sum = (
        children.groupby(["parent_id", "year_id", "scenario"])[MEAN_COLUMN]
        .sum()
        .rename("children_sum")
        .rename_axis(["location_id", "year_id", "scenario"])
    )
    own = means.set_index(["location_id", "year_id", "scenario"])[MEAN_COLUMN].rename(
        "own"
    )
    both = children_sum.to_frame().join(own, how="left")
    both["gap"] = (both["children_sum"] - both["own"]).abs()
    both["relative_gap"] = (both["gap"] / both["own"].abs()).where(
        both["own"] != 0, 0.0
    )
    both.loc[(both["own"] == 0) & (both["gap"] > 0), "relative_gap"] = np.inf
    return (
        both.groupby("location_id")[["gap", "relative_gap"]]
        .max()
        .rename(columns={"gap": "max_gap", "relative_gap": "max_relative_gap"})
        .reset_index()
    )


def output_schema(models: Sequence[str]) -> pa.Schema:
    """Column names and types of the written file."""
    return pa.schema(
        [
            ("location_id", pa.int64()),
            ("year_id", pa.int64()),
            ("scenario", pa.string()),
            ("population", pa.float32()),
            *[(column, pa.float32()) for column in model_columns(models)],
            (MEAN_COLUMN, pa.float64()),
            (PER_CAPITA_COLUMN, pa.float64()),
            ("adjustment", pa.string()),
            ("method", pa.string()),
        ]
    )


def write_parquet_atomic(
    frame: pd.DataFrame, path: Path, schema: pa.Schema, metadata: Mapping[str, str]
) -> None:
    """Write ``frame`` to ``path`` through a temporary file beside it.

    An existing file is never replaced: a changed result gets a new name or
    folder. The temporary file is checked by its metadata (row count and
    schema) before it takes the final name.
    """
    path = Path(path)
    temporary = path.with_name(f".{path.name}.writing")
    for existing in (path, temporary):
        if existing.exists():
            msg = f"{existing} already exists; nothing was written"
            raise FileExistsError(msg)
    table = pa.Table.from_pandas(
        frame[schema.names], schema=schema, preserve_index=False
    )
    table = table.replace_schema_metadata(
        {
            **(table.schema.metadata or {}),
            **{key.encode(): value.encode() for key, value in metadata.items()},
        }
    )
    pq.write_table(table, temporary)
    written = pq.ParquetFile(temporary)
    rows_match = written.metadata.num_rows == len(frame)
    schema_matches = written.schema_arrow.equals(schema, check_metadata=False)
    if not (rows_match and schema_matches):
        temporary.unlink()
        msg = f"{temporary} did not have the expected rows and schema; nothing was written"
        raise ValueError(msg)
    temporary.rename(path)
    path.chmod(0o775)


def carry_down_option(
    delivered: pd.DataFrame,
    hierarchy: pd.DataFrame,
    results_dir: Path,
    first_year: int,
    last_historical_year: int = LAST_HISTORICAL_YEAR,
    historical_scenario: str = HISTORICAL_SCENARIO,
    zero_out_location_ids: Iterable[int] = (),
    models: Sequence[str] = MODELS,
    scenarios: Sequence[str] = SCENARIOS,
    default_adjustment: str = DEFAULT_ADJUSTMENT,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Compute a delivered option for every location of ``hierarchy``.

    Returns the result (one row per location, year and scenario, with the
    columns of ``output_schema``) and the per-location treatment assignment.
    """
    treatments = extract_treatments(delivered, models)
    assignment = assign_treatments(
        hierarchy, treatments, default_adjustment, zero_out_location_ids
    )
    frames = {}
    for scenario in scenarios:
        # Only the historical scenario is needed before the first scenario year
        min_year = (
            first_year if scenario == historical_scenario else last_historical_year + 1
        )
        frames[scenario] = build_scenario_frame(
            results_dir, scenario, assignment, models, default_adjustment, min_year
        )
    result = label_scenarios(
        frames, historical_scenario, last_historical_year, first_year
    )
    return result[output_schema(models).names], assignment


@click.command()
@click.option(
    "--delivered-file",
    required=True,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="Delivered option file on FHS locations (final_flood_data_option_<n>.parquet); its per-location treatments are carried down.",
)
@click.option(
    "--hierarchy-file",
    required=True,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="Parquet of the hierarchy to put the option on, with location_id, parent_id, level and path_to_top_parent.",
)
@click.option(
    "--results-dir",
    required=True,
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    help="Folder of per-model results on that hierarchy (fldfrc_<adjustment>_sum_<scenario>_<model>_r1i1p1f1.parquet).",
)
@click.option(
    "--output-file",
    required=True,
    type=click.Path(dir_okay=False, path_type=Path),
    help="File to write. An existing file is never replaced.",
)
@click.option("--first-year", required=True, type=int, help="First year written.")
@click.option(
    "--last-historical-year",
    default=LAST_HISTORICAL_YEAR,
    show_default=True,
    type=int,
    help="Last year labelled 'historical' and read from the historical scenario.",
)
@click.option(
    "--historical-scenario",
    default=HISTORICAL_SCENARIO,
    show_default=True,
    help="Scenario the historical years are read from.",
)
@click.option(
    "--zero-out-location-id",
    "zero_out_location_ids",
    multiple=True,
    type=int,
    help="Delivered location set to zero in the delivery; everything below it is set to zero too. Repeat for more than one.",
)
@click.option(
    "--children-sum-rtol",
    default=1e-4,
    show_default=True,
    type=float,
    help="Largest allowed gap between a parent and the sum of its children, relative to the parent.",
)
@click.option(
    "--code-version",
    default="",
    help="Commit of the code, recorded in the file's metadata.",
)
@click.option("--dry-run", is_flag=True, help="Compute and check, but write nothing.")
def main(  # noqa: PLR0913
    delivered_file: Path,
    hierarchy_file: Path,
    results_dir: Path,
    output_file: Path,
    first_year: int,
    last_historical_year: int,
    historical_scenario: str,
    zero_out_location_ids: tuple[int, ...],
    children_sum_rtol: float,
    code_version: str,
    dry_run: bool,  # noqa: FBT001
) -> None:
    """Put a delivered option on every location of a more detailed hierarchy.

    Each location at or below a most-detailed delivered location takes that
    location's treatment (adjustment, dropped models, zero-out); a location
    above a changed one is the sum of its children. The result is compared
    with the delivered rows before anything is written.
    """
    delivered = pd.read_parquet(delivered_file)
    hierarchy = pd.read_parquet(
        hierarchy_file,
        columns=["location_id", "parent_id", "level", "path_to_top_parent"],
    )
    result, assignment = carry_down_option(
        delivered,
        hierarchy,
        results_dir,
        first_year,
        last_historical_year,
        historical_scenario,
        zero_out_location_ids,
    )
    click.echo("Locations by level and treatment:")
    click.echo(
        assignment.groupby(["level", "adjustment", "method"], dropna=False)
        .size()
        .to_string()
    )

    comparison = compare_with_delivery(
        result, delivered, hierarchy, MODELS, historical_scenario
    )
    click.echo("Comparison with the delivered rows:")
    click.echo(comparison.to_string(index=False))

    gaps = children_sum_gaps(result, hierarchy)
    worst = gaps.sort_values("max_relative_gap", ascending=False).head(5)
    click.echo("Largest gaps between a parent and the sum of its children:")
    click.echo(worst.to_string(index=False))
    too_wide = gaps.loc[gaps["max_relative_gap"] > children_sum_rtol]
    if len(too_wide) > 0:
        msg = f"{len(too_wide)} parents differ from the sum of their children by more than {children_sum_rtol}"
        raise click.ClickException(msg)

    click.echo(
        f"{len(result)} rows, {result['location_id'].nunique()} locations, years {result['year_id'].min()}-{result['year_id'].max()}"
    )
    if dry_run:
        click.echo("Dry run: nothing written.")
        return
    output_file.parent.mkdir(parents=True, exist_ok=True)
    metadata = {
        "delivered_file": str(delivered_file),
        "hierarchy_file": str(hierarchy_file),
        "results_dir": str(results_dir),
        "first_year": str(first_year),
        "last_historical_year": str(last_historical_year),
        "historical_scenario": historical_scenario,
        "zero_out_location_ids": ",".join(str(i) for i in zero_out_location_ids),
        "code_version": code_version,
    }
    write_parquet_atomic(result, output_file, output_schema(MODELS), metadata)
    click.echo(f"Wrote {output_file}")


if __name__ == "__main__":  # pragma: no cover
    main()
