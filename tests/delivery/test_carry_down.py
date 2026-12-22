"""Tests for rra_flooding.delivery.carry_down on a small synthetic hierarchy.

The detailed hierarchy has Global, five admin-0 units, and one or two admin-1
and admin-2 units under each. The delivery is on a coarser hierarchy that
holds four of the admin-0 units (10, 20, 30, 50), the two admin-1 units of 20,
a region (900) that the detailed hierarchy does not have, and Global. Unit 40
is in the detailed hierarchy only.
"""

from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from rra_flooding.delivery import carry_down as cd

MODELS = cd.MODELS
SCENARIOS = cd.SCENARIOS
DEFAULT = cd.DEFAULT_ADJUSTMENT
ALTERNATE = "shifted0.3"
YEARS = range(2020, 2027)
DROPPED_FROM_10 = ("EC-Earth3",)
DROPPED_FROM_30 = ("MRI-ESM2-0",)
ZERO_OUT = (50,)

# Detailed hierarchy. Each location maps to its parent, its level and its path to the top.
HIERARCHY = {
    1: (1, 0, "1"),
    10: (1, 1, "1,10"),
    11: (10, 2, "1,10,11"),
    111: (11, 3, "1,10,11,111"),
    112: (11, 3, "1,10,11,112"),
    20: (1, 1, "1,20"),
    21: (20, 2, "1,20,21"),
    211: (21, 3, "1,20,21,211"),
    22: (20, 2, "1,20,22"),
    221: (22, 3, "1,20,22,221"),
    30: (1, 1, "1,30"),
    31: (30, 2, "1,30,31"),
    311: (31, 3, "1,30,31,311"),
    40: (1, 1, "1,40"),
    41: (40, 2, "1,40,41"),
    411: (41, 3, "1,40,41,411"),
    50: (1, 1, "1,50"),
    51: (50, 2, "1,50,51"),
    511: (51, 3, "1,50,51,511"),
}
LEAVES = [location_id for location_id, (_, level, _) in HIERARCHY.items() if level == 3]
# An admin-2 unit with nobody in it for one year: its flood days are missing in the results
EMPTY_LEAF_YEAR = (411, 2024)

ADJUSTMENT_FACTOR = {DEFAULT: 1.0, ALTERNATE: 0.5}
SCENARIO_FACTOR = {"ssp126": 1.0, "ssp245": 2.0, "ssp585": 3.0}

# Delivered hierarchy: location_id: (parent_id, level)
DELIVERED_LOCATIONS = {
    1: (1, 0),
    900: (1, 2),
    10: (900, 3),
    20: (900, 3),
    30: (900, 3),
    50: (900, 3),
    21: (20, 4),
    22: (20, 4),
}
# Most-detailed delivered locations: (adjustment, method, dropped models)
TREATMENTS = {
    10: (ALTERNATE, "way_too_high", DROPPED_FROM_10),
    21: (ALTERNATE, "greater than 30", ()),
    22: (DEFAULT, None, ()),
    30: (DEFAULT, "too_low", DROPPED_FROM_30),
    50: (ALTERNATE, "greater than 30", ()),
}


def leaves_under(location_id: int) -> list[int]:
    return [
        leaf for leaf in LEAVES if str(location_id) in HIERARCHY[leaf][2].split(",")
    ]


def source_value(
    location_id: int, year: int, model: str, adjustment: str, scenario: str
) -> float:
    """People flood days of a location in the per-model results: the sum over its admin-2 units."""
    total = 0.0
    for leaf in leaves_under(location_id):
        if (leaf, year) == EMPTY_LEAF_YEAR:
            continue
        base = leaf + 10 * MODELS.index(model) + (year - 2020)
        total += base * ADJUSTMENT_FACTOR[adjustment] * SCENARIO_FACTOR[scenario]
    return total


def source_population(location_id: int, year: int) -> float:
    return float(
        sum(
            leaf
            for leaf in leaves_under(location_id)
            if (leaf, year) != EMPTY_LEAF_YEAR
        )
    )


def source_frame(adjustment: str, scenario: str, model: str) -> pd.DataFrame:
    rows = []
    for location_id in HIERARCHY:
        for year in YEARS:
            population = source_population(location_id, year)
            value = source_value(location_id, year, model, adjustment, scenario)
            rows.append(
                {
                    "location_id": location_id,
                    "year_id": year,
                    "population": population,
                    # As in the pipeline: per capita is 0/0, so the count is missing too
                    "people_flood_days": value if population > 0 else np.nan,
                }
            )
    frame = pd.DataFrame(rows)
    return frame.astype({"population": "float32", "people_flood_days": "float32"})


def write_results(folder: Path) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    for adjustment in (DEFAULT, ALTERNATE):
        for scenario in SCENARIOS:
            for model in MODELS:
                name = cd.RESULT_FILE_TEMPLATE.format(
                    adjustment=adjustment, scenario=scenario, model=model
                )
                source_frame(adjustment, scenario, model).to_parquet(folder / name)
    return folder


def treated_values(location_id: int, year: int, scenario: str) -> dict[str, float]:
    """Per-model values of a most-detailed delivered location after its treatment."""
    adjustment, _, dropped = TREATMENTS[location_id]
    values = {}
    for model in MODELS:
        value = source_value(location_id, year, model, adjustment, scenario)
        if model in dropped:
            value = np.nan
        if location_id in ZERO_OUT:
            value = 0.0
        values[model] = value
    return values


def make_delivered(last_historical_year: int = 2021) -> pd.DataFrame:
    """A delivered option file, written the way the delivery notebook builds one."""
    rows = []
    for scenario in SCENARIOS:
        for year in YEARS:
            if year <= last_historical_year and scenario != cd.HISTORICAL_SCENARIO:
                continue
            label = cd.HISTORICAL_LABEL if year <= last_historical_year else scenario
            values = {loc: treated_values(loc, year, scenario) for loc in TREATMENTS}
            means = {
                loc: float(np.nanmean(list(values[loc].values()))) for loc in TREATMENTS
            }
            means[20] = means[21] + means[22]
            means[900] = means[10] + means[20] + means[30] + means[50]
            means[1] = means[900]
            for location_id, (parent_id, level) in DELIVERED_LOCATIONS.items():
                if location_id in TREATMENTS:
                    adjustment, method, _ = TREATMENTS[location_id]
                    model_values = values[location_id]
                else:
                    adjustment, method = cd.MIXED_ADJUSTMENT, cd.FROM_CHILDREN_METHOD
                    model_values = {
                        model: source_value(location_id, year, model, DEFAULT, scenario)
                        if location_id in HIERARCHY
                        else 0.0
                        for model in MODELS
                    }
                population = (
                    source_population(location_id, year)
                    if location_id in HIERARCHY
                    else sum(
                        source_population(child, year) for child in (10, 20, 30, 50)
                    )
                )
                rows.append(
                    {
                        "location_id": location_id,
                        "parent_id": parent_id,
                        "level": level,
                        "year_id": year,
                        "scenario": label,
                        "population": population,
                        **{f"{cd.VALUE_PREFIX}{m}": model_values[m] for m in MODELS},
                        "adjustment": adjustment,
                        "method": method,
                        cd.MEAN_COLUMN: means[location_id],
                        cd.PER_CAPITA_COLUMN: means[location_id] / population,
                    }
                )
    frame = pd.DataFrame(rows)
    float32_columns = ["population", *cd.model_columns(MODELS)]
    return frame.astype(dict.fromkeys(float32_columns, "float32"))


def make_hierarchy() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "location_id": location_id,
                "parent_id": parent_id,
                "level": level,
                "path_to_top_parent": path,
            }
            for location_id, (parent_id, level, path) in HIERARCHY.items()
        ]
    )


@pytest.fixture
def hierarchy() -> pd.DataFrame:
    return make_hierarchy()


@pytest.fixture
def delivered() -> pd.DataFrame:
    return make_delivered()


@pytest.fixture(scope="module")
def results_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return write_results(tmp_path_factory.mktemp("results"))


@pytest.fixture
def assignment(hierarchy: pd.DataFrame, delivered: pd.DataFrame) -> pd.DataFrame:
    treatments = cd.extract_treatments(delivered, MODELS)
    return cd.assign_treatments(hierarchy, treatments, DEFAULT, ZERO_OUT)


@pytest.fixture
def result(
    hierarchy: pd.DataFrame, delivered: pd.DataFrame, results_dir: Path
) -> pd.DataFrame:
    frame, _ = cd.carry_down_option(
        delivered,
        hierarchy,
        results_dir,
        first_year=2021,
        last_historical_year=2023,
        zero_out_location_ids=ZERO_OUT,
    )
    return frame


def row_of(
    frame: pd.DataFrame, location_id: int, year: int, scenario: str
) -> pd.Series:
    rows = frame[
        (frame["location_id"] == location_id)
        & (frame["year_id"] == year)
        & (frame["scenario"] == scenario)
    ]
    assert len(rows) == 1
    return rows.iloc[0]


def by_location(assignment: pd.DataFrame) -> pd.DataFrame:
    return assignment.set_index("location_id")


# ── model_columns / _none_where_missing ───────────────────────────────────


def test_model_columns_keeps_model_order() -> None:
    assert cd.model_columns(("b", "a")) == [
        "people_flood_days_b",
        "people_flood_days_a",
    ]


def test_none_where_missing_turns_every_missing_label_into_none() -> None:
    labels = pd.Series(["too_low", np.nan, None], index=[5, 6, 7])
    out = cd._none_where_missing(labels)  # noqa: SLF001
    assert out.tolist() == ["too_low", None, None]
    assert out.index.tolist() == [5, 6, 7]
    assert out.dtype == object


# ── extract_treatments ────────────────────────────────────────────────────


def test_extract_treatments_reads_most_detailed_locations(
    delivered: pd.DataFrame,
) -> None:
    treatments = cd.extract_treatments(delivered, MODELS).set_index("location_id")
    assert sorted(treatments.index) == sorted(TREATMENTS)
    for location_id, (adjustment, method, dropped) in TREATMENTS.items():
        assert treatments.at[location_id, "adjustment"] == adjustment
        assert treatments.at[location_id, "method"] == method
        assert treatments.at[location_id, "dropped"] == dropped


def test_extract_treatments_rejects_a_label_that_varies(
    delivered: pd.DataFrame,
) -> None:
    delivered.loc[delivered.index[delivered["location_id"] == 22][0], "adjustment"] = (
        ALTERNATE
    )
    with pytest.raises(ValueError, match="varies within delivered locations"):
        cd.extract_treatments(delivered, MODELS)


def test_extract_treatments_rejects_a_model_missing_in_some_rows(
    delivered: pd.DataFrame,
) -> None:
    column = cd.model_columns(MODELS)[0]
    delivered.loc[delivered.index[delivered["location_id"] == 22][0], column] = np.nan
    with pytest.raises(ValueError, match="missing in some rows only"):
        cd.extract_treatments(delivered, MODELS)


def test_extract_treatments_rejects_a_mixed_most_detailed_location(
    delivered: pd.DataFrame,
) -> None:
    delivered.loc[delivered["location_id"] == 22, "adjustment"] = cd.MIXED_ADJUSTMENT
    with pytest.raises(ValueError, match="are labelled 'mixed'"):
        cd.extract_treatments(delivered, MODELS)


# ── assign_treatments ─────────────────────────────────────────────────────


def test_assign_treatments_carries_a_treatment_to_everything_below(
    assignment: pd.DataFrame,
) -> None:
    rows = by_location(assignment)
    for location_id in (10, 11, 111, 112):
        assert rows.at[location_id, "carrier_id"] == 10
        assert rows.at[location_id, "adjustment"] == ALTERNATE
        assert rows.at[location_id, "method"] == "way_too_high"
        assert rows.at[location_id, "dropped"] == DROPPED_FROM_10
        assert not rows.at[location_id, "from_children"]
    for location_id in (30, 31, 311):
        assert rows.at[location_id, "adjustment"] == DEFAULT
        assert rows.at[location_id, "dropped"] == DROPPED_FROM_30
    for location_id in (50, 51, 511):
        assert rows.at[location_id, "zero_out"]
    assert rows.at[221, "carrier_id"] == 22
    assert rows.at[221, "adjustment"] == DEFAULT
    assert rows.at[221, "method"] is None


def test_assign_treatments_sums_locations_above_a_changed_treatment(
    assignment: pd.DataFrame,
) -> None:
    rows = by_location(assignment)
    for location_id in (1, 20):
        assert pd.isna(rows.at[location_id, "carrier_id"])
        assert rows.at[location_id, "adjustment"] == cd.MIXED_ADJUSTMENT
        assert rows.at[location_id, "method"] == cd.FROM_CHILDREN_METHOD
        assert rows.at[location_id, "from_children"]


def test_assign_treatments_gives_the_default_outside_the_delivery(
    assignment: pd.DataFrame,
) -> None:
    rows = by_location(assignment)
    for location_id in (40, 41, 411):
        assert pd.isna(rows.at[location_id, "carrier_id"])
        assert rows.at[location_id, "adjustment"] == DEFAULT
        assert rows.at[location_id, "method"] is None
        assert rows.at[location_id, "dropped"] == ()
        assert not rows.at[location_id, "zero_out"]
        assert not rows.at[location_id, "from_children"]


def test_assign_treatments_leaves_a_parent_of_default_children_alone(
    hierarchy: pd.DataFrame,
) -> None:
    treatments = pd.DataFrame(
        {
            "location_id": [21, 22],
            "adjustment": [DEFAULT, DEFAULT],
            "method": [None, None],
            "dropped": [(), ()],
        }
    )
    rows = by_location(cd.assign_treatments(hierarchy, treatments, DEFAULT))
    assert rows.at[20, "adjustment"] == DEFAULT
    assert not rows.at[20, "from_children"]
    assert not rows.at[1, "from_children"]


def test_assign_treatments_rejects_a_delivered_location_not_in_the_hierarchy(
    hierarchy: pd.DataFrame,
) -> None:
    treatments = pd.DataFrame(
        {
            "location_id": [777],
            "adjustment": [DEFAULT],
            "method": [None],
            "dropped": [()],
        }
    )
    with pytest.raises(ValueError, match="are not in the hierarchy"):
        cd.assign_treatments(hierarchy, treatments, DEFAULT)


def test_assign_treatments_rejects_a_zero_out_that_is_not_delivered(
    hierarchy: pd.DataFrame, delivered: pd.DataFrame
) -> None:
    treatments = cd.extract_treatments(delivered, MODELS)
    with pytest.raises(ValueError, match="zero-out locations are not most-detailed"):
        cd.assign_treatments(
            hierarchy, treatments, DEFAULT, zero_out_location_ids=(411,)
        )


def test_assign_treatments_rejects_two_delivered_locations_on_one_path(
    hierarchy: pd.DataFrame,
) -> None:
    treatments = pd.DataFrame(
        {
            "location_id": [10, 11],
            "adjustment": [DEFAULT, DEFAULT],
            "method": [None, None],
            "dropped": [(), ()],
        }
    )
    with pytest.raises(
        ValueError, match="more than one delivered most-detailed location"
    ):
        cd.assign_treatments(hierarchy, treatments, DEFAULT)


# ── source_adjustments ────────────────────────────────────────────────────


def test_source_adjustments_reads_summed_parents_from_the_default(
    assignment: pd.DataFrame,
) -> None:
    source = cd.source_adjustments(assignment, DEFAULT)
    assert source.at[20] == DEFAULT
    assert source.at[1] == DEFAULT
    assert source.at[111] == ALTERNATE
    assert source.at[411] == DEFAULT


# ── read_model_values / read_population ───────────────────────────────────


def test_read_model_values_returns_one_column_per_model(results_dir: Path) -> None:
    values = cd.read_model_values(results_dir, DEFAULT, "ssp245", MODELS, min_year=2022)
    assert list(values.columns) == cd.model_columns(MODELS)
    assert values.index.names == ["location_id", "year_id"]
    assert len(values) == len(HIERARCHY) * 5
    assert (values.dtypes == "float32").all()
    expected = source_value(111, 2025, MODELS[2], DEFAULT, "ssp245")
    assert values.at[(111, 2025), cd.model_columns(MODELS)[2]] == expected


def test_read_model_values_reads_missing_as_zero(results_dir: Path) -> None:
    values = cd.read_model_values(results_dir, DEFAULT, "ssp245", MODELS, min_year=2020)
    assert (values.loc[EMPTY_LEAF_YEAR] == 0).all()
    assert not values.isna().any().any()


def test_read_model_values_can_be_limited_to_locations(results_dir: Path) -> None:
    values = cd.read_model_values(
        results_dir, ALTERNATE, "ssp126", MODELS, min_year=2020, location_ids=[111, 10]
    )
    assert sorted(values.index.get_level_values("location_id").unique()) == [10, 111]


def test_read_model_values_rejects_repeated_rows(tmp_path: Path) -> None:
    for model in MODELS:
        frame = source_frame(DEFAULT, "ssp245", model)
        name = cd.RESULT_FILE_TEMPLATE.format(
            adjustment=DEFAULT, scenario="ssp245", model=model
        )
        pd.concat([frame, frame.head(1)]).to_parquet(tmp_path / name)
    with pytest.raises(ValueError, match="more than one row for a location and year"):
        cd.read_model_values(tmp_path, DEFAULT, "ssp245", MODELS, min_year=2020)


def test_read_model_values_rejects_files_with_different_rows(tmp_path: Path) -> None:
    for position, model in enumerate(MODELS):
        frame = source_frame(DEFAULT, "ssp245", model)
        name = cd.RESULT_FILE_TEMPLATE.format(
            adjustment=DEFAULT, scenario="ssp245", model=model
        )
        (frame.iloc[1:] if position == 1 else frame).to_parquet(tmp_path / name)
    with pytest.raises(ValueError, match="does not hold the same locations and years"):
        cd.read_model_values(tmp_path, DEFAULT, "ssp245", MODELS, min_year=2020)


def test_read_population_returns_population_by_location_and_year(
    results_dir: Path,
) -> None:
    population = cd.read_population(
        results_dir, DEFAULT, "ssp585", MODELS[0], min_year=2023
    )
    assert population.dtype == "float32"
    assert population.at[(11, 2023)] == 111 + 112
    assert population.at[EMPTY_LEAF_YEAR] == 0
    assert population.index.get_level_values("year_id").min() == 2023


# ── blend_model_values ────────────────────────────────────────────────────


def small_values(factor: float, location_ids: list[int]) -> pd.DataFrame:
    index = pd.MultiIndex.from_product(
        [location_ids, [2020, 2021]], names=["location_id", "year_id"]
    )
    data = {
        column: np.arange(len(index), dtype="float32") * factor + position
        for position, column in enumerate(cd.model_columns(MODELS))
    }
    return pd.DataFrame(data, index=index)


def small_assignment() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "location_id": [1, 2, 3, 4],
            "adjustment": [DEFAULT, ALTERNATE, DEFAULT, cd.MIXED_ADJUSTMENT],
            "dropped": [(), (MODELS[1],), (MODELS[0], MODELS[2]), ()],
            "zero_out": [False, False, False, False],
        }
    )


def test_blend_model_values_applies_each_treatment() -> None:
    default_values = small_values(1.0, [1, 2, 3, 4])
    alternate_values = small_values(100.0, [2])
    columns = cd.model_columns(MODELS)
    blended = cd.blend_model_values(
        {DEFAULT: default_values, ALTERNATE: alternate_values},
        small_assignment(),
        MODELS,
        DEFAULT,
    )
    pd.testing.assert_frame_equal(blended.loc[[1]], default_values.loc[[1]])
    # Location 2 reads the alternate adjustment and loses one model
    assert (
        blended.at[(2, 2021), columns[0]] == alternate_values.at[(2, 2021), columns[0]]
    )
    assert blended.loc[2, columns[1]].isna().all()
    # Location 3 stays on the default and loses two models
    assert blended.loc[3, [columns[0], columns[2]]].isna().all().all()
    assert blended.at[(3, 2020), columns[1]] == default_values.at[(3, 2020), columns[1]]
    # A summed parent keeps its own default per-model values
    pd.testing.assert_frame_equal(blended.loc[[4]], default_values.loc[[4]])
    assert (blended.dtypes == "float32").all()


def test_blend_model_values_sets_zero_out_locations_to_zero() -> None:
    assignment = small_assignment()
    assignment.loc[assignment["location_id"] == 2, "zero_out"] = True
    blended = cd.blend_model_values(
        {DEFAULT: small_values(1.0, [1, 2, 3, 4]), ALTERNATE: small_values(100.0, [2])},
        assignment,
        MODELS,
        DEFAULT,
    )
    assert (blended.loc[2] == 0).all().all()
    assert (blended.loc[1].to_numpy() == small_values(1.0, [1]).to_numpy()).all()


def test_blend_model_values_rejects_a_location_without_default_values() -> None:
    with pytest.raises(
        ValueError, match="hierarchy locations have no shifted0.1 values"
    ):
        cd.blend_model_values(
            {
                DEFAULT: small_values(1.0, [1, 2, 3]),
                ALTERNATE: small_values(100.0, [2]),
            },
            small_assignment(),
            MODELS,
            DEFAULT,
        )


def test_blend_model_values_rejects_missing_alternate_rows() -> None:
    alternate_values = small_values(100.0, [2]).iloc[:1]
    with pytest.raises(ValueError, match="location-years have no shifted0.3 values"):
        cd.blend_model_values(
            {DEFAULT: small_values(1.0, [1, 2, 3, 4]), ALTERNATE: alternate_values},
            small_assignment(),
            MODELS,
            DEFAULT,
        )


# ── add_model_mean / roll_up_from_children / add_per_capita ───────────────


def test_add_model_mean_skips_dropped_models() -> None:
    frame = pd.DataFrame(
        {
            column: [float(position), 10.0]
            for position, column in enumerate(cd.model_columns(MODELS))
        }
    ).astype("float32")
    frame.loc[0, cd.model_columns(MODELS)[-1]] = np.nan
    out = cd.add_model_mean(frame, MODELS)
    assert out[cd.MEAN_COLUMN].dtype == "float64"
    assert out.at[0, cd.MEAN_COLUMN] == np.mean(range(len(MODELS) - 1))
    assert out.at[1, cd.MEAN_COLUMN] == 10.0
    assert cd.MEAN_COLUMN not in frame.columns


def test_roll_up_from_children_sums_children_by_year_deepest_first() -> None:
    index = pd.MultiIndex.from_product(
        [[1, 2, 3, 4, 5], [2020, 2021]], names=["location_id", "year_id"]
    )
    frame = pd.DataFrame(
        {cd.MEAN_COLUMN: [-1.0, -1.0, -1.0, -1.0, 7.0, 8.0, 1.0, 2.0, 10.0, 20.0]},
        index=index,
    )
    assignment = pd.DataFrame(
        {
            "location_id": [1, 2, 3, 4, 5],
            "parent_id": [1, 1, 1, 2, 2],
            "level": [0, 1, 1, 2, 2],
            "from_children": [True, True, False, False, False],
        }
    )
    out = cd.roll_up_from_children(frame, assignment)
    # Location 2 is the sum of 4 and 5; Global is the sum of the rolled-up 2 and of 3
    assert out.loc[2, cd.MEAN_COLUMN].tolist() == [11.0, 22.0]
    assert out.loc[1, cd.MEAN_COLUMN].tolist() == [18.0, 30.0]
    assert out.loc[3, cd.MEAN_COLUMN].tolist() == [7.0, 8.0]
    assert frame.loc[2, cd.MEAN_COLUMN].tolist() == [-1.0, -1.0]


def test_add_per_capita_divides_by_population_and_is_missing_without_people() -> None:
    frame = pd.DataFrame(
        {
            "population": np.array([4.0, 0.0], dtype="float32"),
            cd.MEAN_COLUMN: [10.0, 0.0],
        }
    )
    out = cd.add_per_capita(frame)
    assert out.at[0, cd.PER_CAPITA_COLUMN] == 2.5
    assert np.isnan(out.at[1, cd.PER_CAPITA_COLUMN])


# ── label_scenarios ───────────────────────────────────────────────────────


def test_label_scenarios_takes_historical_years_once() -> None:
    def frame(value: float) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "location_id": [1] * 4,
                "year_id": [2021, 2022, 2023, 2024],
                "value": [value] * 4,
            }
        )

    frames = {"ssp126": frame(1.0), "ssp245": frame(2.0), "ssp585": frame(3.0)}
    out = cd.label_scenarios(
        frames, "ssp245", last_historical_year=2023, first_year=2022
    )
    assert list(zip(out["year_id"], out["scenario"], out["value"], strict=True)) == [
        (2022, "historical", 2.0),
        (2023, "historical", 2.0),
        (2024, "ssp126", 1.0),
        (2024, "ssp245", 2.0),
        (2024, "ssp585", 3.0),
    ]


# ── build_scenario_frame ──────────────────────────────────────────────────


def test_build_scenario_frame_computes_treated_values(
    results_dir: Path, assignment: pd.DataFrame
) -> None:
    frame = cd.build_scenario_frame(
        results_dir, "ssp585", assignment, MODELS, DEFAULT, min_year=2024
    )
    assert frame["year_id"].min() == 2024
    assert len(frame) == len(HIERARCHY) * 3
    row = frame[(frame["location_id"] == 211) & (frame["year_id"] == 2025)].iloc[0]
    expected = np.mean(
        [source_value(211, 2025, model, ALTERNATE, "ssp585") for model in MODELS]
    )
    assert row[cd.MEAN_COLUMN] == pytest.approx(expected)
    assert row[cd.PER_CAPITA_COLUMN] == pytest.approx(expected / 211)
    assert row["adjustment"] == ALTERNATE
    assert row["method"] == "greater than 30"


def test_build_scenario_frame_rejects_population_for_other_rows(
    results_dir: Path, assignment: pd.DataFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    read_population = cd.read_population
    monkeypatch.setattr(
        cd, "read_population", lambda *args: read_population(*args).iloc[1:]
    )
    with pytest.raises(ValueError, match="do not hold the same locations and years"):
        cd.build_scenario_frame(
            results_dir, "ssp585", assignment, MODELS, DEFAULT, min_year=2024
        )


# ── carry_down_option ─────────────────────────────────────────────────────


def test_carry_down_option_gives_units_below_a_swap_their_own_treated_values(
    result: pd.DataFrame,
) -> None:
    row = row_of(result, 111, 2025, "ssp126")
    kept = [model for model in MODELS if model not in DROPPED_FROM_10]
    expected = np.mean(
        [source_value(111, 2025, model, ALTERNATE, "ssp126") for model in kept]
    )
    assert row[cd.MEAN_COLUMN] == pytest.approx(expected)
    assert np.isnan(row[f"{cd.VALUE_PREFIX}{DROPPED_FROM_10[0]}"])
    assert row[f"{cd.VALUE_PREFIX}{kept[0]}"] == source_value(
        111, 2025, kept[0], ALTERNATE, "ssp126"
    )
    assert row["adjustment"] == ALTERNATE
    assert row["method"] == "way_too_high"
    assert row[cd.PER_CAPITA_COLUMN] == pytest.approx(expected / 111)


def test_carry_down_option_units_below_a_delivered_location_sum_to_it(
    result: pd.DataFrame, delivered: pd.DataFrame
) -> None:
    below = result[
        result["location_id"].isin([111, 112]) & (result["scenario"] == "ssp585")
    ]
    summed = below.groupby("year_id")[cd.MEAN_COLUMN].sum()
    for year in (2024, 2025, 2026):
        assert summed.at[year] == pytest.approx(
            row_of(delivered, 10, year, "ssp585")[cd.MEAN_COLUMN]
        )


def test_carry_down_option_keeps_the_default_elsewhere(result: pd.DataFrame) -> None:
    for location_id in (221, 411):
        row = row_of(result, location_id, 2026, "ssp245")
        expected = np.mean(
            [
                source_value(location_id, 2026, model, DEFAULT, "ssp245")
                for model in MODELS
            ]
        )
        assert row[cd.MEAN_COLUMN] == pytest.approx(expected)
        assert row["adjustment"] == DEFAULT
        assert row["method"] is None


def test_carry_down_option_zeroes_everything_below_a_zero_out(
    result: pd.DataFrame,
) -> None:
    below = result[result["location_id"].isin([50, 51, 511])]
    assert (below[cd.MEAN_COLUMN] == 0).all()
    assert (below[cd.model_columns(MODELS)] == 0).all().all()
    assert (below[cd.PER_CAPITA_COLUMN] == 0).all()


def test_carry_down_option_sums_children_above_a_swap(result: pd.DataFrame) -> None:
    year, scenario = 2025, "ssp245"

    def mean(location_id: int) -> float:
        return row_of(result, location_id, year, scenario)[cd.MEAN_COLUMN]

    assert mean(20) == pytest.approx(mean(21) + mean(22))
    assert mean(1) == pytest.approx(
        mean(10) + mean(20) + mean(30) + mean(40) + mean(50)
    )
    country = row_of(result, 20, year, scenario)
    assert country["adjustment"] == cd.MIXED_ADJUSTMENT
    assert country["method"] == cd.FROM_CHILDREN_METHOD
    # Its per-model columns stay its own default values, as in the delivery
    assert country[cd.model_columns(MODELS)[0]] == source_value(
        20, year, MODELS[0], DEFAULT, scenario
    )


def test_carry_down_option_labels_years_through_the_last_historical_year(
    result: pd.DataFrame,
) -> None:
    labels = result.groupby("year_id")["scenario"].agg(lambda s: sorted(s.unique()))
    assert labels.index.tolist() == [2021, 2022, 2023, 2024, 2025, 2026]
    for year in (2021, 2022, 2023):
        assert labels.at[year] == [cd.HISTORICAL_LABEL]
    for year in (2024, 2025, 2026):
        assert labels.at[year] == list(SCENARIOS)
    # Historical values come from the historical scenario
    row = row_of(result, 221, 2023, cd.HISTORICAL_LABEL)
    expected = np.mean(
        [
            source_value(221, 2023, model, DEFAULT, cd.HISTORICAL_SCENARIO)
            for model in MODELS
        ]
    )
    assert row[cd.MEAN_COLUMN] == pytest.approx(expected)


def test_carry_down_option_handles_a_year_without_population(
    result: pd.DataFrame,
) -> None:
    row = row_of(result, *EMPTY_LEAF_YEAR, "ssp126")
    assert row["population"] == 0
    assert row[cd.MEAN_COLUMN] == 0
    assert np.isnan(row[cd.PER_CAPITA_COLUMN])
    assert not row[cd.model_columns(MODELS)].isna().any()


def test_carry_down_option_returns_the_schema_columns_and_assignment(
    hierarchy: pd.DataFrame, delivered: pd.DataFrame, results_dir: Path
) -> None:
    frame, assignment = cd.carry_down_option(
        delivered,
        hierarchy,
        results_dir,
        first_year=2021,
        last_historical_year=2023,
        zero_out_location_ids=ZERO_OUT,
    )
    assert list(frame.columns) == cd.output_schema(MODELS).names
    assert len(assignment) == len(HIERARCHY)
    assert len(frame) == len(HIERARCHY) * (3 + 3 * 3)


# ── comparable_locations / compare_with_delivery ──────────────────────────


def test_comparable_locations_leaves_out_parents_with_other_children(
    delivered: pd.DataFrame, hierarchy: pd.DataFrame
) -> None:
    # Global has other children in the hierarchy, and the region is not in it
    assert cd.comparable_locations(delivered, hierarchy) == [10, 20, 21, 22, 30, 50]


def test_compare_with_delivery_accepts_a_faithful_result(
    result: pd.DataFrame, delivered: pd.DataFrame, hierarchy: pd.DataFrame
) -> None:
    summary = cd.compare_with_delivery(result, delivered, hierarchy, MODELS)
    assert summary["column"].tolist() == [
        "population",
        *cd.model_columns(MODELS),
        cd.MEAN_COLUMN,
        cd.PER_CAPITA_COLUMN,
        "adjustment",
        "method",
    ]
    # Six comparable locations, three historical years and three years of three scenarios
    assert (summary["rows"] == 6 * (3 + 3 * 3)).all()
    assert (summary["max_relative_difference"] < 1e-6).all()


def test_compare_with_delivery_reports_a_changed_value(
    result: pd.DataFrame, delivered: pd.DataFrame, hierarchy: pd.DataFrame
) -> None:
    changed = result.copy()
    changed.loc[changed["location_id"] == 21, cd.MEAN_COLUMN] *= 1.01
    with pytest.raises(ValueError, match="people_flood_days_mean: 12 rows differ"):
        cd.compare_with_delivery(changed, delivered, hierarchy, MODELS)


def test_compare_with_delivery_reports_a_changed_label(
    result: pd.DataFrame, delivered: pd.DataFrame, hierarchy: pd.DataFrame
) -> None:
    changed = result.copy()
    changed.loc[changed["location_id"] == 22, "method"] = "something else"
    with pytest.raises(ValueError, match="method: 12 rows differ"):
        cd.compare_with_delivery(changed, delivered, hierarchy, MODELS)


def test_compare_with_delivery_ignores_locations_below_the_delivery(
    result: pd.DataFrame, delivered: pd.DataFrame, hierarchy: pd.DataFrame
) -> None:
    changed = result.copy()
    changed.loc[changed["location_id"] == 411, cd.MEAN_COLUMN] = -5.0
    cd.compare_with_delivery(changed, delivered, hierarchy, MODELS)


def test_compare_with_delivery_rejects_rows_the_delivery_does_not_have(
    delivered: pd.DataFrame, hierarchy: pd.DataFrame, results_dir: Path
) -> None:
    # With 2020 as the last historical year the result has scenario rows for 2021, which the
    # delivery (historical through 2021) holds for the historical scenario only
    early, _ = cd.carry_down_option(
        delivered,
        hierarchy,
        results_dir,
        first_year=2020,
        last_historical_year=2020,
        zero_out_location_ids=ZERO_OUT,
    )
    with pytest.raises(ValueError, match="have no delivered row to compare with"):
        cd.compare_with_delivery(early, delivered, hierarchy, MODELS)


# ── children_sum_gaps ─────────────────────────────────────────────────────


def test_children_sum_gaps_is_zero_for_a_consistent_result(
    result: pd.DataFrame, hierarchy: pd.DataFrame
) -> None:
    gaps = cd.children_sum_gaps(result, hierarchy)
    parents = sorted(
        {
            parent_id
            for location_id, (parent_id, _, _) in HIERARCHY.items()
            if parent_id != location_id
        }
    )
    assert gaps["location_id"].tolist() == parents
    assert gaps["location_id"].dtype == "int64"
    assert (gaps["max_relative_gap"] < 1e-6).all()


def test_children_sum_gaps_finds_a_parent_that_is_not_the_sum(
    result: pd.DataFrame, hierarchy: pd.DataFrame
) -> None:
    changed = result.copy()
    changed.loc[changed["location_id"] == 41, cd.MEAN_COLUMN] *= 2
    changed.loc[changed["location_id"] == 50, cd.MEAN_COLUMN] = 0.0
    changed.loc[changed["location_id"] == 51, cd.MEAN_COLUMN] = 3.0
    gaps = cd.children_sum_gaps(changed, hierarchy).set_index("location_id")
    # 41 doubled: its own value is twice its child's
    assert gaps.at[41, "max_relative_gap"] == pytest.approx(0.5)
    # 40 now holds half of what its child 41 holds
    assert gaps.at[40, "max_relative_gap"] == pytest.approx(1.0)
    # A parent at zero with children above zero
    assert gaps.at[50, "max_relative_gap"] == np.inf
    assert gaps.at[50, "max_gap"] == 3.0
    assert gaps.at[10, "max_relative_gap"] < 1e-6


# ── output_schema / write_parquet_atomic ──────────────────────────────────


def test_output_schema_lists_keys_values_and_labels() -> None:
    schema = cd.output_schema(("a", "b"))
    assert schema.names == [
        "location_id",
        "year_id",
        "scenario",
        "population",
        "people_flood_days_a",
        "people_flood_days_b",
        cd.MEAN_COLUMN,
        cd.PER_CAPITA_COLUMN,
        "adjustment",
        "method",
    ]
    assert schema.field("location_id").type == pa.int64()
    assert schema.field("people_flood_days_a").type == pa.float32()
    assert schema.field(cd.MEAN_COLUMN).type == pa.float64()


def test_write_parquet_atomic_writes_schema_rows_and_metadata(
    result: pd.DataFrame, tmp_path: Path
) -> None:
    path = tmp_path / "option.parquet"
    schema = cd.output_schema(MODELS)
    cd.write_parquet_atomic(result, path, schema, {"first_year": "2021"})
    written = pq.ParquetFile(path)
    assert written.metadata.num_rows == len(result)
    assert written.schema_arrow.equals(schema, check_metadata=False)
    assert written.schema_arrow.metadata[b"first_year"] == b"2021"
    assert not list(tmp_path.glob(".*.writing"))
    back = pd.read_parquet(path)
    assert back["method"].isna().sum() == result["method"].isna().sum()
    assert np.allclose(back[cd.MEAN_COLUMN], result[cd.MEAN_COLUMN])


def test_write_parquet_atomic_never_replaces_a_file(
    result: pd.DataFrame, tmp_path: Path
) -> None:
    path = tmp_path / "option.parquet"
    path.write_text("already here")
    with pytest.raises(FileExistsError, match="already exists; nothing was written"):
        cd.write_parquet_atomic(result, path, cd.output_schema(MODELS), {})
    assert path.read_text() == "already here"


def test_write_parquet_atomic_stops_at_a_leftover_temporary_file(
    result: pd.DataFrame, tmp_path: Path
) -> None:
    path = tmp_path / "option.parquet"
    (tmp_path / ".option.parquet.writing").write_text("left over")
    with pytest.raises(FileExistsError, match="already exists; nothing was written"):
        cd.write_parquet_atomic(result, path, cd.output_schema(MODELS), {})
    assert not path.exists()


def test_write_parquet_atomic_keeps_nothing_when_the_check_fails(
    result: pd.DataFrame, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Captured before patching: cd.pq is the pyarrow.parquet module itself
    real_parquet_file = pq.ParquetFile

    class WrongRowCount:
        def __init__(self, source: Path) -> None:
            real = real_parquet_file(source)
            self.schema_arrow = real.schema_arrow
            self.metadata = type(
                "Metadata", (), {"num_rows": real.metadata.num_rows + 1}
            )()

    path = tmp_path / "option.parquet"
    monkeypatch.setattr(cd.pq, "ParquetFile", WrongRowCount)
    with pytest.raises(ValueError, match="did not have the expected rows and schema"):
        cd.write_parquet_atomic(result, path, cd.output_schema(MODELS), {})
    monkeypatch.undo()
    assert not path.exists()
    assert not list(tmp_path.glob(".*.writing"))


# ── main ──────────────────────────────────────────────────────────────────


@pytest.fixture
def cli_inputs(tmp_path: Path, results_dir: Path) -> dict[str, Path]:
    delivered_file = tmp_path / "delivered.parquet"
    hierarchy_file = tmp_path / "hierarchy.parquet"
    make_delivered().to_parquet(delivered_file, index=False)
    make_hierarchy().to_parquet(hierarchy_file, index=False)
    return {
        "delivered": delivered_file,
        "hierarchy": hierarchy_file,
        "results": results_dir,
        "output": tmp_path / "new_run" / "final_flood_data_option_4.parquet",
    }


def cli_arguments(inputs: dict[str, Path], *extra: str) -> list[str]:
    return [
        "--delivered-file", str(inputs["delivered"]),
        "--hierarchy-file", str(inputs["hierarchy"]),
        "--results-dir", str(inputs["results"]),
        "--output-file", str(inputs["output"]),
        "--first-year", "2021",
        "--zero-out-location-id", "50",
        "--code-version", "abc1234",
        *extra,
    ]  # fmt: skip


def test_main_writes_the_file_and_will_not_write_it_twice(
    cli_inputs: dict[str, Path],
) -> None:
    runner = CliRunner()
    first = runner.invoke(cd.main, cli_arguments(cli_inputs))
    assert first.exit_code == 0, first.output
    assert "Wrote" in first.output
    written = pq.ParquetFile(cli_inputs["output"])
    assert written.metadata.num_rows == len(HIERARCHY) * (3 + 3 * 3)
    metadata = written.schema_arrow.metadata
    assert metadata[b"last_historical_year"] == b"2023"
    assert metadata[b"historical_scenario"] == b"ssp245"
    assert metadata[b"zero_out_location_ids"] == b"50"
    assert metadata[b"code_version"] == b"abc1234"

    second = runner.invoke(cd.main, cli_arguments(cli_inputs))
    assert second.exit_code != 0
    assert isinstance(second.exception, FileExistsError)


def test_main_dry_run_writes_nothing(cli_inputs: dict[str, Path]) -> None:
    outcome = CliRunner().invoke(cd.main, cli_arguments(cli_inputs, "--dry-run"))
    assert outcome.exit_code == 0, outcome.output
    assert "Dry run: nothing written." in outcome.output
    assert not cli_inputs["output"].parent.exists()


def test_main_stops_when_the_delivery_is_not_reproduced(
    cli_inputs: dict[str, Path],
) -> None:
    # Without the zero-out, location 50 keeps its values, which the delivery has at zero
    arguments = [
        a
        for a in cli_arguments(cli_inputs)
        if a not in ("--zero-out-location-id", "50")
    ]
    outcome = CliRunner().invoke(cd.main, arguments)
    assert outcome.exit_code != 0
    assert isinstance(outcome.exception, ValueError)
    assert "does not reproduce the delivery" in str(outcome.exception)
    assert not cli_inputs["output"].exists()


def test_main_stops_when_a_parent_is_not_the_sum_of_its_children(
    cli_inputs: dict[str, Path], tmp_path: Path
) -> None:
    # Results in which a unit outside the delivery holds twice the sum of its children
    broken = tmp_path / "broken_results"
    broken.mkdir()
    for adjustment in (DEFAULT, ALTERNATE):
        for scenario in SCENARIOS:
            for model in MODELS:
                frame = source_frame(adjustment, scenario, model)
                frame.loc[frame["location_id"] == 40, "people_flood_days"] *= 2
                name = cd.RESULT_FILE_TEMPLATE.format(
                    adjustment=adjustment, scenario=scenario, model=model
                )
                frame.to_parquet(broken / name)
    outcome = CliRunner().invoke(
        cd.main, cli_arguments({**cli_inputs, "results": broken})
    )
    assert outcome.exit_code != 0
    assert "parents differ from the sum of their children" in outcome.output
    assert not cli_inputs["output"].exists()
