from pathlib import Path

MODEL_ROOT = Path("/mnt/team/rapidresponse/pub/flooding")

REPO_ROOT = Path("/mnt/share/homes/bcreiner/repos")

# ── Gridded population pinning ────────────────────────────────────────────
# Match the pattern used by idd-forecast-mbp: two dated knobs that resolve
# every population-model path the pipeline reads. Both pinned to the same
# vintage as idd-forecast-mbp / climate-data so all three pipelines weight
# against a consistent population release.
#
#   - GRIDDED_POPULATION_BY_BLOCK_RUNDATE: model version under
#     modeling/100m/models/, used for per-block raked_predictions TIFFs.
#     Replaces the previous mixed hardcodes (2025_03_22.001 template +
#     2025_02_19.001 weighting) — now a single pin shared by both reads.
#   - GRIDDED_POPULATION_RUNDATE: release date for the broader gridded
#     pop bundle under results/<DATE>/. Not currently consumed by any
#     rra-flooding script (the pipeline only reads per-block TIFFs);
#     kept here for parity with idd-forecast-mbp's constants surface.
GRIDDED_POPULATION_BY_BLOCK_RUNDATE = "2026_05_15.001"
GRIDDED_POPULATION_RUNDATE = "2026_05_16"

# Shared block partition for the 100m population grid. Single file,
# not dated — same convention climate-data and idd-forecast-mbp use.
MODELING_FRAME_PATH = Path(
    "/mnt/team/rapidresponse/pub/population-model/modeling/100m/modeling_frame.parquet"
)

GRIDDED_POPULATION_BY_BLOCK_PATH = (
    Path("/mnt/team/rapidresponse/pub/population-model/modeling/100m/models")
    / GRIDDED_POPULATION_BY_BLOCK_RUNDATE
)

# ── Output versioning ─────────────────────────────────────────────────────
# Per-model hierarchy parquets, model-mean parquets, and the population
# sidecar all land under <output_root>/<hierarchy>/<RUN_DATE>/. Bump this
# string to start a new versioned bundle. Raw-results
# (output/raw-results/...) are intentionally NOT versioned by RUN_DATE —
# they're keyed only by (hierarchy, model, block_key) and are reused
# across hierarchy-level versions.
RUN_DATE = "20260530"