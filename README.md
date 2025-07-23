# RRA Flooding
This repository contains all data and modeling pipelines for the RRA flooding project. The repository is organized into two major sections:

- `rra_flooding/cama` - This section of the repository handles the transformation of climate model runoff data into global flood simulations using the CaMa-Flood hydrodynamic model.
    
  1. Input Preperation:
     - Runoff outputs from eight CMIP6 climate models are harmonized by:
     - Standardizing time calendars
     - Rescaling units to mm/day
     - Interpolating to a 1° × 1° global grid
     - Converting to the binary input format required by CaMa-Flood
  2. Flood Simulation with CaMa-Flood:
     - The harmonized runoff data are used to drive CaMa-Flood at daily resolution for each model–scenario combination (historical, SSP1-2.6, SSP2-4.5, SSP5-8.5). Simulations are run from 1970 to 2100 in 5-year batches, producing global outputs of river discharge, inundation extent, and flood depth.
  3. Scenario-Based Outputs:
     - Historical simulations (1970–2014) provide a baseline for evaluation and trend analysis.
     - Future projections (2015–2100) capture changes in flooding patterns under different socioeconomic pathways.
  4. Model Averaging:
     - For select variables, outputs across models are aggregated to produce a multimodel mean scenario per year, location, and scenario.
  - This end-to-end process results in standardized, high-resolution global flood datasets ready for downstream risk analysis, without incorporating any administrative spatial overlays or raking.

- `rra_flooding/aggregate` - Following global flood simulation with CaMa-Flood, the output data are post-processed and spatially aggregated to enable population-level flood exposure analysis. 

  1. Gridding to Uniform Pixel Frameworks:
     - CaMa-Flood outputs (e.g., flood depth, inundation extent) are rasterized or interpolated onto standard spatial grids (typically at 0.25° or 0.01° resolution) to align with population and exposure datasets.
     - This step ensures consistency across datasets for downstream analyses.
  2. Merging with Population Data:
     - Each flood raster is intersected with gridded population data (e.g., from WorldPop or GPW) to compute flood exposure metrics such as people flooded, flood person-days, or per capita flood risk at the pixel level.
  3. Mapping to Spatial Hierarchies:
     - Pixel-level metrics are aggregated to hierarchical administrative or health-related units, such as:
     - GBD (Global Burden of Disease) regions
     - FHS (Forecasting Health Systems) locations
     - LSAE (Locational Socioeconomic Aggregation Entity) units
     - The mapping is done using pre-defined spatial lookup tables or overlap-weighted aggregation, depending on the hierarchy
  4. Result Summarization:
     - Outputs are stored as flat files (e.g., .parquet) indexed by location_id, year_id, model, scenario, and variant, containing variables like:
     - people_flooded
     - people_flooded_days
     - flooded_area
     - per capita or percent exposed metrics
    - This aggregation pipeline translates high-resolution hydrodynamic outputs into interpretable metrics at meaningful spatial units, making the results actionable for public health, economic loss, or policy planning applications.
---

**Documentation**: [https://ihmeuw.github.io/rra-flooding](https://ihmeuw.github.io/rra-flooding)

**Source Code**: [https://github.com/ihmeuw/rra-flooding](https://github.com/ihmeuw/rra-flooding)

---

Flooding in the past and future at the 100m

## Installation

```sh
pip install rra-flooding
```

## Development

* Clone this repository
* Requirements:
  * [Poetry](https://python-poetry.org/)
  * Python 3.12+
* Create a virtual environment and install the dependencies

```sh
poetry install
```

* Activate the virtual environment

```sh
poetry shell
```

### Testing

```sh
pytest
```

### Documentation

The documentation is automatically generated from the content of the `docs` directory and from the docstrings
 of the public signatures of the source code. The documentation is updated and published as a [Github project page
 ](https://pages.github.com/) automatically as part each release.

### Pre-commit

Pre-commit hooks run all the auto-formatting (`ruff format`), linters (e.g. `ruff` and `mypy`), and other quality
 checks to make sure the changeset is in good shape before a commit/push happens.

You can install the hooks with (runs for each commit):

```sh
pre-commit install
```

Or if you want them to run only for each push:

```sh
pre-commit install -t pre-push
```

Or if you want e.g. want to run all checks manually for all files:

```sh
pre-commit run --all-files
```

---
