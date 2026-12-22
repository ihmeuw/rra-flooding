"""Shared helpers for the aggregate pipeline.

Two helpers, both intended for the pixel + hierarchy worker scripts:

- ``blocks_with_shapefile_intersections``: returns the set of block_keys
  whose footprint intersects at least one polygon in the hierarchy's
  raking shapefile. Used by the pixel launcher to prune the job graph
  and by ``hierarchy_main`` to prune the per-block read loop, so blocks
  that would produce empty raw-results never enter either workflow.

- ``NearestResampler``: caches a source-to-destination pixel index
  mapping for nearest-neighbor resampling. Built once per task; replaces
  per-iteration ``to_raster(...).resample_to(target, "nearest")`` calls
  with a ``numpy.ndarray.take`` plus an in-place NaN mask. Bit-for-bit
  equivalent to the legacy pipeline.

Source: ported from the climate-data repo's
``climate_data.aggregate.utils`` module after that project shipped both
optimizations in 2026-05.
"""
from __future__ import annotations

from pathlib import Path

import geopandas as gpd  # type: ignore
import numpy as np
import numpy.typing as npt
import pandas as pd  # type: ignore
import rasterio.warp  # type: ignore
import rasterra as rt  # type: ignore
from affine import Affine  # type: ignore


_RAKING_ROOT = Path("/mnt/team/rapidresponse/pub/population-model/admin-inputs/raking")


def _load_raking_shapes_full(full_aggregation_hierarchy: str) -> gpd.GeoDataFrame:
    """Load the full raking shapefile for a hierarchy (no bounds filter).

    Inlined from ``pixel_main.load_raking_shapes`` so this module stays
    importable without triggering pixel_main's argparse at import time.
    Kept in sync manually; if the routing logic changes in pixel_main,
    update here too.
    """
    if full_aggregation_hierarchy in ("gbd_2021", "gbd_2023"):
        shape_path = _RAKING_ROOT / f"shapes_{full_aggregation_hierarchy}.parquet"
        gdf = gpd.read_parquet(shape_path)
        pop_path = _RAKING_ROOT / f"population_{full_aggregation_hierarchy}.parquet"
        pop = pd.read_parquet(pop_path)
        keep_cols = ["location_id", "location_name", "most_detailed", "parent_id"]
        keep_mask = (
            (pop.year_id == pop.year_id.max())
            & (pop.most_detailed == 1)
        )
        return gdf.merge(pop.loc[keep_mask, keep_cols], on="location_id", how="left")
    if full_aggregation_hierarchy in ("lsae_1209", "lsae_1285"):
        shape_path = (
            _RAKING_ROOT / "gbd-inputs"
            / f"shapes_{full_aggregation_hierarchy}_a2.parquet"
        )
        return gpd.read_parquet(shape_path)
    msg = f"Unknown pixel hierarchy: {full_aggregation_hierarchy}"
    raise ValueError(msg)


def blocks_with_shapefile_intersections(
    hierarchy: str,
    modeling_frame: gpd.GeoDataFrame,
) -> set[str]:
    """Return the set of block_keys whose footprint intersects at least
    one polygon in the hierarchy's raking shapefile.

    Blocks not in this set produce empty raw-results (no shape contributes
    anything), so the pipeline can skip them safely. The hierarchy step's
    sum-then-divide aggregation treats zero-contribution blocks
    identically to no-contribution blocks, so the skip is mathematically
    lossless.
    """
    blocks_gdf = (
        modeling_frame[["block_key", "geometry"]]
        .dissolve(by="block_key")
        .reset_index()
    )
    shapes = _load_raking_shapes_full(hierarchy)
    if shapes.crs != blocks_gdf.crs:
        shapes = shapes.to_crs(blocks_gdf.crs)
    joined = gpd.sjoin(blocks_gdf, shapes, how="inner", predicate="intersects")
    return set(joined["block_key"].unique())


class NearestResampler:
    """Cached nearest-neighbor resampler from a fixed lat/lon source grid
    to a fixed equal-area destination raster.

    Built once per task with the source coord arrays (lat, lon) and a
    destination raster template. The build step computes a source-pixel
    flat-index array (one int per destination cell) by reprojecting
    destination pixel centers into the source CRS and snapping to the
    nearest source pixel. Subsequent ``apply(src_2d)`` calls reduce to
    a ``numpy.ndarray.take`` plus an in-place NaN mask, replacing the
    per-call geometric reprojection that ``rasterio.warp.reproject``
    performs.

    Equivalence: bit-for-bit identical to
    ``to_raster(...).resample_to(target, "nearest").astype(np.float32)._ndarray``
    on the same input, verified by unit tests and multi-block A/B in
    the climate-data repo this was ported from.

    Convention: source data is assumed to be in lat-descending order
    (typical for an xarray slice with ``slice(lat_max, lat_min)``).
    To match the existing pipeline's ``to_raster``, which flips
    ``data[::-1]`` so the underlying raster has row 0 = southernmost,
    the cached indices are computed against the *flipped* source
    orientation; :meth:`apply` performs the flip internally.
    """

    def __init__(
        self,
        flat_idx_safe: npt.NDArray[np.int64],
        in_bounds: npt.NDArray[np.bool_],
        src_h: int,
        src_w: int,
        dst_shape: tuple[int, int],
    ) -> None:
        self._flat_idx_safe = flat_idx_safe
        self._in_bounds = in_bounds
        self._src_h = src_h
        self._src_w = src_w
        self._dst_shape = dst_shape

    @classmethod
    def build(
        cls,
        src_lats: npt.NDArray[np.floating],
        src_lons: npt.NDArray[np.floating],
        src_crs: str,
        dst_template: rt.RasterArray,
    ) -> "NearestResampler":
        src_h, src_w = len(src_lats), len(src_lons)
        dlat = (src_lats[1:] - src_lats[:-1]).mean()
        dlon = (src_lons[1:] - src_lons[:-1]).mean()
        src_transform = Affine(
            a=dlon, b=0.0, c=src_lons[0],
            d=0.0, e=-dlat, f=src_lats[-1],
        )

        dst_transform = dst_template.transform
        dst_crs = dst_template.crs
        dst_h, dst_w = dst_template._ndarray.shape  # noqa: SLF001

        dst_cols, dst_rows = np.meshgrid(
            np.arange(dst_w) + 0.5,
            np.arange(dst_h) + 0.5,
        )
        dst_xs = dst_transform.a * dst_cols + dst_transform.b * dst_rows + dst_transform.c
        dst_ys = dst_transform.d * dst_cols + dst_transform.e * dst_rows + dst_transform.f

        src_xs, src_ys = rasterio.warp.transform(
            dst_crs, src_crs,
            dst_xs.ravel().tolist(),
            dst_ys.ravel().tolist(),
        )
        src_xs = np.array(src_xs).reshape(dst_h, dst_w)
        src_ys = np.array(src_ys).reshape(dst_h, dst_w)

        inv = ~src_transform
        src_pix_cols = inv.a * src_xs + inv.b * src_ys + inv.c
        src_pix_rows = inv.d * src_xs + inv.e * src_ys + inv.f

        row_idx = np.floor(src_pix_rows).astype(np.int32)
        col_idx = np.floor(src_pix_cols).astype(np.int32)

        in_bounds = (
            (row_idx >= 0) & (row_idx < src_h)
            & (col_idx >= 0) & (col_idx < src_w)
        )
        row_idx_clipped = np.clip(row_idx, 0, src_h - 1)
        col_idx_clipped = np.clip(col_idx, 0, src_w - 1)

        flat_idx = (
            row_idx_clipped.astype(np.int64) * src_w
            + col_idx_clipped.astype(np.int64)
        )
        flat_idx_safe = np.where(in_bounds, flat_idx, 0)

        return cls(
            flat_idx_safe=flat_idx_safe,
            in_bounds=in_bounds,
            src_h=src_h,
            src_w=src_w,
            dst_shape=(dst_h, dst_w),
        )

    @property
    def src_shape(self) -> tuple[int, int]:
        return (self._src_h, self._src_w)

    @property
    def dst_shape(self) -> tuple[int, int]:
        return self._dst_shape

    def apply(
        self,
        src_2d: npt.NDArray[np.floating],
    ) -> npt.NDArray[np.float32]:
        if src_2d.shape != (self._src_h, self._src_w):
            msg = (
                f"src_2d shape {src_2d.shape} does not match expected "
                f"({self._src_h}, {self._src_w})"
            )
            raise ValueError(msg)
        src_flat = src_2d[::-1].astype(np.float32, copy=False).ravel()
        out = src_flat.take(self._flat_idx_safe).reshape(self._dst_shape)
        np.putmask(out, ~self._in_bounds, np.float32(np.nan))
        return out
