"""
Extract male/female age-structure from WorldPop .tif rasters
per subdistrict of Bihar using a GeoJSON boundary file.

Output: {object_id}_agesexpyramid_{year}.csv for each subdistrict.
"""

import os
import numpy as np
import pandas as pd
import geopandas as gpd
import rasterio
from rasterio.mask import mask
from shapely.geometry import mapping

# ──────────────────────────────────────────────
# INPUTS — edit these
# ──────────────────────────────────────────────

# Path to GeoJSON with subdistrict polygons
GEOJSON_PATH = r"D:\CDL\flood-data-ecosystem-Bihar\Maps\br-ids-drr_shapefile\Bihar_Subdistrict_final_modified.geojson"

# Column in GeoJSON that holds the unique subdistrict ID
OBJECT_ID_COL = "object_idid"

# Directory containing WorldPop .tif files
TIF_DIR = r"D:\CDL\flood-data-ecosystem-Bihar\Sources\WORLDPOP\bihar_tifs"

# Year label used in output filenames
YEAR = "2026"

# Output directory for CSVs
OUTPUT_DIR = r"D:\CDL\flood-data-ecosystem-Bihar\Sources\WORLDPOP\data\agesexstructure"

# ──────────────────────────────────────────────
# TIF filename pattern mapping
# ──────────────────────────────────────────────
# WorldPop files are typically named like:
#   ind_m_0_2020.tif  (male, age 0)
#   ind_f_15_2020.tif (female, age 15)
#
# Adjust the prefix / suffix / delimiter below to match your files.

COUNTRY_CODE = "ind"          # WorldPop country prefix
AGE_GROUPS = [0, 1, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55, 60, 65, 70, 75, 80]
SEXES = {"m": "male", "f": "female"}

def tif_filename(sex_code: str, age: int) -> str:
    """Build the .tif filename for a given sex code and age group."""
    return f"{COUNTRY_CODE}_{sex_code}_{age}_{YEAR}.tif"


# ──────────────────────────────────────────────
# Processing
# ──────────────────────────────────────────────

def extract_population(tif_path: str, geometry) -> float:
    """Clip a raster to a polygon and return the summed population."""
    with rasterio.open(tif_path) as src:
        geom = [mapping(geometry)]
        try:
            out_image, _ = mask(src, geom, crop=True, nodata=src.nodata, all_touched=True)
        except ValueError:
            # geometry doesn't overlap raster
            return 0.0

        data = out_image[0]  # single band
        nodata = src.nodata

        if nodata is not None:
            valid = data[data != nodata]
        else:
            valid = data[~np.isnan(data)]

        return float(np.nansum(valid))


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    gdf = gpd.read_file(GEOJSON_PATH)
    print(f"Loaded {len(gdf)} subdistricts from {GEOJSON_PATH}")

    # Ensure CRS matches WorldPop (EPSG:4326)
    if gdf.crs and gdf.crs.to_epsg() != 4326:
        gdf = gdf.to_crs(epsg=4326)

    # Verify all expected .tifs exist
    missing = []
    for sex_code in SEXES:
        for age in AGE_GROUPS:
            fp = os.path.join(TIF_DIR, tif_filename(sex_code, age))
            if not os.path.exists(fp):
                missing.append(fp)
    if missing:
        print(f"WARNING: {len(missing)} .tif files not found:")
        for m in missing[:5]:
            print(f"  {m}")
        if len(missing) > 5:
            print(f"  ... and {len(missing) - 5} more")

    for idx, row in gdf.iterrows():
        obj_id = row[OBJECT_ID_COL]
        geom = row.geometry
        records = []

        for sex_code, sex_label in SEXES.items():
            for age in AGE_GROUPS:
                tif_path = os.path.join(TIF_DIR, tif_filename(sex_code, age))
                if not os.path.exists(tif_path):
                    pop = np.nan
                else:
                    pop = extract_population(tif_path, geom)

                records.append({
                    "age_group": age,
                    "sex": sex_label,
                    "population": round(pop, 2)
                })

        df = pd.DataFrame(records)
        out_path = os.path.join(OUTPUT_DIR, f"{obj_id}_agesexpyramid_{YEAR}.csv")
        df.to_csv(out_path, index=False)
        print(f"[{idx + 1}/{len(gdf)}] {obj_id} -> {out_path}")

    print("Done.")


if __name__ == "__main__":
    main()