import os
import sys
from datetime import datetime
import geopandas as gpd
import imdlib as imd
import numpy as np
import pandas as pd
import rasterio
import rasterstats
from rasterio.crs import CRS
from rasterio.transform import Affine
from rasterio.warp import Resampling, reproject

CURRENT_FOLDER = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.abspath(os.path.join(CURRENT_FOLDER, "..", "..", ".."))
DATA_FOLDER = os.path.abspath(CURRENT_FOLDER + "/../" + "data")
TIFF_DATA_FOLDER = os.path.join(DATA_FOLDER, "rain", "tiff")
CSV_DATA_FOLDER = os.path.join(DATA_FOLDER, "rain", "csv")

ADMIN_BDRY_GDF = gpd.read_file(
    os.path.join(
        REPO_ROOT,
        "Maps",
        "br-ids-drr_shapefile",
        "Bihar_subdistrict_final_4326.geojson",
    )
)


def download_data(year: int, start_date: str, end_date: str):
    """
    Download year wise data in the DATA_FOLDER
    The year wise data has datapoint for all days of all months
    """
    current_year = datetime.now().year
    if year == current_year:
        imd.get_real_data(
            var_type="rain",
            start_dy=start_date,
            end_dy=end_date,
            file_dir=DATA_FOLDER,
        )
    else:
        imd.get_data(
            var_type="rain",
            start_yr=year,
            end_yr=year,
            fn_format="yearwise",
            file_dir=DATA_FOLDER,
        )
    return None


def _warp_sum(src_filename: str, dst_filename: str, resolution: float = 0.01):
    """
    Equivalent of `gdalwarp -tr 0.01 -0.01 -r sum src dst -co COMPRESS=DEFLATE`,
    done through rasterio so that no GDAL command line tools are required.
    """
    with rasterio.open(src_filename) as src:
        left, bottom, right, top = src.bounds
        width = int(round((right - left) / resolution))
        height = int(round((top - bottom) / resolution))
        dst_transform = Affine(resolution, 0.0, left, 0.0, -resolution, top)

        meta = src.meta.copy()
        meta.update(
            transform=dst_transform,
            width=width,
            height=height,
            compress="DEFLATE",
        )

        with rasterio.open(dst_filename, "w", **meta) as dst:
            reproject(
                source=rasterio.band(src, 1),
                destination=rasterio.band(dst, 1),
                src_transform=src.transform,
                src_crs=src.crs,
                src_nodata=src.nodata,
                dst_transform=dst_transform,
                dst_crs=src.crs,
                dst_nodata=src.nodata,
                resampling=Resampling.sum,
            )


def _divide(src_filename: str, dst_filename: str, divisor: float = 625.0):
    """
    Equivalent of `gdal_calc.py -A src --outfile dst --calc="A/625"`.
    """
    with rasterio.open(src_filename) as src:
        array = src.read(1)
        meta = src.meta.copy()
        meta.update(compress="DEFLATE")
        nodata = src.nodata

    mask = array == nodata if nodata is not None else np.zeros(array.shape, bool)
    array = array / divisor
    if nodata is not None:
        array[mask] = nodata

    with rasterio.open(dst_filename, "w", **meta) as dst:
        dst.write(array.astype(meta["dtype"]), 1)


def transform_resample_monthly_tif_filenames(tif_filename: str):
    """
    Transform and resample monthly tif files
    """

    # Define the transformation parameters
    pixel_width = 0.25
    rot_x = 0.0  # Rotation and shear parameter in X direction (typically 0)
    rot_y = 0.0  # Rotation and shear parameter in Y direction (typically 0)
    pixel_height = (
        -0.25
    )  # Pixel height (negative because of the raster's coordinate system)
    x_coordinate = 66.375  # X-coordinate of the top-left corner of the raster
    y_coordinate = 38.625  # Y-coordinate of the top-left corner of the raster

    # Create an Affine transformation object
    new_transform = Affine(
        pixel_width, rot_x, x_coordinate, rot_y, pixel_height, y_coordinate
    )

    with rasterio.open(tif_filename, "r+") as raster:
        raster.crs = CRS.from_epsg(4326)
        raster_array = raster.read(1)

        nan_mask = np.isnan(raster_array)
        raster_array[nan_mask] = -999

        raster.nodata = -999

        raster.transform = new_transform

    meta = raster.meta
    meta["transform"] = raster.transform
    reversed_data = np.flipud(raster_array)

    with rasterio.open(
        tif_filename.replace(".tif", "_flipped.tif"), "w", **meta
    ) as dst:
        dst.write(reversed_data, 1)

    _warp_sum(
        tif_filename.replace(".tif", "_flipped.tif"),
        tif_filename.replace(".tif", "_resampled.tif"),
    )

    # Divide each pixel by 625 to maintain overall sum_rainfall (625 small pixels = 1 big pixel based on our ts and tr)
    _divide(
        tif_filename.replace(".tif", "_resampled.tif"),
        tif_filename.replace(".tif", "_resampled2.tif"),
    )


def parse_and_format_data(year: int, start_date: str, end_date: str):
    """
    Parses the year wise data in the DATA_FOLDER and formats to required type
    """
    current_year = datetime.now().year
    if year == current_year:
        data = imd.open_real_data(
            var_type="rain",
            start_dy=start_date,
            end_dy=end_date,
            file_dir=DATA_FOLDER,
        )
    else:
        data = imd.open_data(
            var_type="rain",
            start_yr=year,
            end_yr=year,
            fn_format="yearwise",
            file_dir=DATA_FOLDER,
        )

    dataset = data.get_xarray()

    # Remove NaN values
    dataset = dataset.where(dataset["rain"] != -999.0)
    # Group the dataset by month
    dataset = dataset.groupby("time.month")

    # Make sure TIFF_DATA_FOLDER exists
    os.makedirs(TIFF_DATA_FOLDER, exist_ok=True)

    # For each month in the dataset, save the total rain in tif format
    for el in dataset:
        month = el[1]["time.month"].to_dict()["data"][0]
        if month < 10:
            month_wise_tif_filename = TIFF_DATA_FOLDER + "/{}_0{}.tif".format(
                year, month
            )
        else:
            month_wise_tif_filename = TIFF_DATA_FOLDER + "/{}_{}.tif".format(
                year, month
            )

        el[1]["rain"].sum("time").rio.to_raster(month_wise_tif_filename)

        transform_resample_monthly_tif_filenames(month_wise_tif_filename)

    # Save yearwise file as geotiff, this is used in getting crs
    data.to_geotiff("{}.tif".format(year), TIFF_DATA_FOLDER)

    return None


def retrieve_assam_revenue_circle_data(year: int, months: list):
    """
    Retrives Bihar revenue circle data from the year wise .tif file
    """
    for month in months:
        month_and_year_filename = "{}_{}".format(str(year), str(month))
        try:
            raster = rasterio.open(
                os.path.join(
                    TIFF_DATA_FOLDER,
                    "{}_resampled.tif".format(month_and_year_filename),
                )
            )
            print(f"Processing for {month_and_year_filename}")
        except rasterio.errors.RasterioIOError:
            print(f"Skipping for {month_and_year_filename} - File Not Found!!")
            continue

        raster_array = raster.read(1)

        mean_dicts = rasterstats.zonal_stats(
            ADMIN_BDRY_GDF.to_crs(raster.crs),
            raster_array,
            affine=raster.transform,
            stats=["count", "mean", "sum", "max"],
            nodata=raster.nodata,
            geojson_out=True,
        )

        dfs = []

        for revenue_circle in mean_dicts:
            dfs.append(pd.DataFrame([revenue_circle["properties"]]))

        zonal_stats_df = pd.concat(dfs).reset_index(drop=True)

        os.makedirs(CSV_DATA_FOLDER, exist_ok=True)

        zonal_stats_df.to_csv(
            CSV_DATA_FOLDER + "/{}.csv".format(month_and_year_filename), index=False
        )

    return None


if __name__ == "__main__":

    year = 2026

    # IF the year is current year, specify start and end date
    start_date = "2026-09-01"
    end_date = "2026-09-30"
    months = ["09"]

    download_data(year, start_date=start_date, end_date=end_date)
    parse_and_format_data(year, start_date=start_date, end_date=end_date)
    retrieve_assam_revenue_circle_data(year, months)
