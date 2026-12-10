"""Download BHUVAN flood inundation layers as watermark-free GeoTIFFs.

Same job as gdal_wms.py + remove_watermark.py, but through plain WMS GetMap
requests instead of the GDAL WMS driver, which is not installed here. The
output grid matches gdal_wms.py exactly (bbox of data/inundation.xml warped to
0.00044915 degrees, ~50m), so the monthly variables stay comparable with the
2021-2025 CSVs already in data/variables/inundation_pct.

Usage (run from the repository root):
    python3 Sources/BHUVAN/scripts/fetch_wms_tiffs.py --dates 2026_21_09_18,2026_20_09_18
    python3 Sources/BHUVAN/scripts/fetch_wms_tiffs.py --month 2026_09
    python3 Sources/BHUVAN/scripts/fetch_wms_tiffs.py --list-dates
"""

import argparse
import io
import os
import re
import time

import numpy as np
import rasterio
import requests
from PIL import Image
from rasterio.transform import from_origin

# Grid taken from scripts/gdal_wms.py / data/inundation.xml
BBOX = (83.31, 24.28, 88.30, 27.86)  # lon_w, lat_s, lon_e, lat_n
RESOLUTION = 0.00044915
WMS_URL = "https://bhuvan-gp1.nrsc.gov.in/bhuvan/wms"
STATE_CODE = "br"
# Bhuvan serves 4096px GetMap requests, so the state needs only a handful.
MAX_REQUEST_PX = 4096

# Bihar's entry in the "Recent Floods" dropdown of the flood tool.
FLOOD_TOOL_URL = "https://bhuvan-app1.nrsc.gov.in/disaster/usrtasks/flood/flood.php"
DROPDOWN_ID = "minus102"


def list_available_dates():
    """Scrape the layer names Bhuvan offers for Bihar, newest first."""
    from bs4 import BeautifulSoup

    response = requests.get(FLOOD_TOOL_URL, timeout=60)
    response.raise_for_status()
    container = BeautifulSoup(response.text, "lxml").find(id=DROPDOWN_ID)
    if container is None:
        raise RuntimeError(f"Could not find dropdown {DROPDOWN_ID} on the flood tool page")
    layers = re.findall(r'loadfloodmap\("[^"]+","[^"]+","([^"]+)"', str(container))
    return [layer.split("_", 1)[1] for layer in layers if layer.startswith(STATE_CODE + "_")]


def fetch_block(layer, x0, y0, width, height, retries=3):
    """GetMap one block of the grid and return its alpha band."""
    lon_w = BBOX[0] + x0 * RESOLUTION
    lon_e = BBOX[0] + (x0 + width) * RESOLUTION
    lat_n = BBOX[3] - y0 * RESOLUTION
    lat_s = BBOX[3] - (y0 + height) * RESOLUTION

    params = {
        "LAYERS": f"flood:{layer}",
        "TRANSPARENT": "TRUE",
        "SERVICE": "WMS",
        "VERSION": "1.1.1",
        "REQUEST": "GetMap",
        "STYLES": "",
        "FORMAT": "image/png",
        "SRS": "EPSG:4326",
        "BBOX": f"{lon_w},{lat_s},{lon_e},{lat_n}",
        "WIDTH": str(width),
        "HEIGHT": str(height),
    }

    for attempt in range(retries):
        try:
            response = requests.get(WMS_URL, params=params, timeout=120)
            image = Image.open(io.BytesIO(response.content))
            array = np.asarray(image.convert("RGBA"))
            # Band 4 == 255 is an inundated pixel; see remove_watermark.py.
            return (array[:, :, 3] == 255).astype(np.uint8)
        except Exception as exc:  # noqa: BLE001 - any failure is worth one retry
            if attempt == retries - 1:
                raise
            print(f"    block ({x0},{y0}) failed ({exc}); retrying")
            time.sleep(3)


def fetch_date(date_string, out_dir):
    """Write one date's inundation raster on the gdal_wms.py grid."""
    width = int(np.ceil((BBOX[2] - BBOX[0]) / RESOLUTION))
    height = int(np.ceil((BBOX[3] - BBOX[1]) / RESOLUTION))
    layer = f"{STATE_CODE}_{date_string}"
    out_path = os.path.join(out_dir, f"{date_string}_watermarkremoved.tif")

    print(f"  {layer}: {width} x {height} px")
    inundation = np.zeros((height, width), dtype=np.uint8)
    for y0 in range(0, height, MAX_REQUEST_PX):
        for x0 in range(0, width, MAX_REQUEST_PX):
            block_h = min(MAX_REQUEST_PX, height - y0)
            block_w = min(MAX_REQUEST_PX, width - x0)
            inundation[y0:y0 + block_h, x0:x0 + block_w] = fetch_block(
                layer, x0, y0, block_w, block_h
            )

    if not inundation.any():
        print(f"  Warning: {layer} returned no inundated pixels")

    meta = {
        "driver": "GTiff",
        "height": height,
        "width": width,
        "count": 1,
        "dtype": "uint8",
        "crs": "EPSG:4326",
        "transform": from_origin(BBOX[0], BBOX[3], RESOLUTION, RESOLUTION),
        "compress": "deflate",
        "tiled": True,
    }
    with rasterio.open(out_path, "w", **meta) as dst:
        dst.write(inundation, 1)

    print(f"  Saved {out_path} ({int(inundation.sum())} inundated px)")
    return out_path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dates", help="Comma separated dates, e.g. 2026_21_09_18")
    parser.add_argument("--month", action="append", default=[],
                        help="Fetch every available date of a month, e.g. 2026_09")
    parser.add_argument("--list-dates", action="store_true", help="List available dates and exit")
    parser.add_argument("--out-dir", default=None, help="Defaults to the removed_watermarks folder")
    args = parser.parse_args()

    if args.list_dates:
        for date_string in list_available_dates():
            print(date_string)
        return

    dates = []
    if args.dates:
        dates.extend(d.strip() for d in args.dates.split(",") if d.strip())
    if args.month:
        available = list_available_dates()
        for month in args.month:
            year, month_number = month.split("_")
            matching = [d for d in available
                        if d.startswith(year + "_") and d.split("_")[2] == month_number]
            print(f"{month}: {len(matching)} dates available")
            dates.extend(matching)
    if not dates:
        parser.error("nothing to do: pass --dates, --month or --list-dates")

    out_dir = args.out_dir or os.path.join(
        os.getcwd(), "Sources/BHUVAN/data/tiffs/removed_watermarks"
    )
    os.makedirs(out_dir, exist_ok=True)

    tic = time.perf_counter()
    done, failed = [], []
    for i, date_string in enumerate(dict.fromkeys(dates), start=1):
        print(f"[{i}/{len(set(dates))}] {date_string}")
        existing = os.path.join(out_dir, f"{date_string}_watermarkremoved.tif")
        if os.path.exists(existing):
            print("  already downloaded, skipping")
            done.append(existing)
            continue
        try:
            done.append(fetch_date(date_string, out_dir))
        except Exception as exc:  # noqa: BLE001 - keep going through the list
            print(f"  Error: {exc}")
            failed.append(date_string)

    print(f"\n{len(done)} rasters ready, {len(failed)} failed in {time.perf_counter() - tic:.0f}s")
    if failed:
        print("Failed dates:", ", ".join(failed))


if __name__ == "__main__":
    main()
