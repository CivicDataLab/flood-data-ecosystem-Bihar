import os
import glob
import sys
import rasterio

# Command-line arguments
year = str(sys.argv[1])
input_dir = sys.argv[2]
output_dir = sys.argv[3]

# Create output directory if it doesn't exist
os.makedirs(output_dir, exist_ok=True)

# Find input files
files = glob.glob(
    os.path.join(input_dir, f"bihar_*_*_*_{year}_*.tif")
)

above_65_files = []
young_files = []

for file in files:
    parts = os.path.basename(file).split("_")
    age = int(parts[3])

    if age >= 65:
        above_65_files.append(file)
    elif age <= 5:
        young_files.append(file)

if not above_65_files:
    raise ValueError(f"No files found for age >=65 for year {year}")

if not young_files:
    raise ValueError(f"No files found for age <=5 for year {year}")

# -------------------------------
# Senior population raster
# -------------------------------
raster = rasterio.open(above_65_files[0])
senior_raster_array = raster.read(1)

for file in above_65_files[1:]:
    senior_raster_array += rasterio.open(file).read(1)

meta = raster.meta.copy()
meta.update({
    "compress": "deflate",
    "crs": raster.crs,
    "transform": raster.transform
})

senior_output = os.path.join(
    output_dir,
    f"aged_population_assam_{year}.tif"
)

with rasterio.open(senior_output, "w", **meta) as dst:
    dst.write(senior_raster_array, 1)

# -------------------------------
# Young population raster
# -------------------------------
raster = rasterio.open(young_files[0])
young_raster_array = raster.read(1)

for file in young_files[1:]:
    young_raster_array += rasterio.open(file).read(1)

meta = raster.meta.copy()
meta.update({
    "compress": "deflate",
    "crs": raster.crs,
    "transform": raster.transform
})

young_output = os.path.join(
    output_dir,
    f"young_population_assam_{year}.tif"
)

with rasterio.open(young_output, "w", **meta) as dst:
    dst.write(young_raster_array, 1)

print(f"Saved: {senior_output}")
print(f"Saved: {young_output}")