import os, glob, sys
import rasterio

year = str(sys.argv[1])
RASTER_DIR = r'D:\CDL\flood-data-ecosystem-Bihar\Sources\WORLDPOP\bihar_tifs'

def load_sum(pattern):
    files = glob.glob(os.path.join(RASTER_DIR, pattern))
    if not files:
        raise FileNotFoundError(f"No files match {pattern} in {RASTER_DIR}")
    first = rasterio.open(files[0])
    arr = first.read(1)
    for fp in files[1:]:
        arr = arr + rasterio.open(fp).read(1)
    return arr, first

# FEMALE — match the female bands only
f_arr, ref = load_sum(f'*_f_*_{year}*.tif')

# MALE — match the male bands only
m_arr, _   = load_sum(f'*_m_*_{year}*.tif')

# avoid divide-by-zero
import numpy as np
sex_ratio = np.where(m_arr == 0, 0, f_arr / m_arr)

meta = ref.meta
meta['compress'] = 'deflate'
meta['dtype'] = 'float32'

out = os.path.join(RASTER_DIR, f'sexratio_bihar_{year}.tif')
with rasterio.open(out, 'w', **meta) as dst:
    dst.write(sex_ratio.astype('float32'), 1)
print('saved:', out)