import os
import pandas as pd
from pathlib import Path
import re

main_directory = Path.cwd() / 'Sources'
print(main_directory)


def load_csvs(path, dfs_list):
    csv_files = list(path.glob('*.csv'))
    print(f"{path} -> {len(csv_files)} files found")
    return csv_files


# Iterate through all folders and sub-folders
for root, dirs, files in os.walk(main_directory):
    root_path = Path(root)

    if 'variables' in root_path.parts:
        csv_files = list(root_path.glob('*.csv'))
        dfs = []
        for csv in csv_files:
            if any(folder in str(csv.parts) for folder in ['BHARATMAPS', 'IMD', 'ANTYODAYA']):
                timeperiod = ''
                file_name = csv.stem
            elif any(folder in str(csv.parts) for folder in ['WORLDPOP']):
                year_match = re.findall(r'\d{4}', csv.name)
                timeperiod = year_match[0]
                file_name = csv.stem[:-5]
            else:
                date_match = re.findall(r'\d{4}_\d{2}', csv.name)
                if date_match:
                    timeperiod = date_match[0]
                    file_name = csv.stem[:-8]

            df = pd.read_csv(csv)
            df['timeperiod'] = timeperiod
            dfs.append(df)

        if dfs:
            master_df = pd.concat(dfs)
            master_df.to_csv(main_directory / f'master/{file_name}.csv', index=False)

# IMD - rainfall
path = main_directory / 'IMD' / 'data' / 'rain' / 'csv'
csvs = list(path.glob('*.csv'))
print(f"IMD rainfall: {len(csvs)} files found at {path}")
if not csvs:
    raise FileNotFoundError(f"No CSV files found in {path}")

dfs = []
for csv in csvs:
    month = re.findall(r'\d{4}_\d{2}', csv.name)[0]
    df = pd.read_csv(csv)
    df['timeperiod'] = month
    dfs.append(df)

master_df = pd.concat(dfs)
master_df = master_df.rename(columns={'max': 'max_rain', 'mean': 'mean_rain', 'sum': 'sum_rain'})

# NOTE: CSVs written before 2025_01 name the id column 'object_idid' and hold
# values taken from <month>_resampled2.tif (i.e. divided by 625), while 2025_01
# onwards name it 'object_id' and come from <month>_resampled.tif. Coalescing the
# two id columns here would join the older months at 1/625 of the later scale, so
# it is deliberately NOT done: master2.py leaves those months unmatched and fills
# them with each sub-district's mean instead. The real fix is to regenerate the
# pre-2025 CSVs with Sources/IMD/scripts/main_copy.py.
master_df.to_csv(main_directory / 'master/rainfall.csv', index=False)

# NASADEM - elevation (static)
path = main_directory / 'NASADEM' / 'data' / 'variables' / 'elevation'
csvs = list(path.glob('*.csv'))
print(f"NASADEM elevation: {len(csvs)} files found at {path}")
if not csvs:
    raise FileNotFoundError(f"No CSV files found in {path}")

dfs = []
for csv in csvs:
    df = pd.read_csv(csv)
    df['timeperiod'] = ''
    dfs.append(df)

master_df = pd.concat(dfs)
master_df.to_csv(main_directory / 'master/elevation.csv', index=False)

# BHUVAN - inundation
path = main_directory / 'BHUVAN' / 'data' / 'variables' / 'inundation_pct'
csvs = list(path.glob('*.csv'))
print(f"BHUVAN inundation: {len(csvs)} files found at {path}")
if not csvs:
    raise FileNotFoundError(f"No CSV files found in {path}")

dfs = []
for csv in csvs:
    month = re.findall(r'\d{4}_\d{2}', csv.name)[0]
    df = pd.read_csv(csv)
    df['timeperiod'] = month
    dfs.append(df)

master_df = pd.concat(dfs)
master_df.to_csv(main_directory / 'master/inundation.csv', index=False)

# # NRSC - runoff
# path = main_directory / 'NRSC' / 'data' / 'variables' / 'runoff'
# csvs = list(path.glob('*.csv'))
# print(f"NRSC runoff: {len(csvs)} files found at {path}")
# if not csvs:
#     raise FileNotFoundError(f"No CSV files found in {path}")

# dfs = []
# for csv in csvs:
#     month = re.findall(r'\d{4}_\d{2}', csv.name)[0]
#     df = pd.read_csv(csv)
#     df['timeperiod'] = month
#     dfs.append(df)

# master_df = pd.concat(dfs)
# master_df.to_csv(main_directory / 'master/runoff.csv', index=False)