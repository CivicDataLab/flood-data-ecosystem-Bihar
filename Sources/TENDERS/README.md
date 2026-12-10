# Tenders
Public procurement datasets are scraped from the [Bihar Tenders](https://eproc2.bihar.gov.in/) website. Flood tenders are identified and geotagged with revenue circles using the names of blocks, revenue circles etc., present in tender work descriptions, Refrence IDs etc.

**Variables extracted from the source:** Count and Sum of Tenders, with various sub types.
1. `total-tender-awarded-value`: Total value of flood related tenders
2. `sdrf-tenders-awarded-value`: This variable gives information of total value of tenders that were granted under State Disaster Response Fund
3. `RIDF-tenders-awarded-value`: RIDF is the Rural Infrastructure Development Fund maintained by NABARD. This variable gives information of total value of tenders that were granted under RIDF.
4. `restoration-measures-tenders-awarded-value`: This variable gives sum of all tenders that are flagged as Restoration Measures
5. `relief-and-mitigation-sanction-value`: This variable gives sum of all tenders that are flagged as Relief and Mitigation
6. `preparedness-measures-tenders-awarded-value`: This variable gives sum of all tenders that are flagged as Preparedness Measures
7. `others-tenders-awarded-value`: Every flood related tender is flagged as either "Relief and Mitigation", "Restoration Measures", "Preparedness Measures" or "Others" based on key words. This column gives sum of all tenders that are flagged as Others

Each of the above also has a `-fy-cumsum` counterpart in `MASTER_VARIABLES.csv`, which is
the running total of that variable within the financial year (April to March); it resets
every April and carries forward across months with no tenders. These columns are added by
`master2.py`, not by the tender scripts.

**Note on scheme variables:** no tender scraped from the Bihar portal so far mentions a
scheme (0 matches for SDRF, SOPD, RIDF, NDRF, SDMF, CIDF or LTIF across the full corpus),
and there is no state sanctions dataset for Bihar yet. `sdrf-tenders-awarded-value` and
`sdrf-sanctions-awarded-value` are therefore written into `MASTER_VARIABLES.csv` as zero
columns so the downstream schema stays stable. Scheme variables are generated automatically
by `transformer_4.py` as soon as the source data starts carrying scheme information.

## Project Structure
- `scripts` : Contains the scripts used to obtain the data
    - `tender_tagging.py`: Shared scheme and response-type tagging logic (the response-type taxonomy is defined here)
    - `flood_tenders_1.py`: Identification of flood tenders
    - `geocode_district_2.py`: Python script to Geocode the tenders at the district-level using keyword matching
    - `geocode_blocks_3.py`: Python script to Geocode the tenders at the block level using keyword matching against Indian Village shapefile
- `data`: Contains datasets generated using the scripts
    - `monthly_tenders`: Contains all the AOC tenders scraped from the tender website, organized by month and concatenated into a single file per month.
    - `flood_tenders`: Contains a subset of the "monthly_tenders", that have been identified to be used for flood response using pattern matching algorithms
    - `variables`: Contains individual folders for each of the variables listed above. Each folder contains month-wise csv files with details of tenders received that correspond to each variable.
   
