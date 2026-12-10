import pandas as pd
import os
import glob
import datetime
import geopandas as gpd
import warnings
warnings.filterwarnings("ignore")

variables_data_path = os.getcwd() + r'/Sources/master/'
od_sd = gpd.read_file(os.getcwd()+r'/Maps/br-ids-drr_shapefile/Bihar_subdistrict_final_4326_reduced.json')

date_range = pd.date_range(start="2021-04-01", end="2026-10-31", freq='MS')

# Format the date values as "YYYY_MM" strings
formatted_dates = [date.strftime('%Y_%m') for date in date_range]

# Create a Pandas DataFrame with the values
dfs = []
for year_month in formatted_dates:
    df = od_sd[['sdtname', 'object_id','st_area(shape)','dtname']]
    df.columns = ['sdtname', 'object_id', 'st_area(shape)','district']
    df['timeperiod'] = year_month
    dfs.append(df)
master_df = pd.concat(dfs).reset_index(drop = True)
#df = pd.DataFrame({'timeperiod': formatted_dates})
print(master_df)

# Government response variables, named as in the data dictionary.
# Bihar's tender text never mentions a scheme (0 hits for SDRF/SOPD/RIDF across
# all scraped tenders) and there is no sanctions dataset for the state yet, so
# the SDRF variables have no source: they are created as zero columns further
# below to keep the downstream schema stable.
government_response_variables = ['total_tender_awarded_value',
                                 'sdrf_tenders_awarded_value',
                                 'sdrf_sanctions_awarded_value',
                                 'restoration_measures_tenders_awarded_value',
                                 'relief_and_mitigation_sanction_value',
                                 'preparedness_measures_tenders_awarded_value',
                                 'others_tenders_awarded_value']

# Cumulative-within-financial-year versions of the above, per the data dictionary.
fy_cumsum_variables = ['total_tender_awarded_value',
                       'sdrf_tenders_awarded_value',
                       'sdrf_sanctions_awarded_value',
                       'restoration_measures_tenders_awarded_value',
                       'relief_and_mitigation_sanction_value',
                       'others_tenders_awarded_value']

# Variables for model input
monthly_variables = ['total_tender_awarded_value',
                     #'SOPD_tenders_awarded_value',
                     #'RIDF_tenders_awarded_value', #'LTIF_tenders_awarded_value', 'CIDF_tenders_awarded_value',
                      'preparedness_measures_tenders_awarded_value',
                      'restoration_measures_tenders_awarded_value',
                      'relief_and_mitigation_sanction_value',
                      'others_tenders_awarded_value',
                      #'Total_Animal_Washed_Away', 'Total_Animal_Affected',
                      #'Population_affected_Total', 'Crop_Area',
                      #'Male_Camp', 'Female_Camp', 'Children_Camp',
                     #'Total_House_Fully_Damaged',
                     #'Human_Live_Lost_Children', 'Human_Live_Lost_Female', 'Human_Live_Lost_Male',
                     #'Embankments affected', 'Roads', 'Bridge', 'Embankment breached',
                     'rainfall',#'runoff',
                     #'ndvi_subdis', 'ndbi_subdis',
                     'inundation', #'riverlevel'
                     ]

for variable in monthly_variables:
    print(variable)
    variable_df = pd.read_csv(variables_data_path + variable + '.csv', dtype={'timeperiod': str}).fillna('')
    #print(variable_df)
    #if variable in ['ndvi_subdis', 'ndbi_subdis']:
    #    continue#variable_df = variable_df.rename(columns = {'mean':'mean_'+variable[:4]})
    variable_df = variable_df.drop_duplicates()
    master_df = master_df.merge(variable_df, on=['object_id', 'timeperiod'], how='left')
    
    master_df = master_df.drop(columns=master_df.filter(regex='_x$|_y$').columns)

# Government response variables that have no source data in Bihar yet.
for variable in government_response_variables:
    if variable not in master_df.columns:
        print(f'{variable}: no source data available, filling with 0')
        master_df[variable] = 0.0
    master_df[variable] = pd.to_numeric(master_df[variable], errors='coerce').fillna(0.0)

# Cumulative sum within the financial year (April - March)
month_number = master_df['timeperiod'].str[-2:].astype(int)
master_df['financial_year'] = master_df['timeperiod'].str[:4].astype(int) - (month_number < 4).astype(int)
master_df = master_df.sort_values(['object_id', 'timeperiod'])

for variable in fy_cumsum_variables:
    master_df[variable + '_fy_cumsum'] = master_df.groupby(
        ['object_id', 'financial_year'])[variable].cumsum()

master_df = master_df.drop(columns=['financial_year']).reset_index(drop=True)

'''
master_df['Relief_Camp_inmates'] = master_df['Male_Camp'].fillna(0).astype(int) \
    + master_df['Female_Camp'].fillna(0).astype(int) \
    + master_df['Children_Camp'].fillna(0).astype(int)
master_df['Human_Live_Lost'] = master_df['Human_Live_Lost_Children'].fillna(0).astype(int) \
    + master_df['Human_Live_Lost_Female'].fillna(0).astype(int) \
    + master_df['Human_Live_Lost_Male'].fillna(0).astype(int)


master_df = master_df.drop(['Male_Camp', 'Female_Camp', 'Children_Camp',
                            'Human_Live_Lost_Male', 'Human_Live_Lost_Children', 'Human_Live_Lost_Female'], axis=1)

'''
#Annual variables
master_df['year'] = master_df['timeperiod'].str[:4].astype(int)
annual_variables = ['mean_sex_ratio', 'sum_aged_population', 'sum_young_population', 
                    'sum_population']#,
                    #'final_lu']

for variable in annual_variables:
    variable_df = pd.read_csv(variables_data_path + variable + '.csv', dtype={'timeperiod': str}).fillna('')
    variable_df = variable_df.rename(columns = {'timeperiod': 'year'})
    variable_df['year'] = variable_df['year'].astype(int)
    master_df = master_df.merge(variable_df,
                                on = ['object_id', 'year'],
                                how='left')

zero_counts = master_df.apply(lambda x: (x == 0).sum())

print(zero_counts)
print(master_df.columns)

# one-time variables
onetime_variables = ['school_count', 'RailLengths', 'RoadLengths','health_count',#'gcn250_average', 
                     'elevation',
                      'antyodaya_variables'#, 'drainage_density','distance_from_river','distance_from_sea']
                     #'distance_from_river_polygon',
                     ]
master_df['year'] = ''

for variable in onetime_variables:
    print(variable)
    variable_df = pd.read_csv(variables_data_path + variable + '.csv', dtype={'timeperiod': str}).fillna('')
    #columns_to_drop = [col for col in ['timeperiod', 'dtname','st_area(shape)','district'] if col in variable_df.columns]
    #if columns_to_drop:
    #    variable_df = variable_df.drop(columns=columns_to_drop)
    variable_df['year'] = ''
    print(f"master_df shape: {master_df.shape}")
    print(f"variable_df shape: {variable_df.shape}")
    master_df = master_df.merge(variable_df,
                                on = ['object_id', 'year']
                                ,how='left')
    master_df = master_df.drop(columns=master_df.filter(regex='_y$').columns)
    master_df.columns = master_df.columns.str.replace('_x$', '', regex=True)



#master_df = master_df.drop([#'year', #'count_gcn250_pixels',
#                            'count_bhuvan_pixels', 'count_inundated_pixels'], axis=1)

#master_df['year'] = master_df['timeperiod'].str[:4]
#master_df['month'] = master_df['timeperiod'].str[-2:]
print(master_df.columns)

#mean of sd
master_df['max_rain'] = master_df['max_rain'].fillna(master_df.groupby(['object_id'])['max_rain'].transform('mean'))
master_df['mean_rain'] = master_df['mean_rain'].fillna(master_df.groupby(['object_id'])['mean_rain'].transform('mean'))
master_df['sum_rain'] = master_df['sum_rain'].fillna(master_df.groupby(['object_id'])['sum_rain'].transform('mean'))

#master_df['Sum_Runoff'] = master_df['Sum_Runoff'].fillna(master_df.groupby(['object_id'])['Sum_Runoff'].transform('mean'))
#master_df['Peak_Runoff'] = master_df['Peak_Runoff'].fillna(master_df.groupby(['object_id'])['Peak_Runoff'].transform('mean'))
#master_df['Mean_Daily_Runoff'] = master_df['Mean_Daily_Runoff'].fillna(master_df.groupby(['object_id'])['Mean_Daily_Runoff'].transform('mean'))


# Impute missing ANTYODAYA vars
master_df['sd_nosanitation_hhds_pct'] = master_df['sd_nosanitation_hhds_pct'].fillna(master_df.groupby(['district'])['sd_nosanitation_hhds_pct'].transform('mean'))
master_df['sd_piped_hhds_pct'] = master_df['sd_piped_hhds_pct'].fillna(master_df.groupby(['district'])['sd_piped_hhds_pct'].transform('mean'))
master_df['avg_tele'] = master_df['avg_tele'].fillna(master_df.groupby(['district'])['avg_tele'].transform('median')) #median
master_df['avg_electricity'] = master_df['avg_electricity'].fillna(master_df.groupby(['district'])['avg_electricity'].transform('mean'))
#master_df['net_sown_area_in_hac'] = master_df['net_sown_area_in_hac'].fillna(master_df.groupby(['district'])['net_sown_area_in_hac'].transform('mean'))
'''
# Impute missing NDVI and NDBI
master_df = master_df.sort_values(by=['object_id', 'timeperiod'])
master_df['mean_ndvi'] = master_df['mean_ndvi'].ffill()
master_df['mean_ndbi'] = master_df['mean_ndbi'].ffill()
'''

# Impute all other vars with 0
master_df = master_df.fillna(0)
# Drop columns with suffixes "_x" and "_y"
master_df = master_df.loc[:, ~master_df.columns.str.endswith('_x') & ~master_df.columns.str.endswith('_y')]

master_df.to_csv(os.getcwd() + '/MASTER_VARIABLES.csv', index=False)
#master_df[master_df.duplicated(subset= ['object_id', 'timeperiod'])].to_csv('MASTER_VARIABLES.csv', index=False)

print(master_df.shape)