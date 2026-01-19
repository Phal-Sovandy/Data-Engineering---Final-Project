import pandas as pd

EXCEL_PATH = 'online_retail_II.xlsx'
CSV_PATH_1 = 'online_retail_I.csv'
CSV_PATH_2 = 'online_retail_II.csv'

df_0910 = pd.read_excel(EXCEL_PATH, sheet_name=0)
df_1011 = pd.read_excel(EXCEL_PATH, sheet_name=1)

df_0910.to_csv(CSV_PATH_1, index=False)
df_1011.to_csv(CSV_PATH_2, index=False)

print('CSV file has been saved')
print(f'Sheet1: Saved to {CSV_PATH_1}')
print(f'Sheet2: Saved to {CSV_PATH_2}')