import requests
import pandas as pd

url = 'https://api.finmindtrade.com/api/v4/data'
parameter = {
    'dataset': 'TaiwanStockPrice',
    'data_id': '2330',
    'start_date': '2025-01-01',
    'end_date': '2025-06-17',
}
resp = requests.get(url, params=parameter)
data = resp.json()
if resp.status_code == 200:
    df = pd.DataFrame(data['data'])
    print(f'抓到 {len(df)} 筆資料')
    print(df.head())
else:
    print(data['msg'])