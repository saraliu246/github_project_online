#=== sara
import os
import json
import ssl
import urllib.request as req
import pandas as pd
import math

#=== 預估盈餘成長率
import json
import re
import time
from datetime import datetime
from zoneinfo import ZoneInfo
import requests
# from bs4 import BeautifulSoup
#=== 讀取/創建資料夾
from pathlib import Path
#=== 自訂檔
from crawler import sara_common


#=== 所有的表單名稱 共用
table_names = ["Comm_daily",
        "Actual_eps", 
        "Annual_eps", 
        "Cnyes_eps", 
        "Peg",
        "Pe_ratio"]


#=== 存進 raw: 檔名依照抓取日期(today)
def save_rowcsv(df, index):
    table_name = table_names[index]
    today = datetime.now(ZoneInfo("Asia/Taipei")).strftime("%Y-%m-%d")  # 取得台灣今天的日期，例如：2026-11-17

    #創建 資料夾
    folder = Path("data") / "raw" / table_name
    if not os.path.exists(folder):
        os.makedirs(folder)
    
    df = df.copy()
    if table_name != table_names[3] or "fetched_at" not in df.columns: # 盈餘成長率使用
        df["fetched_at"] = today

    # 決定檔名
    if table_name == table_names[3]:
        file_path = folder / f"{table_name}.csv"
    elif table_name == table_names[2]:
        df['擷取日期'] =  today
        file_path = folder / f"{table_name}.csv"
    else:
        file_path = folder / f"{today}_{table_name}.csv"

    df.to_csv(file_path, encoding="utf-8", index=False)
    print(f"已儲存raw：{file_path}")
    return file_path



#=== 讀取 raw 
def read_rawcsv(index):
    table_name = table_names[index]
    folder = Path("data/raw") / table_name  # 指定資料夾 
    if table_name == table_names[3]:
        files = sorted(folder.glob(f"{table_name}.csv"))
    elif table_name == table_names[2]:
        files = sorted(folder.glob(f"{table_name}.csv"))    
    else:
        files = sorted(folder.glob(f"*_{table_name}.csv"))  # 找出所有日期的 CSV

    # 檢查是否有檔案
    if not files:
        raise FileNotFoundError(f"找不到 CSV：{folder}")

    data_list = []
    for file in files:
        df = pd.read_csv(file, dtype=str, encoding="utf-8-sig")
        data_list.append(df)

    df = pd.concat(data_list, ignore_index=True)  # 合併所有日期
    print(f"已讀取 {len(files)} 個檔案，合併後共 {len(df)} 筆")
    
    return df



#=== 存進 stage
def save_cleancsv(df, index):
    table_name = table_names[index]

    # 建立 data/clean 資料夾
    folder = Path("data") / "clean"
    if not os.path.exists(folder):
        os.makedirs(folder)

    # 把清洗後的資料存檔
    file_csv  = folder / f"clean_{table_name}.csv"
    df.to_csv(file_csv, encoding="utf-8", index=False)

    print(f"已儲存stage：{file_csv}")
    return file_csv



#=== 讀取 stage 
def read_cleancsv(index):
    table_name = table_names[index]
    file_path = Path("data/clean") / f"clean_{table_name}.csv"

    if not file_path.is_file():
        raise FileNotFoundError(f"找不到 CSV：{file_path}")

    df = pd.read_csv(file_path)
    print(f"已讀取 {file_path.name}，共 {len(df)} 筆")
    return df



#=== 呼叫request
def com_request(url):
    h = {
        "User-Agent": "Mozilla/5.0"
    }
    r = req.Request(url, headers=h)
    # HTTPS 相容性設定：暫時放寬嚴格的憑證格式檢查
    context = ssl.create_default_context()
    context.verify_flags &= ~ssl.VERIFY_X509_STRICT

    try:
        with req.urlopen(r, context=context, timeout=30) as f: #30秒連線時逾時發出錯誤 如果沒有處理錯誤，這次程式執行就會中斷，不會自動重試。
            content = f.read()
            print(f"請求成功（HTTP {f.status}）")
    except HTTPError as e:
        print(f"請求失敗（HTTP {e.code}）：{e.reason}")
        raise

    print(type(content))  # b' 開頭代表是 bytes型態: 0101...一長串壓縮過的純文字
    content = json.loads(content) 
    print(type(content))  
    return content



# === 去重複，新資料在前，舊資料在後 
def merge_csv(df, old_df, table_name, is_clean=False, ):
    if is_clean and table_name == table_names[4]:   #Peg
        key_types = {
            "公司名稱": "string",
            "公司代號": "string",
            "預估年分": "Int32",
        }
    elif is_clean and table_name == table_names[3]:   #"Cnyes_eps"
        key_types = {
            "公司代號": "string",
            "預估年分": "Int32",
        }
    elif table_name == table_names[2]:  #"Annual_eps"
        key_types = {
            "symbol": "string",
            "date": "string",
        }
    else:
        key_types = {
            "stock_id": "string",
            "target_year": "Int32",
        }

    key_columns = list(key_types)

    # 1. 統一本批資料的欄位型別，同鍵只留第一筆
    df = df.astype(key_types)
    df = df.drop_duplicates(subset=key_columns, keep="first")

    # 2. 用這張表的去重欄位比對舊 CSV
    old_keys = old_df.reindex(columns=key_columns).astype(key_types)
    old_index = pd.MultiIndex.from_frame(old_keys)
    new_index = pd.MultiIndex.from_frame(df[key_columns])
    df = df.loc[~new_index.isin(old_index)]

    # 3. 整批都重複時，回傳空的 DataFrame
    if df.empty:
        return df

    # 4. 新資料排在前面，舊資料排在後面
    df = pd.concat([df, old_df], ignore_index=True)
    return df


def save_toclean_nouplicates(index, new_df=None):
    #當上游爬蟲或資料處理沒有抓到新資料時(df整個就是none時)，避免後續執行不必要的讀檔或合併操作，也能防止 None 傳入 merge_csv 導致屬性或型別錯誤。
    if new_df is None:  
        return None

    table_name = table_names[index]
    allowed_tables = (table_names[3], table_names[4], table_names[2])  # ("Cnyes_eps", "Peg", "Annual_eps")
    if table_name not in allowed_tables:  #如果不是..停止執行這支函式
        raise ValueError(f"表名必須是{table_names[3]} 或 {table_names[4]} 或 {table_names[2]}")

    try:
        old_df = read_cleancsv(index)  #讀取現有的 clean CSV
    except FileNotFoundError:          #如果檔案尚不存在
        old_df = pd.DataFrame()        #則建立一個空的 pd.DataFrame() 作為 old_df

    confirm_before_saving = merge_csv(
        new_df, old_df, table_name=table_name, is_clean=True
    )
    return confirm_before_saving

