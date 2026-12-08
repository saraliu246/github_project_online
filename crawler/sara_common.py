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

    if table_name == table_names[3]:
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
    if table_name == "Cnyes_eps":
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
def merge_cnyes_csv(df, old_df, is_clean=False):
    if is_clean:
        key_columns = ["公司代號", "預估年分"]
        key_types = {"公司代號": "string", "預估年分": "Int32"}
    else:
        key_columns = ["stock_id", "target_year"]
        key_types = {"stock_id": "string", "target_year": "Int32"}
    

    # 1. 統一本批資料的欄位型別，同股票、同年份只留第一筆
    df = df.astype(key_types)
    df = df.drop_duplicates(subset=key_columns, keep="first")

    # 2. 用股票代號和預估年份比對舊 CSV
    old_keys = old_df.reindex(columns=key_columns).astype(key_types)
    old_index = pd.MultiIndex.from_frame(old_keys)
    new_index = pd.MultiIndex.from_frame(df[key_columns])
    df = df.loc[~new_index.isin(old_index)]

    if df.empty:
        return df

    # 4. 新資料排在前面，舊資料排在後面
    df = pd.concat([df, old_df], ignore_index=True)
    return df

   
    
    if is_clean:
        key_columns = ["公司代號", "預估年分"]
        key_types = {"公司代號": "string", "預估年分": "Int32"}
    else:
        key_columns = ["stock_id", "target_year"]
        key_types = {"stock_id": "string", "target_year": "Int32"}
    

    # 1. 統一本批資料的欄位型別，同股票、同年份只留第一筆
    df = df.astype(key_types)
    df = df.drop_duplicates(subset=key_columns, keep="first")

    # 2. 用股票代號和預估年份比對舊 CSV
    old_keys = old_df.reindex(columns=key_columns).astype(key_types)
    old_index = pd.MultiIndex.from_frame(old_keys)
    new_index = pd.MultiIndex.from_frame(df[key_columns])
    df = df.loc[~new_index.isin(old_index)]

    if df.empty:
        return df

    # 4. 新資料排在前面，舊資料排在後面
    df = pd.concat([df, old_df], ignore_index=True)
    return df