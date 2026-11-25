from urllib.parse import quote_plus  # 密碼含 @ : % 等符號時要先做 URL 編碼才能進連線字串
import pandas as pd
import requests
from sqlalchemy import create_engine  # 建立資料庫連線的工具（SQLAlchemy）
from crawler.config import (
    GCP_PROJECT_ID,
    MYSQL_ACCOUNT,
    MYSQL_HOST,
    MYSQL_PASSWORD,
    MYSQL_PORT,
    SPANNER_INSTANCE,
)
from crawler.sara_worker import app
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

@app.task()

def upload_data_to_mysql(df: pd.DataFrame):
    # 定義資料庫連線字串（MySQL 資料庫）
    # mysql+pymysql 是「用 pymysql 這個驅動連 MySQL」
    # 格式：mysql+pymysql://使用者:密碼@主機:port/資料庫名稱
    # 上傳到 mydb, 同學可切換成自己的 database
    # 密碼要先 quote_plus 做 URL 編碼：連線字串裡 @ 分隔「帳密」與「主機」、: 分隔「主機」與「port」,
    # 密碼本身含這些符號時（強密碼常見）會把字串切歪, 出現 invalid literal for int() 之類的解析錯誤
    address = f"mysql+pymysql://{MYSQL_ACCOUNT}:{quote_plus(MYSQL_PASSWORD)}@{MYSQL_HOST}:{MYSQL_PORT}/mydb"

    # engine 不是「一條連線」，是「連線池」的管理者 — 建好放著重用，不用每寫一筆就開關一次
    engine = create_engine(address)
    #engine = create_engine(address, echo=True)  # 除錯時：在終端機顯示 SQL 和交易紀錄
    #to_sql背後 = 開交易 → 檢查表 →（必要時）建表 → 參數化 INSERT → COMMIT。
    # 看過一次這個 log，「to_sql 是魔法」。確認完記得把echo關回去——正式跑爬蟲時它會把 log 洗到看不見重點。
          

    # 多個 worker 同時首次寫入時，可能同時嘗試建表導致衝突
    # 第一次失敗後重試一次即可（表已被另一個 worker 建好）
    # 把整個 DataFrame 附加到 TaiwanStockPrice 表；表不存在會自動建立
    try:   # 第一次寫入執行這段 如果失敗 執行except Exception:
        df.to_sql(
            "TaiwanStockPrice",  #表名
            con=engine,          #會一直開著 不用每寫一筆就開關一次連線            
            if_exists="append",  #如果表已存在，就把資料附加上去（表不存在會自動建立）
                                 #append 是「一直往後加」會產生重複資料
                                 #replace" 整個取代清掉舊資料
            index=False,         #不要把DataFrame的列索引也寫進去, 建表時index/primary通常就建好了
            #chunksize=          #每批寫幾筆（預設一次全寫）大 DataFrame（十萬筆以上）建議設 1000~5000，避免單一巨大 INSERT 撐爆記憶體
            #method=        #None(逐筆INSERT) / multi(多筆合併成一句),資料量大時 "multi" + chunksize 通常快很多
        )
    except Exception:
        df.to_sql(
            "TaiwanStockPrice",
            con=engine,
            if_exists="append",
            index=False,
            # chunksize:3000    #每批寫幾筆（預設一次全寫）避免單一巨大 INSERT 撐爆記憶體
        )


def upload_data_to_bigquery_raw(df: pd.DataFrame):
    # 雙寫的 BigQuery 半邊: 抓完的資料直接 append 進 raw 層（手冊15 詳細介紹）
    # 沒設 GCP_PROJECT_ID（本機環境）就明確略過, MySQL 那份不受影響
    if not GCP_PROJECT_ID:
        print("BQ 未設定，略過雲端寫入")
        return
    try:
        from crawler.bigquery import (
            create_dataset_if_not_exists,
            create_table_if_not_exists,
            taiwan_stock_price_bq_schema,
            upload_data_to_bigquery,
        )

        bq_df = df.copy()
        # to_sql 可以吃字串日期, BigQuery 的 DATE 欄位要先轉成 date 型別
        bq_df["date"] = pd.to_datetime(bq_df["date"]).dt.date
        # 第一次寫入前把 dataset 與帶日期分區的表準備好, 之後每次都只是 append
        create_dataset_if_not_exists("raw")
        create_table_if_not_exists(
            "TaiwanStockPrice", taiwan_stock_price_bq_schema(),
            dataset_id="raw", partition_key="date",
        )
        upload_data_to_bigquery("TaiwanStockPrice", bq_df, dataset_id="raw", mode="append")
    except Exception as e:
        # 分析副本寫入失敗不能擋住爬蟲主職（MySQL 已寫完）, 印明確錯誤方便排查
        print(f"BigQuery 寫入失敗（MySQL 不受影響）: {e}")


def start_clean(df2_common):
    #==== 去前後空白
    def strip_remove(df2_common):
        obj = df2_common.select_dtypes(include='string').columns
        
        for x in obj:
            df2_common[x] = df2_common[x].str.strip()
        return df2_common
    
    df2_common = strip_remove(df2_common)       


    #==== 去重複
    # 同一家公司、同一日期重複時，保留最後一筆
    def duplicate_remove(df2_common):
        df2_common = df2_common.drop_duplicates(
            subset=["公司代號", "日期"],
            keep="last"
        ).reset_index(drop=True)     #重新排列列編號：0、1、2
        return df2_common  

    df2_common = duplicate_remove(df2_common)


    #==== 去空值 
    # 找出「收盤價有缺失值」且「公司名稱不是光寶科」的列，並將其刪除
    total_miss = df2_common.isnull().sum()
    print(total_miss)
    print(df2_common[df2_common['收盤價'].isnull()])
    print(df2_common[df2_common['最低價'].isnull()])

    def isnull_remove(df2_common):
        condition = df2_common['收盤價'].isna() & (df2_common['公司名稱'] != '光寶科')

        # 用 ~ 反向選取
        # df2_common = df2_common[condition]   #富邦上証> true> 富邦上証 被留下了
        df2_common = df2_common[~condition]   #false
        return df2_common

    df2_common = isnull_remove(df2_common)


    #==== 日期檢查
    def date_check(df2_common):
        df_date = df2_common['日期'].str.len()
        df_date.value_counts()
        
    date_check(df2_common)

    # 先將民國 轉成西元
    year = df2_common['日期'].str[:3].astype(int) + 1911
    month = df2_common['日期'].str[3:5]
    day = df2_common['日期'].str[5:8]
    df2_common['日期'] = pd.to_datetime(
        year.astype(str) + month + day, format='%Y%m%d'
    )
    return df2_common

def verify(df2_common):
        #==== 是否有重複
        is_repeat = df2_common.loc[ (df2_common['公司名稱']=='主動國泰動能高息') &
                (df2_common['日期']=='2026-11-16')
                ]
        print(f'找到{len(is_repeat )}筆')
        
        #==== 是否有空值
        is_null = df2_common.isnull().sum()
        print(f'是否有空值{is_null}')

        #==== 檢查日期格式
        is_date = df2_common['日期'].dtype
        print(f'檢查日期格式{is_date}')

        #====檢查空白
        has_leading_space = df2_common['公司名稱'].str.contains(r'^\s', na=False) #開頭是否有空白
        has_trailing_space = df2_common['公司名稱'].str.contains(r'\s$', na=False) #結尾是否有空白
        print('前空{}, 筆數{}' .format(has_leading_space, has_leading_space.sum()))
        print('後空{}, 筆數{}' .format(has_trailing_space, has_trailing_space.sum()))
        
        return is_repeat, is_null, is_date, has_leading_space, has_trailing_space




# 註冊 task, 有註冊的 task 才可以變成任務發送給 rabbitmq
@app.task()
# def crawler_finmind(stock_id):
def Comm_Daily_All():
    #===== 爬蟲
    def Comm_Daily ():
        url = f"https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL"
        content = sara_common.com_request(url) 
        df = pd.DataFrame(content)
        #存進 raw > Cnyes_eps
        file_path = sara_common.save_rowcsv(df, index=0)
            
        return df
    Comm_Daily()
    
    
    #===== 清理
    #讀取 raw > Comm_daily
    df2_common = sara_common.read_rawcsv(index=0)
    df2_common.tail(15)
    
    #統一欄位名稱
    df2_common = df2_common[["Date", "Code", "Name", "ClosingPrice", "LowestPrice"]]
    df2_common = df2_common.rename(columns={
        "Date":"日期", 
        "Code":"公司代號", 
        "Name":"公司名稱", 
        "ClosingPrice":"收盤價",
        "LowestPrice":"最低價"
    })       
    df2_common.info()
    
    #開始清理
    df2_common = start_clean(df2_common)
    #驗證清理
    is_repeat, is_null, is_date, has_leading_space, has_trailing_space =  verify(df2_common) 
    #存檔
    file_path = sara_common.save_cleancsv(df2_common, index=0)
    
    
    # # 雙寫: 同一份資料寫 MySQL（營運用）＋ BigQuery raw 層（分析用）
    # upload_data_to_mysql(df)
    # upload_data_to_bigquery_raw(df)
    # # 手冊16 Spanner 體驗: 有設 SPANNER_INSTANCE 才會多寫一份
    # upload_data_to_spanner_if_configured(df) 
    
 