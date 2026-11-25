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

    # 建立 SQLAlchemy 引擎物件
    engine = create_engine(address)

    # 多個 worker 同時首次寫入時，可能同時嘗試建表導致衝突
    # 第一次失敗後重試一次即可（表已被另一個 worker 建好）
    try:   # 第一次寫入執行這段 如果失敗 執行except Exception:
        df.to_sql(
            "TaiwanStockPrice",  #表名
            con=engine,    #會一直開著 不用每寫一筆就開關一次連線            
            if_exists="append",  #如果表已存在，就把資料附加上去（表不存在會自動建立）append 是「一直往後加」會產生重複資料
            index=False,        #不要把DataFrame的列索引也寫進去, 建表時index/primary通常就建好了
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


def Annual_EPS():
    url = "https://tw.stock.yahoo.com/_td-stock/api/resource/StockServices.revenues;period=year;symbol=2301.TW?bkt=%5B%22tw-stock-pc-markets-rampup%22%2C%22tw-finance-ga-control%22%5D&device=desktop&ecma=modern&feature=enableGAMAds%2CenableGAMEdgeToEdge%2CenableEvPlayer%2CenableTxnToken%2CuseCG%2CuseCGV2&intl=tw&lang=zh-Hant-TW&partner=none&prid=1qs0gj1lf7sqr&region=TW&site=finance&tz=Asia%2FTaipei&ver=1.4.941&returnMeta=true"
    content = sara_common.com_request(url)
    data = content["data"]["data"]["result"]["revenues"]
    # for i in data:
    #     year = i["date"][:4]
    #     eps = i["eps"]
    #     epsYoY = i["epsYoY"]
    #     print(year, eps, epsYoY)

    df = pd.DataFrame(data)
    print(df.head(5))
    
    #=== 存進 raw > Annual_eps
    file_path = sara_common.save_rowcsv(df, index=2)  
    return df

def start_clean(df2_eps):
    #==== 去前後空白
    def strip_remove(df2_eps):
        obj = df2_eps.select_dtypes(include='string').columns
        for x in obj:
            df2_eps[x] = df2_eps[x].str.strip()
        return df2_eps
    df2_eps= strip_remove(df2_eps)

    #==== 去重複
    # 同一家公司、同一日期重複時，保留最後一筆
    def duplicate_remove(df2_eps): 
        df2_eps = df2_eps.drop_duplicates(
            subset=["股票代號", "抓取日期"],
            keep="last"
        ).reset_index(drop=True)     #重新排列列編號：0、1、2
        return df2_eps

    df2_eps= duplicate_remove(df2_eps)


    #==== 去空值 
    # 找出「收盤價有缺失值」且「公司名稱不是光寶科」的列，並將其刪除
    print(df2_eps.isnull().sum())   # 0筆


    #==== 轉日期格式
    df2_eps["抓取日期"] = pd.to_datetime(
        df2_eps["抓取日期"].astype(str),
        format='mixed'
    )
    print(df2_eps['抓取日期'].dtype)
    
    return df2_eps
    
         

def verify(df2_eps):
    #==== 是否有重複
    is_repeat = df2_eps.loc[ (df2_eps['抓取日期']=='2026-11-17') &
                (df2_eps['年度']=='2025')
                ]

    #==== 是否有空值
    print(df2_eps.isnull().sum())

    #==== 檢查日期格式
    print(df2_eps.dtypes)

    #====檢查空白
    has_leading_space = df2_eps['股票代號'].str.contains(r'^\s', na=False) #開頭是否有空白
    has_trailing_space = df2_eps['股票代號'].str.contains(r'\s$', na=False) #結尾是否有空白
    print('前空{}, 筆數{}' .format(has_leading_space, has_leading_space.sum()))
    print('後空{}, 筆數{}' .format(has_trailing_space, has_trailing_space.sum()))

    return is_repeat, has_leading_space, has_trailing_space


@app.task()
def Annual_eps_All():
    #===== 爬蟲
    Annual_EPS()
    
    #===== 清理
    #讀取 raw > Annual_eps
    df2_eps = sara_common.read_rawcsv(index=2)
    #統一欄位名稱
    df2_eps = df2_eps[["symbol","date", "eps", "epsYoY","fetched_at"]]
    df2_eps["date"] = df2_eps["date"].str[:4]
    df2_eps.rename(columns={"symbol":"股票代號", 
                        "date":"年度", 
                        "eps":"每股盈餘", 
                        "epsYoY":"年增率%", 
                        "fetched_at":"抓取日期"}, inplace = True)
    print(df2_eps)
    
    #開始清理
    df2_eps = start_clean(df2_eps)
    #驗證清理
    is_repeat, has_leading_space, has_trailing_space = verify(df2_eps)
    #存檔
    file_csv  = sara_common.save_cleancsv(df2_eps, index=2)
    
    
 