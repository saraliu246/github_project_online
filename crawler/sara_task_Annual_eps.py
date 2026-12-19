from sqlalchemy import create_engine  # 建立資料庫連線的工具（SQLAlchemy）
from sqlalchemy import BigInteger, Column, Date, DateTime, Float, MetaData, String, Table, VARCHAR, CHAR
# from sqlalchemy.dialects.mysql import (
#     insert,
# )  # 專用於 MySQL 的 insert 語法，可支援 on_duplicate_key_update
from sqlalchemy.dialects.mysql import insert
from urllib.parse import quote_plus  # 密碼含 @ : % 等符號時要先做 URL 編碼才能進連線字串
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
import os, json, ssl, re, time, math, requests
import urllib.request as req
import pandas as pd

#=== 預估盈餘成長率
from datetime import datetime
from zoneinfo import ZoneInfo
from bs4 import BeautifulSoup
#=== 讀取/創建資料夾
from pathlib import Path
#=== 自訂檔
from crawler import sara_common


def upload_data_to_mysql_duplicate(df: pd.DataFrame):
    address = f"mysql+pymysql://{MYSQL_ACCOUNT}:{quote_plus(MYSQL_PASSWORD)}@{MYSQL_HOST}:{MYSQL_PORT}/mydb"
    engine = create_engine(address)
    #engine = create_engine(address, echo=True)  # 除錯時：在終端機顯示 SQL 和交易紀錄
    conn = engine.raw_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS `Annual_eps` ( 
                    `公司代號` VARCHAR(10), 
                    `年度` CHAR(4) , 
                    `每股盈餘` FLOAT ,
                    `年增率(百分比)` FLOAT ,
                    `抓取日期` DATE ,
                    
                    CONSTRAINT `pk_annual_eps`
                        PRIMARY KEY (`公司代號`, `年度`)
                ) 
            """)
        conn.commit()
    except Exception as e:
        print(f"建立 Annual_eps sql失敗：{e}")
        raise
    finally:
        conn.close()
    
    # 讀取資料庫現有的 Peg 表結構，讓 SQLAlchemy 依實際欄位組成寫入語句。
    metadata = MetaData()
    stock_price_table = Table("Annual_eps", metadata, autoload_with=engine)

    #=====冪等SQL start: 逐列寫入：DataFrame 的每一列各做一次「插入或更新」（upsert）
    # 逐列新增資料；若複合鍵已存在，更新既有列,不存在則新增一列
    for _, row in df.iterrows():
        insert_stmt = insert(stock_price_table).values(**row.to_dict())
        update_stmt = insert_stmt.on_duplicate_key_update(
            **{
                column.name: insert_stmt.inserted[column.name]
                for column in stock_price_table.columns
            }
        )

        # 每列使用獨立交易，確保該列寫入成功或回滾。
        with engine.begin() as conn:  #在一個交易（transaction）裡執行，確保寫入的完整性。
            conn.execute(update_stmt)
    #=====冪等 SQL end 
    


 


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


# 抓yahoo 光寶科 全年eps
import json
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
    print(df.info())
    
    index = sara_common.table_names[2]
    try:
        old_df = sara_common.read_rawcsv(index=2)
    except FileNotFoundError:
        old_df = pd.DataFrame()

    confirm_before_saving = sara_common.merge_csv(df, old_df, table_name=index)
    if not confirm_before_saving.empty:
        file_path = sara_common.save_rowcsv(confirm_before_saving, index=2)
    return df
    


def start_clean(df2_eps):
    #==== 去前後空白
    def strip_remove(df2_eps):
        obj = df2_eps.select_dtypes(include='string').columns
        for x in obj:
            df2_eps[x] = df2_eps[x].str.strip()
        return df2_eps
    df2_eps= strip_remove(df2_eps)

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
    #==== 是否有空值
    print(df2_eps.isnull().sum())

    #==== 檢查日期格式
    print(df2_eps.dtypes)


    #====檢查空白
    has_leading_space = df2_eps['公司代號'].str.contains(r'^\s', na=False) #開頭是否有空白
    has_trailing_space = df2_eps['公司代號'].str.contains(r'\s$', na=False) #結尾是否有空白
    print('前空{}, 筆數{}' .format(has_leading_space, has_leading_space.sum()))
    print('後空{}, 筆數{}' .format(has_trailing_space, has_trailing_space.sum()))
    
    return has_leading_space, has_trailing_space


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
    df2_eps.rename(columns={"symbol":"公司代號", 
                        "date":"年度", 
                        "eps":"每股盈餘", 
                        "epsYoY":"年增率(百分比)", 
                        "fetched_at":"抓取日期"}, inplace = True)
    print(df2_eps)
    
    #開始清理
    df2_eps = start_clean(df2_eps)
    #驗證清理
    has_leading_space, has_trailing_space = verify(df2_eps)
    
    #===== 存檔
    file_csv = sara_common.save_cleancsv(df2_eps, index=2)
    if df2_eps.empty:       
        raise ValueError("MySQL 寫入中止：清理後沒有資料")
    else:
        upload_data_to_mysql_duplicate(df2_eps) 
        print('Annual_eps 寫入 SQL 成功') 
 