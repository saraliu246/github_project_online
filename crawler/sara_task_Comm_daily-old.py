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
    metadata = MetaData()
    stock_price_table = Table(
        "Comm_daily",  # 資料表名稱
        metadata,
        Column("公司代號", VARCHAR(10), primary_key=True),  # 主鍵1 
        Column("日期", Date, primary_key=True),            # 主鍵2
        Column("公司名稱", VARCHAR(255)),
        Column("收盤價",  Float),
        Column("最低價", Float),
    )
    # ✅ 自動建立資料表（如果不存在才建立）
    # 兩個任務可能同時執行：A 建表的瞬間 B 也在建，B 會撞 1050 Table already exists
    # 表已存在就是我們要的狀態，所以吞掉這個錯誤繼續往下寫入         
    try:
        metadata.create_all(engine)
    except Exception as e:
        print(f"建立 Comm_daily 失敗：{e}")
        raise
    
    #=====冪等SQL start: 逐列寫入：DataFrame 的每一列各做一次「插入或更新」（upsert）
    for _, row in df.iterrows():    #不想要index,所以用_
        # 準備插入這一列
        # dict: "2330", "date": "2024-01-02", "close": 593.0, ...}
        # 把這個 dict展開成 values，等同 values(stock_id="2330", date="2024-01-02", ...)
        insert_stmt = insert(stock_price_table).values(**row.to_dict())

        # on_duplicate_key_update是MySQL專屬語法 所有欄位都更新成新值,「主鍵撞到時不要報錯，別製造重複 改成更新 不存在則正常插入 這就是冪等
        # insert_stmt.inserted[欄位名]：代表「這次原本要插入的新值」（MySQL upsert 的固定寫法）
        # dict comprehension 對表的每一個欄位都寫一條「欄位 = 新值」
        update_stmt = insert_stmt.on_duplicate_key_update(  
            **{
                col.name: insert_stmt.inserted[col.name]
                for col in stock_price_table.columns
            }
        )

        # 執行 SQL 語句，寫入資料庫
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
    
    
    #===== 存檔
    file_path = sara_common.save_cleancsv(df2_common, index=0)
    
    if df2_common.empty:        #檢查 DataFrame 是不是空的(沒有任何一筆資料)
        raise ValueError("MySQL 寫入中止：清理後沒有資料")
    else:
        upload_data_to_mysql_duplicate(df2_common) 
        print('Comm_daily 寫入 SQL 成功')   
    
    
 