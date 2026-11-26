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

    metadata = MetaData()
    stock_price_table = Table(
        "Peg",  # 資料表名稱
        metadata,
        Column("公司名稱", VARCHAR(255), primary_key=True),  # 主鍵1 
        Column("公司代號",  VARCHAR(10)),       
        Column("股價日期",  Date, primary_key=True),    # 主鍵2
        Column("股價",  Float),
        Column("2027年預估本益比", Float),
        Column("預估盈餘成長率(百分比)", Float),
        Column("PEG", Float),
        Column("PEG分級", VARCHAR(5)),
        
    )        
    try:
        metadata.create_all(engine)
    except Exception as e:
        print(f"建立 Peg 失敗：{e}")
        raise
    
    #=====冪等SQL start: 逐列寫入：DataFrame 的每一列各做一次「插入或更新」（upsert）
    for _, row in df.iterrows():   
        insert_stmt = insert(stock_price_table).values(**row.to_dict())

        update_stmt = insert_stmt.on_duplicate_key_update(  
            **{
                col.name: insert_stmt.inserted[col.name]
                for col in stock_price_table.columns
            }
        )
        # 執行 SQL 語句，寫入資料庫
        with engine.begin() as conn: 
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


#=== 讀取資料與計算未來預估本益比
def Get_Peg_Data(company="光寶科", stock_id="2301", target_year=2027):  #沒有另外指定公司，就使用光寶科

    # ===== 1. 【讀 CSV】股價與股價日期 =====
    df_daily = pd.read_csv(
        'data/clean/clean_Comm_daily.csv',
        dtype={"公司代號": str, "日期": str}  #dtype=指定欄位要用什麼資料型態讀取
    )

    daily_rows = df_daily.loc[df_daily["公司代號"] == stock_id].copy()
    if daily_rows.empty:
        raise ValueError(f"找不到股票代號 {stock_id} 的每日股價資料")

    daily_rows["_排序日期"] = pd.to_datetime(daily_rows["日期"], errors="coerce")
    daily_row = daily_rows.sort_values("_排序日期").iloc[-1]
    price_now = float(
        str(daily_row["收盤價"]).replace(",", "")     #先轉成文字，是為了使用 .replace()處理逗號；最後再轉成數字，才能做除法等計算。
    )
    price_date = daily_row["日期"]

    # ===== 2. 【讀 CSV】預估 EPS 與成長率 =====
    df_eps = pd.read_csv(
        "data/clean/clean_Cnyes_eps.csv",
        dtype={"公司代號": str}
    )

    eps_rows = df_eps.loc[
        (df_eps["公司名稱"] == company)
        & (df_eps["公司代號"] == stock_id)
        & (df_eps["預估年分"] == target_year)
        & (df_eps["區間"] == "中位數")
    ]
    if eps_rows.empty:
        available = sorted(df_eps["預估年分"].dropna().unique().tolist())
        raise ValueError(
            f"找不到 {company}（{stock_id}）在 {target_year} 年、中位數的預估 EPS；"
            f"目前可用年份：{available}"
        )
    result = eps_rows.iloc[0].to_dict()
    
    ###forecast_eps預估每股盈餘EPS,from csv
    forecast_eps = pd.to_numeric(               #轉成數字
        result["預估EPS"], errors="coerce"      #遇到無法轉成數字的內容，改成NaN，不因轉換失敗而報錯
    )
    ###earnings_growth預估盈餘成長率,from csv
    earnings_growth = pd.to_numeric(
        result.get("forecast_growth_pct"), errors="coerce"
    )

    #如果在這找不到盈餘成長率NaN:clean_Cnyes_eps.csv 就自己計算，使用兩年度預估 EPS
    if pd.isna(earnings_growth):
        df_annual = pd.read_csv("data/clean/clean_Annual_eps.csv") #讀取年度 EPS 資料
        df_annual["年度"] = pd.to_numeric(                  
            df_annual["年度"], errors="coerce"
        )
        df_annual["每股盈餘"] = pd.to_numeric(
            df_annual["每股盈餘"], errors="coerce"
        )
        
        base_year = target_year - 1         #目標年度為 2026，前一年就是 2025 
        base_rows = df_annual.loc[          #篩選前一年的 EPS 資料
            df_annual["年度"] == base_year
        ]

        if not base_rows.empty:             #有找到資料，才取出 EPS
            base_eps = base_rows.iloc[0]["每股盈餘"]
            if (                             #資料有效且前一年EPS大於零，才計算成長率
                pd.notna(forecast_eps)
                and pd.notna(base_eps)
                and base_eps > 0
            ):
                earnings_growth = (
                    forecast_eps / base_eps - 1
                ) * 100
                
    # ===== 3. 【自己計算】未來預估本益比 =====
    pe_ratio = float("nan")  # 先設為缺失值，符合條件後再計算

    if pd.notna(forecast_eps) and forecast_eps > 0:
        pe_ratio = price_now / forecast_eps

    return price_now, pe_ratio, earnings_growth, price_date, result


#===計算 PEG 與分級
def Peg(pe_ratio, earnings_growth):
    if (                                    # 無效數值、零或負數不進行分級
        not math.isfinite(pe_ratio)
        or not math.isfinite(earnings_growth)
        or pe_ratio <= 0
        or earnings_growth <= 0
    ):
        return float("nan"), "不適用"

    peg = pe_ratio / earnings_growth     #自己計算PEG = 12/20 = 0.6  (本益比/成長率)

    if peg < 1.0:
        level = "便宜"
    elif peg < 1.5:
        level = "中等"
    else:
        level = "危險溢價"

    return peg, level


#=== 整理、儲存與顯示結果
def Peg_Result(price_now, pe_ratio, earnings_growth,
               price_date, result, peg, level):

    pe_column = f"{int(result['預估年分'])}年預估本益比"

    df = pd.DataFrame([{
        "公司名稱": result["公司名稱"],
        "公司代號": result["公司代號"],
        "股價日期": price_date,
        "股價": price_now,
        pe_column: pe_ratio,
        "預估盈餘成長率(%)": earnings_growth,
        "PEG": peg,
        "PEG分級": level
    }])

    # 【寫 CSV】儲存結果
    # df.to_csv(f"data/clean/clean_Peg.csv", encoding="utf-8", index=False)
    file_path = sara_common.save_cleancsv(df, index=4)
    
    return df



@app.task()
# def crawler_finmind(stock_id):
def Peg_All():
    #===呼叫
    # 1. 指定股票代號
    price_now, pe_ratio, earnings_growth, price_date, result = Get_Peg_Data(
        company="光寶科",
        stock_id="2301",
        target_year=2027
    )

    # 2. 計算 PEG 與分級
    peg, level = Peg(pe_ratio, earnings_growth)  #會抓Get_Peg_Data的pe_ratio..和earnin....

    #===== 存檔
        df = Peg_Result(
        price_now=price_now,
        pe_ratio=pe_ratio,
        earnings_growth=earnings_growth,
        price_date=price_date,
        result=result,
        peg=peg,
        level=level
    )
    df
    
    
    # if df:       
    #     raise ValueError("MySQL 寫入中止：清理後沒有資料")
    # else:
    #     upload_data_to_mysql_duplicate(df) 
    #     print('Peg 寫入 SQL 成功') 
        

    
 