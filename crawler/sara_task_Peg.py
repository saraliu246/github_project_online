from sqlalchemy import create_engine  # 建立資料庫連線的工具（SQLAlchemy）
from sqlalchemy import MetaData, Table
from sqlalchemy.dialects.mysql import insert
from urllib.parse import quote_plus  # 密碼含 @ : % 等符號時要先做 URL 編碼才能進連線字串
from crawler.config import (
    GCP_PROJECT_ID,
    MYSQL_ACCOUNT,
    MYSQL_HOST,
    MYSQL_PASSWORD,
    MYSQL_PORT,
)
from crawler.sara_worker import app
#=== sara
import os, json, ssl, re, time, math, requests
import urllib.request as req
import pandas as pd
from pathlib import Path

#=== 預估盈餘成長率
from datetime import datetime
from zoneinfo import ZoneInfo
from bs4 import BeautifulSoup
#=== 讀取/創建資料夾
from pathlib import Path
#=== 自訂檔
from crawler import sara_common


def upload_data_to_mysql_duplicate(df: pd.DataFrame):
    # 建立 MySQL 連線池，供建表與後續資料寫入共用。
    address = f"mysql+pymysql://{MYSQL_ACCOUNT}:{quote_plus(MYSQL_PASSWORD)}@{MYSQL_HOST}:{MYSQL_PORT}/mydb"
    engine = create_engine(address)

    #這是透過 SQLAlchemy engine.raw_connection() 取得底層 DBAPI 連線，再用 cursor.execute() 執行原生 SQL CREATE TABLE 的建表方式
    # 若 Peg 表不存在則建立，並以公司代號與預估年分的唯一鍵防止重複資料。
    conn = engine.raw_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS `Peg` (
                    `公司名稱` VARCHAR(100), 
                    `公司代號` VARCHAR(10), 
                    `股價日期` DATE NULL,
                    `預估年分` CHAR(4) , 
                    `預估EPS` FLOAT NULL,
                    `股價` FLOAT NULL,
                    `預估本益比` FLOAT NULL,
                    `預估盈餘成長率(百分比)` FLOAT NULL,
                    `PEG` FLOAT NULL,
                    `PEG分級` VARCHAR(5) NULL,
                    `新聞發布時間` DATETIME NULL,
                    CONSTRAINT `pk_peg`
                        PRIMARY KEY (`公司代號`, `預估年分`)
                ) 
            """)
        conn.commit()
    except Exception as e:
        print(f"建立 Peg sql失敗：{e}")
        raise
    finally:
        conn.close()
    
    # 讀取資料庫現有的 Peg 表結構，讓 SQLAlchemy 依實際欄位組成寫入語句。
    metadata = MetaData()
    stock_price_table = Table("Peg", metadata, autoload_with=engine)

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

#====== 讀取資料與計算
def Get_Peg_Data(company="光寶科", stock_id="2301", target_year=2027):  #沒有另外指定公司，就使用光寶科

    # ===== 1. 【讀 CSV】股價與股價日期 =====
    df_daily = pd.read_csv(
        Path("data") / "clean" / f'clean_{sara_common.table_names[0]}.csv', #日股價 from CSV   
        dtype={"公司代號": str, "日期": str}  
    )
    # 篩選條件：clean_Comm_daily.csv_公司代號 == 傳入的 stock_id
    daily_rows = df_daily.loc[df_daily["公司代號"] == stock_id].copy()
    # 檢查是否有這支股票的資料
    if daily_rows.empty:                             
        raise ValueError(f"找不到股票代號 {stock_id} 的每日股價資料")

    daily_rows["_排序日期"] = pd.to_datetime(daily_rows["日期"], errors="coerce")      # 參考來源：clean_Comm_daily.csv_日期，轉成日期格式供排序
    daily_row = daily_rows.sort_values("_排序日期").iloc[-1]

    price_now = float(                               # 參考來源：clean_Comm_daily.csv_收盤價
        str(daily_row["收盤價"]).replace(",", "")     #先轉成文字，是為了使用 .replace()處理逗號；最後再轉成數字，才能做除法等計算。
    )
    price_date = daily_row["日期"]                   # 參考來源：clean_Comm_daily.csv_日期

    # ===== 2. 【讀 CSV】預估 EPS 與成長率 =====
    df_eps = pd.read_csv(
        Path("data") / "clean" / f'clean_{sara_common.table_names[3]}.csv', #Cnyes_eps from CSV 
        dtype={"公司代號": str}
    )
    
    # 四個條件同時符合，才保留整筆資料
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
    
    #### forecast_eps 參考來源：clean_Cnyes_eps.csv_預估EPS
    forecast_eps = pd.to_numeric(               
        result["預估EPS"], errors="coerce"      #遇到無法轉成數字的內容，改成NaN，不因轉換失敗而報錯
    )
    ### earnings_growth 參考來源：clean_Cnyes_eps.csv_預估盈餘成長率
    earnings_growth = pd.to_numeric(
        result["預估盈餘成長率"], errors="coerce"
    )

    # ===== clean_Cnyes_eps.csv 成長率缺值時，用前一年度 EPS 補算 =====
    #如果在這找不到盈餘成長率NaN: 就自己計算，使用兩年度預估 EPS
    if pd.isna(earnings_growth):                # 檢查成長率是否為 NaN
        df_annual = pd.read_csv(Path("data") / "clean" / f'clean_{sara_common.table_names[2]}.csv') #參考來源：年度 EPS CSV
        df_annual["年度"] = pd.to_numeric(
            df_annual["年度"], errors="coerce"    # 參考來源：clean_Annual_eps.csv_年度
        )
        df_annual["每股盈餘"] = pd.to_numeric(
            df_annual["每股盈餘"], errors="coerce"  # 參考來源：clean_Annual_eps.csv_每股盈餘
        )

        base_year = target_year - 1              # 自行計算：基準年 = 目標年 - 1，例如 2027 - 1 = 2026
        base_rows = df_annual.loc[
            df_annual["年度"] == base_year        # 篩選：clean_Annual_eps.csv_年度 == 基準年
        ]

        if not base_rows.empty:                  # 有找到前一年度的資料
            base_eps = base_rows.iloc[0]["每股盈餘"]  # 參考來源：clean_Annual_eps.csv_每股盈餘，取符合年度的第一筆
            if (
                pd.notna(forecast_eps)           
                and pd.notna(base_eps)          
                and base_eps > 0                
            ):
                # 自行計算：預估盈餘成長率(%) = (目標年預估 EPS ÷ 前一年每股盈餘 - 1) × 100
                earnings_growth = (forecast_eps / base_eps - 1) * 100
                
    # ===== 3. 【自己計算】未來預估本益比 =====
    pe_ratio = float("nan")  # 先設為缺失值，符合條件後再計算

    if pd.notna(forecast_eps) and forecast_eps > 0: 
        pe_ratio = price_now / forecast_eps      # 自行計算：預估本益比 = 收盤價 ÷ 目標年預估 EPS

    # 收盤價、預估本益比、成長率、股價日期、選中的 EPS 資料
    return price_now, pe_ratio, earnings_growth, price_date, result


#====== 計算 PEG 與分級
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

    # 參考來源：clean_Cnyes_eps.csv_預估年分，用來組成欄名
    # pe_column = f"{int(result['預估年分'])}年預估本益比"

    df = pd.DataFrame([{
        "公司名稱": result["公司名稱"],          # 參考來源：clean_Cnyes_eps.csv_公司名稱
        "公司代號": result["公司代號"],          # 參考來源：clean_Cnyes_eps.csv_公司代號
        "股價日期": price_date,                 # 參考來源：clean_Comm_daily.csv_日期
        "預估年分": int(result["預估年分"]),     # 來源：clean_Cnyes_eps.csv_預估年分
        "預估EPS": result["預估EPS"],           # 來源：clean_Cnyes_eps.csv_預估EPS
        "股價": price_now,                       # 參考來源：clean_Comm_daily.csv_收盤價
        "預估本益比": round(pe_ratio, 2),         # 自行計算：收盤價 ÷ 目標年預估 EPS
        # 參考來源：clean_Cnyes_eps.csv_預估盈餘成長率
        # 缺值時自行計算：(目標年預估 EPS ÷ 前一年每股盈餘 - 1) × 100
        "預估盈餘成長率(百分比)": earnings_growth,
        "PEG": round(peg, 2),                     # 自行計算：預估本益比 ÷ 成長率百分比數值
        "PEG分級": level,                         # 自行分級：依 Peg() 設定的 1 和 1.5 門檻
        "新聞發布時間": result["新聞發布時間"],    # 新增，來源：clean_Cnyes_eps.csv_新聞發布時間
    }])

    return df



@app.task()
def Peg_All():
    #===呼叫
    # 1. 指定股票代號
    price_now, pe_ratio, earnings_growth, price_date, result = Get_Peg_Data(
        company="光寶科",
        stock_id="2301",
        target_year=2027
    )

    # 2. 計算 PEG 與分級
    peg, level = Peg(pe_ratio, earnings_growth)  
    # 3. 儲存並顯示結果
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

    #===清理
    #轉成台灣時區, 在去掉utc字眼 
    df_date = df['新聞發布時間'].str.len()
    df_date.value_counts()

    df["新聞發布時間"] = (
        pd.to_datetime(df["新聞發布時間"], utc=True, errors="coerce")
        .dt.tz_convert("Asia/Taipei")
        .dt.tz_localize(None) 
    )
    print(df["新聞發布時間"])

    #轉成sql可接受的nan
    def clean_to_none(df: pd.DataFrame) -> pd.DataFrame:
        cleaned = df.replace(
            ["", "None", "none", "NULL", "null", "NaN", "nan", "N/A", "—"],
            pd.NA,
        )
        cleaned = cleaned.astype(object).where(pd.notna(cleaned), None)
        return cleaned

    #===== 存檔csv
    table_name = sara_common.table_names[4]
    file_path = Path("data") / "clean" / f"clean_{table_name}.csv"

    if file_path.exists():
        old_df = pd.read_csv(
            file_path,
            dtype={"公司代號": str, "預估年分": "Int64"},
        )
        
        df = pd.concat([old_df, df], ignore_index=True)  # 舊資料在前，本次結果加在最後
        
    # 移除舊 CSV 留下的重複欄位
    df = df.drop(
        columns=["預估盈餘成長率(百分比).1"],
        errors="ignore",
    )
    df = df.drop_duplicates(
        subset=["公司代號", "預估年分"],  # 兩個欄位都相同才算重複
        keep="last",                     # 重複時保留最後一筆，也就是本次結果
        ignore_index=True,
    )
    df[["預估本益比", "PEG"]] = df[["預估本益比", "PEG"]].round(2)
    # df.rename(columns={'預估盈餘成長率(%)': '預估盈餘成長率(百分比)'}, inplace=True)
    # 合併、去重及四捨五入後，統一將缺值轉成 Python 的 None
    df = clean_to_none(df)
    file_path = sara_common.save_cleancsv(df, index=4)  # 寫回同一份 clean_Peg.csv
    df
    
    #===== 存檔sql 
    upload_data_to_mysql_duplicate(df)
    print('完成peg sql', df)
