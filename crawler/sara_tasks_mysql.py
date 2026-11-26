from urllib.parse import quote_plus

import pandas as pd
import requests
from sqlalchemy import create_engine  # 建立資料庫連線的工具（SQLAlchemy）
from sqlalchemy import BigInteger, Column, Date, Float, MetaData, String, Table
# from sqlalchemy.dialects.mysql import (
#     insert,
# )  # 專用於 MySQL 的 insert 語法，可支援 on_duplicate_key_update
from sqlalchemy.dialects.mysql import insert
from crawler.config import MYSQL_ACCOUNT, MYSQL_HOST, MYSQL_PASSWORD, MYSQL_PORT
from crawler.worker import app


def upload_data_to_mysql_duplicate(df: pd.DataFrame):
    # 定義資料庫連線字串（MySQL 資料庫）
    # 格式：mysql+pymysql://使用者:密碼@主機:port/資料庫名稱
    # 上傳到 mydb, 同學可切換成自己的 database
    # quote_plus: 密碼含 @ : % 等 URL 特殊符號時先編碼, 否則連線字串會被切歪
    address = f"mysql+pymysql://{MYSQL_ACCOUNT}:{quote_plus(MYSQL_PASSWORD)}@{MYSQL_HOST}:{MYSQL_PORT}/mydb"

    # 建立 SQLAlchemy 引擎物件
    engine = create_engine(address)
    # 定義資料表結構，對應到 MySQL 中的 stock_price_table 表
    metadata = MetaData()
    stock_price_table = Table(
        "TaiwanStockPrice_duplicate",  # 資料表名稱
        metadata,
        Column("stock_id", String(50), primary_key=True),  # 主鍵1 
        Column("date", Date, primary_key=True),            # 主鍵2
        Column("Trading_Volume", BigInteger),
        Column("Trading_money", BigInteger),
        Column("open", Float),
        Column("max", Float),
        Column("min", Float),
        Column("close", Float),
        Column("spread", Float),
        Column("Trading_turnover", BigInteger),
    )
    # ✅ 自動建立資料表（如果不存在才建立）
    # 兩個任務可能同時執行：A 建表的瞬間 B 也在建，B 會撞 1050 Table already exists
    # 表已存在就是我們要的狀態，所以吞掉這個錯誤繼續往下寫入
    try:
        metadata.create_all(engine)
    except Exception:
        pass
    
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


#=====冪等Pandas start: example/pandas.ipynb
def df_upsert(new_df):
    current = pd.read_sql("SELECT * FROM TaiwanStockPrice_dfdemo", engine)   # ① 讀回現有資料
    merged = pd.concat([current, new_df], ignore_index=True)                 # ② 新舊合併
    merged["stock_id"] = merged["stock_id"].astype(str)                      # ③ 統一主鍵欄位型別
    merged["date"] = pd.to_datetime(merged["date"])
    merged = merged.drop_duplicates(subset=["stock_id", "date"], keep="last")  # ④ 去重
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM TaiwanStockPrice_dfdemo"))            # ⑤ 清空表
        merged.to_sql("TaiwanStockPrice_dfdemo", conn, if_exists="append", index=False)  # ⑥ 整批寫回

def count():
    return pd.read_sql("SELECT COUNT(*) c FROM TaiwanStockPrice_dfdemo", engine)["c"][0]

df_upsert(new_batch)
print("第一輪：", count())
df_upsert(new_batch)
print("第二輪：", count())   # 與第一輪相同——重跑筆數不變，這就是冪等

#=====冪等Pandas end



# 註冊 task, 有註冊的 task 才可以變成任務發送給 rabbitmq
# 這版本會處理「重複資料」, 適合需要定期更新但不想重複寫入的情境
@app.task()
def crawler_finmind_duplicate(stock_id):
    # FinMind API endpoint
    url = "https://api.finmindtrade.com/api/v4/data"
    parameter = {
        "dataset": "TaiwanStockPrice",
        "data_id": stock_id,
        "start_date": "2024-01-01",
        "end_date": "2025-06-17",
    }
    # 發送 HTTP GET 取得資料
    resp = requests.get(url, params=parameter)
    data = resp.json()
    if resp.status_code == 200:
        df = pd.DataFrame(data["data"])
        print(df)
        # print("upload db")
        # 寫入 MySQL, 遇到主鍵重複會自動 update 而非報錯
        upload_data_to_mysql_duplicate(df)
    else:
        print(data["msg"])
