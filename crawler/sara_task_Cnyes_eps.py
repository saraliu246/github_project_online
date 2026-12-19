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
import numpy as np

#=== 預估盈餘成長率
from datetime import datetime
from zoneinfo import ZoneInfo
from bs4 import BeautifulSoup
from ast import literal_eval 
#=== 讀取/創建資料夾
from pathlib import Path
#=== 自訂檔
from crawler import sara_common


# 鉅亨網站
# 安裝：uv pip install requests beautifulsoup4
# 解析單篇新聞的 HTML，檢查公司並取出 EPS 表格
TZ = ZoneInfo('Asia/Taipei')
SEARCH_URL = 'https://api.cnyes.com/media/api/v1/search'  #搜尋新聞

def upload_data_to_mysql_duplicate(df: pd.DataFrame):
    address = f"mysql+pymysql://{MYSQL_ACCOUNT}:{quote_plus(MYSQL_PASSWORD)}@{MYSQL_HOST}:{MYSQL_PORT}/mydb"
    engine = create_engine(address)
    conn = engine.raw_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS `Cnyes_eps` (
                    `公司名稱` VARCHAR(100), 
                    `公司代號` VARCHAR(10), 
                    `預估年分` CHAR(4),
                    `區間` VARCHAR(5) , 
                    `預估EPS` FLOAT ,
                    `前一年`VARCHAR(4),
                    `前一年EPS` FLOAT,
                    `資料來源` VARCHAR(100),
                    `來源網址`  VARCHAR(200),
                    `新聞發布時間` VARCHAR(50),
                    `抓取日期` DATE,
                    `預估盈餘成長率` Float,
                    `預估2026eps` Float,
                    `預估2027eps` Float,
                    `預估2028eps` Float,
                    CONSTRAINT `pk_peg`
                        PRIMARY KEY (`公司代號`, `預估年分`)
                ) 
            """)
        conn.commit()
    except Exception as e:
        print(f"建立 Cnyes_eps sql 失敗：{e}")
        raise
    finally:
        conn.close()
    
    # 讀取資料庫現有的 Peg 表結構，讓 SQLAlchemy 依實際欄位組成寫入語句。
    metadata = MetaData()
    stock_price_table = Table("Cnyes_eps", metadata, autoload_with=engine)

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


#====鉅亨網站
# 安裝：uv pip install requests beautifulsoup4
# 解析單篇新聞的 HTML，檢查公司並取出 EPS 表格
TZ = ZoneInfo('Asia/Taipei')
SEARCH_URL = 'https://api.cnyes.com/media/api/v1/search'  #搜尋新聞


#====找到新聞 → 打開新聞 → 取出 EPS/中位數或平均值
#回傳新聞標題、發布時間與 EPS
def parse_eps_table(html, company, stock_id, statistic='中位數'):

    """只讀『市場預估EPS』表，不讀營收表，也不讀括號中的前值。"""
    if statistic not in {'中位數', '平均值', '最高值', '最低值'}:
        raise ValueError('statistic 請用中位數、平均值、最高值或最低值')
    soup = BeautifulSoup(html, 'html.parser')
    titles = [h.get_text(' ', strip=True) for h in soup.find_all('h1')]
    if soup.title:
        titles.append(soup.title.get_text(' ', strip=True))
    title = next((t for t in titles if company in t and re.search(
        rf'\({re.escape(str(stock_id))}-TW\)', t)), '')
    if company not in title or not re.search(rf'\({re.escape(str(stock_id))}-TW\)', title):
        raise ValueError('文章公司名稱或股票代號不符合')
    if 'factset' not in title.lower():
        raise ValueError('不是 FactSet 預估新聞')
    label = soup.find(string=lambda s: s and re.sub(r'\s+', '', s).upper() == '市場預估EPS')
    table = label.find_next('table') if label else None
    if table is None:
        raise ValueError('找不到市場預估 EPS 表格，請檢查網頁格式')
    rows = [[c.get_text('', strip=True) for c in row.find_all(['td', 'th'])]
            for row in table.find_all('tr')]
    header = rows[0]
    values = next((r for r in rows[1:] if r and r[0] == statistic), None)
    if values is None:
        raise ValueError('EPS 表格沒有指定統計值')
    result = {}
    for col, name in enumerate(header[1:], 1):
        year = re.search(r'(20\d{2})年', name)
        if not year or col >= len(values):
            continue
        # 例如 11.19(11.12)：只取目前值 11.19，不取前值。
        match = re.fullmatch(r'\s*(-?\d+(?:,\d{3})*(?:\.\d+)?)\s*(?:[（(].*[）)])?\s*', values[col])
        if match:
            result[int(year.group(1))] = float(match.group(1).replace(',', ''))
    published = soup.find('meta', property='article:published_time')
    if not published or not published.get('content'):
        raise ValueError('缺少新聞發布時間，無法排序')
    return title, published['content'], result


#====挑選文章 → 整理與計算
#回傳一筆完整資料字典 result
def cnyes_eps(company, stock_id, target_year,
              statistic="中位數", max_pages=5):

    # ===== 1. 搜尋公司的 FactSet EPS 新聞 =====
    stock_id = str(stock_id)
    target_year = int(target_year)

    if max_pages < 1:
        raise ValueError("max_pages 必須至少為 1")

    session = requests.Session()
    session.headers.update({
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://news.cnyes.com/"
    })

    candidates = {}

    for page in range(1, max_pages + 1):
        response = session.get(
            SEARCH_URL,
            params={
                "q": company,
                "page": page,
                "limit": 20
            },
            timeout=30  #防呆:限制每次發送requests.get 最長等待回應的時間為 30 秒。
        )
        response.raise_for_status()

        items = response.json()["items"]

        for item in items["data"]:
            title = BeautifulSoup(
                item["title"], "html.parser"
            ).get_text()

            if (
                company in title
                and "factset" in title.lower()
                and "eps" in title.lower()
            ):
                candidates[str(item["newsId"])] = item  #從搜尋結果取得新聞url ID，存進字典

        if page >= int(items["last_page"]):
            break

        time.sleep(0.5)  #避免反爬蟲

    # ===== 2. 讀取新聞表格，選出最新符合的文章 =====
    matches = []
    skipped = []

    for news_id in candidates:
        url = f"https://news.cnyes.com/news/id/{news_id}"  #讀取單篇新聞的 URL

        response = session.get(url, timeout=30)
        response.raise_for_status()

        try:
            title, published, eps = parse_eps_table(
                response.text,
                company,
                stock_id,
                statistic
            )
        except ValueError as exc:
            skipped.append(f"{url}：{exc}")
            continue

        stamp = datetime.fromisoformat(
            published.replace("Z", "+00:00")
        )

        if stamp > datetime.now(TZ) or target_year not in eps:
            continue

        matches.append((stamp, {
            "company": company,
            "stock_id": stock_id,
            "target_year": target_year,
            "statistic": statistic,

            # 從新聞表格取得，不是自行預測
            "forecast_eps": eps[target_year],
            "base_year": target_year - 1,
            "base_forecast_eps": eps.get(target_year - 1),
            "eps_by_year": eps,

            "source": "鉅亨網 / FactSet",
            "source_url": url,
            "title": title,
            "published_at": published,
            "fetched_at": datetime.now(TZ).isoformat()
        }))

        time.sleep(0.5)

    if not matches:
        raise LookupError(
            f"搜尋範圍內沒有符合 {company} "
            f"{target_year} 年 {statistic} 的 EPS。"
            f"略過原因：{skipped}"
        )

    # 依發布時間，選擇搜尋範圍內最新的一篇
    result = max(matches, key=lambda item: item[0])[1]

    # ===== 3. 【自行計算】預估盈餘成長率 =====
    forecast_eps = result["forecast_eps"]
    base_forecast_eps = result["base_forecast_eps"]

    if base_forecast_eps is not None and base_forecast_eps > 0:
        result["forecast_growth_pct"] = (
            forecast_eps / base_forecast_eps - 1
        ) * 100
    else:
        # 缺少前一年 EPS，或基準 EPS 不大於 0，則不計算
        result["forecast_growth_pct"] = None

    result["growth_basis"] = (
        f"{target_year} 年預估 EPS 相較 "
        f"{target_year - 1} 年預估 EPS"
    )

    return result


def crawer_save_raw():
    target_year = 2027
    result = cnyes_eps(
        company="光寶科",
        stock_id="2301",
        target_year=target_year,
        statistic="中位數",
    )
    
    df = pd.DataFrame([result])
    df["target_year"] = target_year  # 讓 CSV 知道這筆是預估哪一年
    df["fetched_at"] = datetime.now(ZoneInfo("Asia/Taipei")).strftime("%Y-%m-%d")
    
    # 有舊 CSV 就讀取，第一次執行就從空的 DataFrame 開始
    table_name = sara_common.table_names[3]
    raw_path = Path("data") / "raw" / table_name / f"{table_name}.csv"

    old_df = pd.DataFrame()
    if raw_path.exists():
        old_df = sara_common.read_rawcsv(index=3)

    #=== 存進 raw > Cnyes_eps
    # 先去重和合併，有新資料才存檔 
    df = sara_common.merge_cnyes_csv(df, old_df)
    if not df.empty:
        file_path = sara_common.save_rowcsv(df, index=3)


def split_rename_col(): 
    global df2_cnyes
    #====eps_by_year拆欄位:年分/eps預估
    from ast import literal_eval  
    eps_by_year = df2_cnyes["eps_by_year"].map(literal_eval)  #字串轉成字典
    df2_cnyes["eps_by_year"] = eps_by_year                    #寫回DataFrame
    print(type(df2_cnyes["eps_by_year"].iloc[0]))

    for x, value in df2_cnyes["eps_by_year"].items():
        print(x, value)
        
        for key, val in value.items():
            key_name = f"預估{key}eps"
            df2_cnyes.loc[x, key_name] = val
            print(key_name, val)
            
    df2_cnyes.head(20)
    
     #====統一欄位名稱
    df2_cnyes_columns = ['eps_by_year', 'growth_basis','title']
    df2_cnyes = df2_cnyes.drop(df2_cnyes_columns,axis=1)
    df2_cnyes = df2_cnyes.rename(columns={
        "company":"公司名稱",
        "stock_id":"公司代號", 
        "target_year":"預估年分", 
        "statistic":"區間",
        "forecast_eps":"預估EPS",
        "base_year":"前一年",
        "base_forecast_eps":"前一年EPS",
        "forecast_growth_pct":"預估盈餘成長率",
        "source":"資料來源",
        "source_url":"來源網址",
        "published_at":"新聞發布時間",
        "fetched_at":"抓取日期"
    })       


def start_clean(df2_cnyes):
    #==== 去前後空白
    def strip_remove(df2_cnyes):
        obj = df2_cnyes.select_dtypes(include=['string','object']).columns
        for x in obj:
            df2_cnyes[x] = df2_cnyes[x].str.strip()
        return df2_cnyes
    df2_cnyes= strip_remove(df2_cnyes)


    #==== 去除標點符號與其他
    more = df2_cnyes["資料來源"].unique()
    for x in more:
        df2_cnyes["資料來源"] = df2_cnyes["資料來源"].str.strip().replace('/', '',regex=False)

    #處理小數點
    df2_cnyes['預估盈餘成長率'] = pd.to_numeric(df2_cnyes['預估盈餘成長率'], errors='coerce').round(2)
    
    
    #==== 轉換python的nan, 變成sql可接受的nan
    # 假缺值字串先變空，再把所有缺值統一轉成 Python 的 None
    def clean_to_none(df: pd.DataFrame) -> pd.DataFrame:
        cleaned = df.replace(
            ["", "None", "none", "NULL", "null", "NaN", "nan", "N/A", "—"], pd.NA
        )
        cleaned = cleaned.astype(object).where(pd.notna(cleaned), None) #object維持原本的型態(原數字及數字/原字串及字串),只是原格式是none時轉變為sql可接受的空值
        # 保險再清一次浮點數 nan
        for col in cleaned.columns:
            cleaned[col] = cleaned[col].apply(
                lambda v: None if isinstance(v, float) and np.isnan(v) else v
            )
        return cleaned

    df2_cnyes = clean_to_none(df2_cnyes)
    
    return df2_cnyes


def verify(df2_cnyes):
    #==== 是否有空值
    is_null =  df2_cnyes.isnull().sum()
    print(f'是否有空值: {is_null}')  
    
    #==== 空值轉SQL 的NAN
    # 1. 檢查還有沒有任何 nan（印出 0 就過關）
    records_cnyes = df2_cnyes.to_dict(orient="records")
    nan_count = sum(
        1 for row in records_cnyes for v in row.values()
        if isinstance(v, float) and np.isnan(v)
    )
    print("殘留 nan 數量：", nan_count)
    print("前一年EPS：", repr(records_cnyes[0].get("前一年EPS 有")))
    print("預估盈餘成長率：", repr(records_cnyes[0].get("預估盈餘成長率 有")))
    
    return df2_cnyes, is_repeat, is_null


#存檔前比對資料 去重複
def save_cnyes_toclean(index, new_df=None):
    table_name = sara_common.table_names[index]

    #有傳入新資料時，先讀舊檔，再比對是否要存檔 
    if new_df is not None:
        if table_name != "Cnyes_eps":
            raise ValueError("表名不是 Cnyes_eps 報錯並停止這次呼叫")

        try:
            old_df = sara_common.read_cleancsv(index)  # 讀clean.csv
        except FileNotFoundError:          #如果共用函式回報找不到檔案，就進入這裡
            old_df = pd.DataFrame()        # 第一次存檔

        df_to_save = sara_common.merge_cnyes_csv(new_df, old_df, is_clean=True)  # 用「公司代號＋預估年分」比對，新資料排在舊資料前面

        if df_to_save.empty:
            print("沒有可新增的資料，跳過 clean CSV 存檔")
            return None

        file_csv = sara_common.save_cleancsv(df_to_save, index=index)
        print('Cnyes_eps 寫入 clean csv 成功') 
        return file_csv



# 註冊 task, 有註冊的 task 才可以變成任務發送給 rabbitmq
@app.task()
def Cnyes_eps_All():
    # === 存進 stage > Cnyes_eps 
    df2_cnyes= pd.read_csv(f"data/clean/clean_Cnyes_eps.csv")
    
    if df2_cnyes.empty:       
        raise ValueError("MySQL 寫入中止：清理後沒有資料")
    else:
        upload_data_to_mysql_duplicate(df2_cnyes) 
        print('Cnyes_eps 寫入 SQL 成功')    

#爬蟲網站掛掉 500
# def Cnyes_eps_All():
#     #===== 爬蟲: 
#     #呼叫 選擇股票代號
#     crawer_save_raw()
     
#     #===== 清理
#     #讀取 raw > Cnyes_eps
#     df2_cnyes = sara_common.read_rawcsv(index=3)
#     len(df2_cnyes)
#     df2_cnyes
    
#     #拆年分 轉欄位名稱
#     split_rename_col() 
   
#     #開始清理
#     df2_cnyes = start_clean(df2_cnyes)
#     #驗證清理
#     df2_cnyes, is_repeat, is_null = verify(df2_cnyes)
    
#     # === 存進 stage > Cnyes_eps 
#     file_csv = save_cnyes_toclean(index=3, new_df=df2_cnyes)   
           
#     # if df2_cnyes.empty:       
#     #     raise ValueError("MySQL 寫入中止：清理後沒有資料")
#     # else:
#     #     upload_data_to_mysql_duplicate(df2_cnyes) 
#     #     print('Cnyes_eps 寫入 SQL 成功') 
    
 