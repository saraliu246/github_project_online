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
from bs4 import BeautifulSoup
#=== 讀取/創建資料夾
from pathlib import Path
#=== 自訂檔
from crawler import sara_common

# 鉅亨網站
# 安裝：uv pip install requests beautifulsoup4
# 解析單篇新聞的 HTML，檢查公司並取出 EPS 表格
TZ = ZoneInfo('Asia/Taipei')
SEARCH_URL = 'https://api.cnyes.com/media/api/v1/search'  #搜尋新聞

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


def parse_eps_table(html, company, stock_id, statistic='中位數'):
    #====找到新聞 → 打開新聞 → 取出 EPS/中位數或平均值
    #====回傳新聞標題、發布時間與 EPS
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


def cnyes_eps(company, stock_id, target_year,
              statistic="中位數", max_pages=5):
#====挑選文章 → 整理與計算
#====回傳一筆完整資料字典 result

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


def start_clean(df2_cnyes):
    #==== 去前後空白
    def strip_remove(df2_cnyes):
        obj = df2_cnyes.select_dtypes(include='string').columns
        for x in obj:
            df2_cnyes[x] = df2_cnyes[x].str.strip()
        return df2_cnyes
    df2_cnyes= strip_remove(df2_cnyes)


    #==== 去重複
    # 同一家公司、同一新聞發布時間重複時，保留最後一筆
    def duplicate_remove(df2_cnyes): 
        df2_cnyes = df2_cnyes.drop_duplicates(
            subset=["公司名稱", "新聞發布時間"],
            keep="last"
        ).reset_index(drop=True)     #重新排列列編號：0、1、2
        return df2_cnyes

    df2_cnyes = duplicate_remove(df2_cnyes)


    #==== 去空值 
    df2_cnyes.info()    #0


    #==== 去除標點符號
    more = df2_cnyes["資料來源"].unique()
    for x in more:
        df2_cnyes["資料來源"] = df2_cnyes["資料來源"].str.strip().replace('/', '')

    return df2_cnyes


def verify(df2_cnyes):
    #==== 是否有重複
    df2_cnyes.shape   #原2 剩1筆
    is_repeat = df2_cnyes.loc[ (df2_cnyes['公司名稱']=='光寶科') &
                (df2_cnyes['新聞發布時間']=='2025')
                ]
    print(f'是否重複: {is_repeat}')

    #==== 是否有空值
    is_null =  df2_cnyes.isnull().sum()
    print(f'是否重複: {is_null}')
    
    return df2_cnyes, is_repeat, is_null




# 註冊 task, 有註冊的 task 才可以變成任務發送給 rabbitmq
@app.task()
def Cnyes_eps_All():
    #===== 爬蟲: 
    # 呼叫 選擇股票代號
    result = cnyes_eps(company='光寶科', stock_id='2301', target_year=2027, statistic='中位數')
    df = pd.DataFrame([result])
        
    #存進 raw > Cnyes_eps
    file_path = sara_common.save_rowcsv(df, index=3)
    # 程式會先用公司名稱搜尋鉅亨新聞，再核對公司名稱與股票代號 是否為 FactSet 預估新聞。
    #「市場預估 EPS」表格中的指定年度、指定統計值。
    # 新聞發布日期，選取搜尋範圍內最新符合的文章。git
    
    
    #===== 清理
    #讀取 raw > Cnyes_eps
    df2_cnyes = sara_common.read_rawcsv(index=3)
    len(df2_cnyes)
    
    #統一欄位名稱
    df2_cnyes_columns = ['eps_by_year', 'forecast_growth_pct', 'growth_basis','title']
    df2_cnyes = df2_cnyes.drop(df2_cnyes_columns,axis=1)
    df2_cnyes = df2_cnyes.rename(columns={
        "company":"公司名稱",
        "stock_id":"公司代號", 
        "target_year":"預估年分", 
        "statistic":"區間",
        "forecast_eps":"預估EPS",
        "base_year":"前一年",
        "base_forecast_eps":"前一年EPS",
        "source":"資料來源",
        "published_at":"新聞發布時間",
        "fetched_at":"抓取日期"
    })

    
    #開始清理
    df2_cnyes = start_clean(df2_cnyes)
    #驗證清理
    df2_cnyes, is_repeat, is_null = verify(df2_cnyes)
    #存檔
    file_csv = sara_common.save_cleancsv(df2_cnyes, index=3)
    
    
    # # 雙寫: 同一份資料寫 MySQL（營運用）＋ BigQuery raw 層（分析用）
    # upload_data_to_mysql(df)
    # upload_data_to_bigquery_raw(df)
    # # 手冊16 Spanner 體驗: 有設 SPANNER_INSTANCE 才會多寫一份
    # upload_data_to_spanner_if_configured(df) 
    
 