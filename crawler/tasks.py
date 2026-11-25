import time
import random

# 從 worker.py 匯入 Celery app 實例
# 所有的 task 都要透過 app 來註冊, 才能被 Celery worker 識別
from crawler.worker import app # 這裡的app跟下面名稱要一樣

# @app.task() 把普通的 Python 函式就會變成「可派送的任務」
# 沒有裝飾的函式只能在本地呼叫, 無法透過 RabbitMQ 派送
#因為變成 Task 物件，才有.delay()、.apply_async() 這些「非同步派送」的方法 所以 producer能寫crawler.delay(...)
# @app.task()` 只會把「緊接在它下面的那個函式」註冊成任務，不是整個檔案
@app.task()
def crawler(x):
    # 這裡只是示範, 實際專案會在這裡執行爬蟲邏輯
    print("crawler")
    print(f"execute task: {x}...")
    time.sleep(random.randint(1, 10))  # 模擬處理時間
    print(f"{x} done.")
    print("upload db")
    # task 的回傳值可以透過 AsyncResult.get() 取得 (若有設定 result backend)
    return x