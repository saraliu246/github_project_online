 #在 Celery 裡，.s() 和 .si() 都是在幫任務「打包訂單」，差別在於：下一個任務要不要接手前一個任務的「交貨結果」。
#.s()（Signature）＝ 接力賽（會把上一步的回傳值塞進下一步的第一個參數）
#.si()（Immutable Signature）＝ 各自獨立按表操課（不管上一步回傳什麼，完全不接手）

# apply_async(queue=...) 可以指定任務要送到哪個 queue
# 對應的 worker 啟動時要加 -Q twse 才會消費 twse queue
from crawler.sara_task_Comm_daily import Comm_Daily_All
# from crawler.sara_task_Cnyes_eps import Cnyes_eps_All
from crawler.sara_task_Annual_eps import Annual_eps_All


# __name__ ==...只有當你直接執行這支 Producer 腳本（例如 python producer.py）時，底下的工作流才會啟動。
# 若這支檔案被其他模組 import 匯入，裡面的任務派發不會被意外執行。
if __name__ == "__main__": 
    Comm_Daily_All.apply_async(
        queue="w1",
        retry=True,
        countdown=3,
        ) 
    Annual_eps_All.apply_async(
        queue="w1",
        retry=True,
        countdown=3,
        )
    # Cnyes_eps_All.apply_async(queue="w2") 
    print("已派發Comm_Daily_All 和 Cnyes_eps_All 和 Annual_eps_All") 
    
    



