"""
平行任務 Airflow DAG 範例。

對應課程：Airflow 章節的「平行任務編排」主題。
教學目的：說明在依賴關係中用中括號 `[]` 把多個 task 包起來，就是要求它們平行執行。

核心概念：
- 把多個 task 放進一個 list（例如 [task1, task2, ...]），Airflow 會讓它們同時排入執行，
  彼此沒有先後順序，這就是「平行」。
- 這與第 1 章「一批任務被 worker 併發消化」是同一個概念，差別只在於這裡是把併發搬到
  Airflow 的編排層來表達，實際同時能跑幾個仍受 worker 數量與並行度設定影響。

觸發方式：
    airflow dags unpause example_parallel_dag
    airflow dags trigger example_parallel_dag
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.bash_operator import BashOperator

from crawler.sara_task_Comm_daily import Comm_Daily_All
from crawler.sara_task_Annual_eps import Annual_eps_All
# from crawler.sara_task_Cnyes_eps import Cnyes_eps_All
from crawler.sara_task_Peg import Peg_All


# 這支 DAG 裡所有 task 共用的預設參數。
default_args = {
    'owner': '劉宜欣',                   # 負責人
    'retries': 1,                       # task 失敗時重試 1 次
    'retry_delay': timedelta(minutes=1),  # 每次重試間隔 1 分鐘
}

def hello_world():
    print("開始自動化Airflow!")

# def parallel_task(task_name):
#     """模擬一個需要花時間的平行任務，用隨機睡眠代表工作耗時。"""
#     import time
#     import random
#     print(f"Task {task_name} 開始執行...")
#     time.sleep(random.randint(1, 10))  # 用隨機秒數的睡眠模擬工作負載，讓平行效果較明顯
#     print(f"Task {task_name} 執行完成！")



def parallel_task(celery_task, queue):
    # 透過 celery_task.apply_async(queue=queue) 把任務丟進 RabbitMQ 的 w1、w2、w3 佇列
    result = celery_task.apply_async(queue=queue)
    print(f"已派送 {celery_task.name} 到 {queue}，task_id={result.id}", flush=True)

    # 等待 Worker 回報結果，最多等 30 分鐘。
    # 如果 Worker 回報失敗，讓這個 Airflow task 也失敗。
    # 這需要 Airflow 能連上 Celery 的 result backend,將結果Worker 回報成功/失敗
    result.get(timeout=1800, propagate=True)
    print(f"{celery_task.name} 執行成功！")
    

# 用 with DAG(...) as dag 建立 DAG，區塊內的 task 會自動歸屬到這支 DAG。
with DAG(
    dag_id='sara_example_parallel_dag',
    default_args=default_args,
    description='平行更新共用股票與年度EPS，完成後計算 PEG',
    schedule_interval='30 13 * * 1-5',      # 每周1-5, 13:30開啟排程
    start_date=datetime(2026, 12, 15),    # 排程起算日
    catchup=False,  # 不補跑 start_date 到現在漏掉的歷史排程區間
    tags=['example'],
) as dag:

    # 起始任務：所有平行任務的共同上游。
    start_task = PythonOperator(
        task_id='start',
        python_callable=hello_world,   #python_callable=函式名稱(自己寫的檔案)
    )

    # 結束任務：所有平行任務的共同下游，等它們全部完成才執行。
    end_task = BashOperator(
        task_id='end',
        bash_command='echo "Airflow任務執行完成！"',
    )
    # 以下建立 10 個結構相同的平行任務，差別只在傳入的 task 名稱。
    # op_args 是呼叫 python_callable 時要帶入的位置參數清單，
    # 例如 op_args=['task1'] 等同於呼叫 parallel_task('task1')。
    task01 = PythonOperator(
        task_id="task01",
        python_callable=parallel_task,
        op_args=[Comm_Daily_All, "tpex"],
    )
    task02 = PythonOperator(
        task_id="task02",
        python_callable=parallel_task,
        op_args=[Annual_eps_All, "tpex"],
    )
    # task03 = PythonOperator(
    #     task_id="task03",
    #     python_callable=parallel_task,
    #     op_args=[Cnyes_eps_All, "tpex"],
    # )
    task04 = PythonOperator(
        task_id="task04",
        python_callable=parallel_task,
        op_args=[Peg_All, "twse"],
    )


    # 設定依賴關係：task1 與 task2 平行執行, 兩者都完成才進 task03
    # result.get(timeout=1800, propagate=True) 同步等待 Worker 回報結果，所以 Airflow 會等 task1 和 task2 都拿到 Worker 完成訊號、變成 success 之後，才會開始執行 task03
    # start_task >> [task01, task02, task03] >> task04 >>  end_task
    start_task >> [task01, task02] >> task04 >>  end_task

    # 下面被註解掉的寫法效果相同，改用 for 迴圈自動產生 10 個平行任務，
    # parallel_tasks = []
    # for i in range(10):
    #     task = PythonOperator(
    #         task_id=f'task{i+1}',
    #         python_callable=parallel_task,
    #         op_args=[f'task{i+1}'],
    #     )
    #     parallel_tasks.append(task)
