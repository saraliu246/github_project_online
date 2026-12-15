"""
XCom 資料傳遞 Airflow DAG 範例。

對應課程：Airflow 章節的「task 之間傳資料（XCom）」主題。
教學目的：說明 task 之間如何透過 XCom 傳遞小型資料。

核心概念：
- 每個 task 是獨立的行程，彼此的區域變數不能直接共用，所以無法用一般變數把資料交給下一個 task。
- XCom（Cross-Communication）是 Airflow 內建的小型資料交換機制，用來在 task 之間傳遞資料。
- 三種常見用法：
  1. 函式直接 return 一個值，這個值會被自動推送進 XCom；
  2. 用 xcom_push(key=..., value=...) 以自訂 key 手動推送；
  3. 用 xcom_pull(task_ids=...) 指定要從哪個 task 拉取，需自訂 key 時再加 key=...。
- `**context` 是 Airflow 注入的執行環境資訊，task_instance（簡稱 ti）就藏在裡面，
  透過它才能呼叫 xcom_push / xcom_pull。
- XCom 的值存在 Airflow 的 metadata 資料庫，只適合傳小型資料；大型資料應改走外部儲存
  （例如檔案系統或資料庫），XCom 只傳它的路徑或識別碼。

觸發方式：
    airflow dags unpause example_xcom_coffee_shop_dag
    airflow dags trigger example_xcom_coffee_shop_dag
"""
from datetime import datetime
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy_operator import DummyOperator
import random


# 這支 DAG 的共用預設參數。
default_args = {
    'owner': 'data-team',              # 負責團隊
    'start_date': datetime(2024, 1, 1),  # 排程起算日
}



def step1_create_data(**context):
    """
    步驟1 - -push造出資料，並用 return 丟進 XCom
    """
    print("📝 步驟1 - 建立資料")
    data = {
        'id': random.randint(1000, 9999),
        'name': random.choice(['小明', '小華', '小美']),
        'value': random.randint(10, 100)
    }
    print(f"建立的資料：{data}")

    # 直接 return，Airflow 會把這個回傳值自動存進 XCom（預設 key 為 return_value）。
    #如果 Python 函式有 return 值，Airflow 會自動把回傳值存進 XCom
    return data


def step2_process_data(**context):
    """
    步驟2 - pull處理資料。
    拿步驟 1 的資料來算，再用自訂 key 存回去
    """
    print("🔄 步驟2 - 處理資料")


    # 這裡沒指定 key，Airflow 就會自動去抓預設 'return_value'，順利拿到 step1 的字典
    #想拿別人的資料(step1的回傳值)存進步驟2 → .xcom_pull(task_ids='來源task_id')（有自訂標籤再加 key='標籤名'）
    data = context['task_instance'].xcom_pull(task_ids='step1_create_data')
    # data = context['task_instance'].xcom_pull(task_ids='step1_create_data', key='processed_data')
    print(f"取得資料：{data}")

    # 處理資料
    processed_value = data['value'] * 2
    result = {
        'original_value': data['value'],
        'processed_value': processed_value,
        'status': 'processed'
    }
    print(f"處理結果：{result}")

    #步驟二拿著data算完新的 result 之後，把這個新結果存進 XCom貼上'processed_data' 的標籤 好讓後面的「步驟三」來拿
    #想自己貼標籤存資料,給步驟3來拿→ .xcom_pull(key='標籤名', value=變數)
    #xcom_push（放東西）所以你得告訴它放什麼value=result，以及貼哪張標籤key='processed_data'
    context['task_instance'].xcom_push(key='processed_data', value=result)  
    return "資料處理完成"


def step3_combine_data(**context):
    """
    步驟3 - 合併資料。同時跟步驟 1、步驟 2 要資料，拼成最終摘要
    示範一次從多個上游 task 拉取 XCom：一份用預設 key，一份用自訂 key。
    """
    print("🔗 步驟3 - 合併資料")

    ti = context['task_instance']  # 後面重複使用較簡潔
    
    #xcom_pull（拿東西）你現在是要把東西拿出來，根本還不知道裡面是什麼、也不需要塞東西進去，所以不用寫 value
    original_data = ti.xcom_pull(task_ids='step1_create_data')     # 拉取 step1 的回傳值（預設 key）那包原始字典
    processed_data = ti.xcom_pull(task_ids='step2_process_data', key='processed_data')      # 拉取 step2 用自訂 key 推送的那一份資料，所以要指定 key='processed_data'

    # 合併資料
    combined_data = {
        'id': original_data['id'],
        'name': original_data['name'],
        'original_value': processed_data['original_value'],
        'final_value': processed_data['processed_value'],
        'summary': f"{original_data['name']} 的資料已處理完成"
    }

    print(f"合併結果：{combined_data}")

    return combined_data


# ===== DAG Definition =====

# 用 with DAG(...) as dag 建立 DAG。
with DAG(
    dag_id='example_xcom_coffee_shop_dag',
    default_args=default_args,
    description='咖啡店訂單系統 - XCom 資料傳遞範例',
    schedule_interval=None,  # 不自動排程，只能手動觸發
    start_date=datetime(2024, 1, 1),
    catchup=False,           # 不補跑歷史排程區間
    tags=['example', 'xcom', 'coffee'],
) as dag:

    # ===== Tasks Definition =====

    # 開始任務：流程起點，本身不做事。
    start_task = DummyOperator(
        task_id='start',
    )

    # 步驟1：建立資料，示範以 return 自動推送到 XCom。
    step1_task = PythonOperator(
        task_id='step1_create_data',
        python_callable=step1_create_data,
    )

    # 步驟2：處理資料，示範 xcom_pull 拉取與 xcom_push 推送。
    step2_task = PythonOperator(
        task_id='step2_process_data',
        python_callable=step2_process_data,
    )

    # 步驟3：合併資料，示範一次拉取多個上游的 XCom。
    step3_task = PythonOperator(
        task_id='step3_combine_data',
        python_callable=step3_combine_data,
    )

    # 結束任務：流程終點，本身不做事。
    end_task = DummyOperator(
        task_id='end',
    )

    # ===== Task Dependencies =====
    # 依序執行，讓資料能沿著 XCom 一步步往下傳：開始 → 步驟1 → 步驟2 → 步驟3 → 結束。
    start_task >> step1_task >> step2_task >> step3_task >> end_task
