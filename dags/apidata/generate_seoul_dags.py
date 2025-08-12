from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import psycopg2
import json
import re
import pandas as pd
import os
from apidata.apikey import SEOUL_OPEN_API_KEY

from apidata.seoul_categories import SEOUL_OPEN_DATA_CATEGORIES


headers = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)',
    'Accept': 'application/json, text/plain, */*',
    'Accept-Encoding': 'gzip, deflate, br',
    'Accept-Language': 'ko-KR,ko;q=0.9',
    'Connection': 'keep-alive',
    'Host': 'openapi.seoul.go.kr'
}

def normalize_column_name(name):
    return re.sub(r'[^a-zA-Z0-9_]', '_', name).lower()

def generate_insert_sql(table_name, columns):
    placeholders = ', '.join(['%s'] * len(columns))
    quoted_cols = ', '.join([f'"{col}"' for col in columns])
    return f'INSERT INTO {table_name} ({quoted_cols}) VALUES ({placeholders})'

def fetch_data(**context):
    import psycopg2
    import requests
    import pandas as pd

    api_code = context['params']['api_code']
    table_name = "db_" + api_code.lower()
    key_column = "stdr_yyqu_cd"
    chunk_size = 100
    resource_url = f"http://openapi.seoul.go.kr:8088/{SEOUL_OPEN_API_KEY}/json/{api_code}"

    conn = psycopg2.connect(
        host="host.docker.internal",
        port=5433,
        dbname="postgres",
        user="postgres",
        password="@datasolution"
    )
    cur = conn.cursor()

    # 기준값 조회
    try:
        cur.execute(f'SELECT MAX("{key_column}") FROM {table_name}')
        last_value = cur.fetchone()[0]
    except Exception as e:
        print("⚠️ 기준값 조회 실패:", e)
        last_value = None

    # 전체 개수 조회
    try:
        preview_url = f"{resource_url}/1/2"
        res = requests.get(preview_url, headers=headers, timeout=10)
        res.raise_for_status()
        top_key = next(iter(res.json()))
        total_count = res.json()[top_key].get("list_total_count", 0)
    except Exception as e:
        print("❌ list_total_count 조회 실패:", e)
        return

    # 데이터 수집
    rows = []
    for start_idx in range(1, total_count + 1, chunk_size):
        end_idx = min(start_idx + chunk_size - 1, total_count)
        url = f"{resource_url}/{start_idx}/{end_idx}"

        try:
            res = requests.get(url, headers=headers, timeout=10)
            res.raise_for_status()
            data = res.json()
            top_key = next(iter(data))
            chunk_rows = data[top_key].get("row", [])
            if chunk_rows:
                rows.extend(chunk_rows)
        except Exception as e:
            print(f"❌ 요청 실패: {e}")

    context['ti'].xcom_push(key='rows', value=rows)
    context['ti'].xcom_push(key='last_value', value=last_value)
    print(f"📦 가져온 데이터 수: {len(rows)}")


def save_data(**context):
    import psycopg2
    import pandas as pd

    api_code = context['params']['api_code']
    table_name = "db_" + api_code.lower()

    rows = context['ti'].xcom_pull(task_ids=context['params']['process_task_id'], key='rows')
    if not rows:
        print("✅ 저장할 데이터 없음")
        return

    df = pd.DataFrame(rows)
    if df.empty:
        print("✅ 저장할 데이터프레임 없음")
        return

    conn = psycopg2.connect(
        host="host.docker.internal",
        port=5433,
        dbname="postgres",
        user="postgres",
        password="@datasolution"
    )
    cur = conn.cursor()

    def generate_insert_sql(table_name, columns):
        placeholders = ', '.join(['%s'] * len(columns))
        quoted_cols = ', '.join([f'"{col}"' for col in columns])
        return f'INSERT INTO {table_name} ({quoted_cols}) VALUES ({placeholders})'

    column_list = list(df.columns)
    insert_sql = generate_insert_sql(table_name, column_list)

    total_inserted = 0
    for _, row in df.iterrows():
        values = [str(row[col]) for col in column_list]
        try:
            cur.execute(insert_sql, values)
            conn.commit()
            total_inserted += 1
        except Exception as e:
            conn.rollback()
            print(f"❌ 삽입 오류: {e}")

    print(f"✅ 총 삽입 건수: {total_inserted}")
    cur.close()
    conn.close()



# DAG 생성

def create_seoul_dags():
    default_args = {
        'owner': 'airflow',
        'retries': 1,
        'retry_delay': timedelta(minutes=1)
    }

    for category, subcategories in SEOUL_OPEN_DATA_CATEGORIES.items():
        dag_id = f"seoul_{category}".replace(" ", "_")
        dag = DAG(
            dag_id=dag_id,
            default_args=default_args,
            start_date=datetime(2023, 1, 1),
            schedule_interval="0 6 27 * *",
            catchup=False,
            tags=['서울시', category]
        )

        with dag:
            for sub_name, api_code in subcategories.items():
                fetch_task_id = f"fetch_{sub_name}".replace(" ", "_")
                save_task_id = f"save_{sub_name}".replace(" ", "_")

                fetch = PythonOperator(
                    task_id=fetch_task_id,
                    python_callable=fetch_data,
                    provide_context=True,
                    params={'api_code': api_code},
                )

                save = PythonOperator(
                    task_id=save_task_id,
                    python_callable=save_data,
                    provide_context=True,
                    params={
                        'api_code': api_code,
                        'process_task_id': fetch_task_id
                    },
                )

                fetch >> save

        globals()[dag_id] = dag


create_seoul_dags()
