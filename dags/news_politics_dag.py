import sys
sys.path.append('/opt/airflow/ApidataProject/crawl')

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from airflow.models.baseoperator import chain
from datetime import timedelta
from utils.slack import send_slack_alert
from run_news_job import crawl_single_subcategory, save_articles_in_batches
from categories import CATEGORY_CODES, SUBCATEGORY_NAMES

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': send_slack_alert
}

def crawl_politics_subcode(main_code, subcode, category_key, ti=None):
    articles = crawl_single_subcategory(main_code, subcode, category_key)
    ti.xcom_push(key=f"{category_key}_{subcode}_articles", value=articles)

def save_politics_subcode(category_key, subcode, ti=None):
    articles = ti.xcom_pull(
        key=f"{category_key}_{subcode}_articles",
        task_ids=f"crawl_{subcode}_task"
    )
    save_articles_in_batches(category_key, articles)

with DAG(
    dag_id='news_politics_dag',
    default_args=default_args,
    description='뉴스 크롤링 - 정치 (하위 카테고리별 순차 실행)',
    schedule_interval='0 6 * * *',
    start_date=days_ago(1),
    catchup=False,
) as dag:

    category_key = "news_politics"
    main_code, subcodes = CATEGORY_CODES[category_key]

    task_chain = []

    for subcode in subcodes:
        sub_name = SUBCATEGORY_NAMES[subcode]

        crawl_task = PythonOperator(
            task_id=f"crawl_{subcode}_task",
            python_callable=crawl_politics_subcode,
            op_args=[main_code, subcode, category_key],
        )

        save_task = PythonOperator(
            task_id=f"save_{subcode}_task",
            python_callable=save_politics_subcode,
            op_args=[category_key, subcode],
        )


        task_chain.extend([crawl_task, save_task])

    chain(*task_chain)
