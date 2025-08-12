import psycopg2
from psycopg2.extras import execute_batch
import os


# DB_CONFIG = {
#     'dbname': 'postgres',
#     'user': 'postgres',
#     'password': '@datasolution',
#     'host': 'postgres',
#     'port': '543'
# }

DB_CONFIG = {
    'dbname': 'airflow',
    'user': 'airflow',
    'password': 'airflow',
    'host': 'postgres',
    'port': '5432'
}


def get_connection():
    return psycopg2.connect(**DB_CONFIG)


def save_articles(table_name: str, articles: list):
    conn = get_connection()
    cur = conn.cursor()

    sql = f"""
        INSERT INTO {table_name} (
            url, press, title, summary, content,
            subcategory_code, subcategory_name,
            created_at, modified_at
        ) VALUES (
            %(url)s, %(press)s, %(title)s, %(summary)s, %(content)s,
            %(subcategory_code)s, %(subcategory_name)s,
            %(created)s, %(modified)s
        )
        ON CONFLICT (url) DO NOTHING;
    """

    try:
        execute_batch(cur, sql, articles)
        conn.commit()
        print(f"[{table_name}] {len(articles)}건 저장 완료.")
    except Exception as e:
        conn.rollback()
        print(f"❌ 저장 실패: {e}")
    finally:
        cur.close()
        conn.close()



