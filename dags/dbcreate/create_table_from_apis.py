import requests
import pandas as pd
import psycopg2
import re
import json
from create_tables import sales_api_list as api_settings

# PostgreSQL 연결
conn = psycopg2.connect(
    host="localhost",
    port=5433,
    dbname="postgres",
    user="postgres",
    password="@datasolution"
)
cur = conn.cursor()

# 컬럼명 정규화 함수
def normalize_column_name(name):
    return re.sub(r'[^a-zA-Z0-9_]', '_', name).lower()

# CREATE TABLE SQL 생성
def generate_create_table_sql(table_name, columns):
    column_defs = [f'"{col}" TEXT' for col in columns]
    columns_sql = ",\n    ".join(column_defs)
    return f'CREATE TABLE IF NOT EXISTS "{table_name}" (\n    {columns_sql}\n);'

# API 목록 순회
for api in api_settings:
    name = api["name"]
    endpoint = api["endpoint"]
    table_name = "db_" + re.sub(r'\s+', '_', api["apiName"]).lower()

    print(f"\n[요청] {name} → {endpoint}")

    try:
        response = requests.get(endpoint, timeout=10)
        try:
            json_data = json.loads(response.content.decode('utf-8'))
        except UnicodeDecodeError:
            json_data = json.loads(response.content.decode('euc-kr'))

        top_key = next(iter(json_data))
        rows = json_data[top_key].get("row", [])
        if not rows:
            print("⛔ row 데이터 없음 - 건너뜀")
            continue

        df = pd.DataFrame(rows)
        df.columns = [normalize_column_name(col) for col in df.columns]
        columns = list(df.columns)

        create_sql = generate_create_table_sql(table_name, columns)
        cur.execute(create_sql)
        conn.commit()

        print(f"✅ 테이블 생성 완료: {table_name} ({len(columns)} columns)")

    except Exception as e:
        print(f"❌ 실패: {name} → {e}")

cur.close()
conn.close()
