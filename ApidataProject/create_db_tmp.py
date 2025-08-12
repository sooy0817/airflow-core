import requests
import pandas as pd
import psycopg2
import re
import json

# PostgreSQL 연결
conn = psycopg2.connect(
    host="localhost",
    port=5433,
    dbname="postgres",
    user="postgres",
    password="@datasolution"
)
cur = conn.cursor()

# 컬럼명 정규화
def normalize_column_name(name):
    return re.sub(r'[^a-zA-Z0-9_]', '_', name).lower()

# CREATE TABLE SQL 생성 함수
def generate_create_table_sql(table_name, columns):
    column_defs = [f'"{col}" TEXT' for col in columns]
    columns_sql = ",\n    ".join(column_defs)
    sql = f'CREATE TABLE IF NOT EXISTS "{table_name}" (\n    {columns_sql}\n);'
    return sql

# API 목록 불러오기
api_settings = requests.get("http://localhost:8080/api/settings").json()

# 각 API별 실행
for api in api_settings:
    api_name = api.get("name")
    endpoint = api.get("apiUrl") or api.get("endpoint")
    auth_key = api.get("authKey")
    auth_type = api.get("authKeyType", "").lower()
    table_name = api.get("apiName")


    connector = "&" if "?" in endpoint else "?"
    final_url = f"{endpoint}{connector}{auth_key}" if auth_type != "path" else endpoint

    print(f"\n[테이블 생성 시도] {api_name} → {final_url}")

    try:
        response = requests.get(final_url, timeout=10)
        try:
            json_data = json.loads(response.content.decode('utf-8'))
        except UnicodeDecodeError:
            json_data = json.loads(response.content.decode('euc-kr'))

        top_key = next(iter(json_data))
        rows = json_data[top_key].get("row", [])
        if not rows:
            print("row 데이터 없음 - 건너뜀")
            continue

        df = pd.DataFrame(rows)
        df.columns = [normalize_column_name(col) for col in df.columns]
        column_list = list(df.columns)

        table_name = "db_"+ re.sub(r'\s+', '_', table_name).lower()
        print(table_name)
        create_sql = generate_create_table_sql(table_name, column_list)

        cur.execute(create_sql)
        conn.commit()

        # print(f"빈 테이블 생성 완료: {table_name} ({len(column_list)} columns)")

    except Exception as e:
        print(f" 실패: {api_name} → {e}")

cur.close()
conn.close()
