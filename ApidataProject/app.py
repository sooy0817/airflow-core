from flask import Flask, request, jsonify
import requests
import pandas as pd
import psycopg2
import re
import json
import os
from datetime import datetime


app = Flask(__name__)

headers = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)',
    'Accept': 'application/json, text/plain, */*',
    'Accept-Encoding': 'gzip, deflate, br',
    'Accept-Language': 'ko-KR,ko;q=0.9',
    'Connection': 'keep-alive',
    'Host': 'apis.data.go.kr'  # 꼭 추가
}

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

# INSERT SQL 생성
def generate_insert_sql(table_name, columns):
    placeholders = ', '.join(['%s'] * len(columns))
    quoted_cols = ', '.join([f'"{col}"' for col in columns])
    return f'INSERT INTO {table_name} ({quoted_cols}) VALUES ({placeholders})'

# resource_url에서 뒤에 /숫자/숫자 제거
def clean_url(url):
    return re.sub(r'/\d+/\d+$', '', url)

@app.route('/run-job', methods=['POST'])
def run_job():
    data = request.json
    api_name = data.get('apiName')
    resource_url = clean_url(data.get('resourceUrl'))
    table_name = "db_" + re.sub(r'\s+', '_', api_name).lower()

    start_page = int(data.get('startPage', 1))
    end_page = int(data.get('endPage', 1))
    api_id = data.get('apiId')

    print(f"\n🟢 Job 실행 요청: {api_name} ({start_page} ~ {end_page})")
    print(f"📂 테이블명: {table_name}")
    print(f"🌐 base URL: {resource_url}")

    total_inserted = 0

    for page in range(start_page, end_page + 1):
        url = f"{resource_url}/{page}/{page + 1}"
        print(f"📡 요청 URL (page {page}): {url}")

        try:
            response = requests.get(url, headers=headers, timeout=10)
            response.raise_for_status()
            content = response.content.decode('utf-8')

            json_data = json.loads(content)
            top_key = next(iter(json_data))
            rows = json_data[top_key].get('row', [])

            if not rows:
                print("⚠️ row 없음 - 건너뜀")
                continue

            df = pd.DataFrame(rows)
            df.columns = [normalize_column_name(col) for col in df.columns]
            column_list = list(df.columns)

            insert_sql = generate_insert_sql(table_name, column_list)
            for _, row in df.iterrows():
                values = [str(row[col]) for col in column_list]
                cur.execute(insert_sql, values)
                total_inserted += 1

            conn.commit()

        except Exception as e:
            conn.rollback()
            print(f"❌ 에러 (page {page}):", e)

    print(f"\n✅ 총 {total_inserted}건 저장 완료")

    # start_page, end_page 증가
    try:
        new_start = end_page + 1
        new_end = new_start + (end_page - start_page)
        cur.execute(
            "UPDATE api_settings SET start_page = %s, end_page = %s WHERE id = %s",
            (new_start, new_end, api_id)
        )
        conn.commit()
        print(f"📌 api_settings 업데이트 완료: start={new_start}, end={new_end}")
    except Exception as e:
        conn.rollback()
        print("❌ start/end 업데이트 실패:", e)

    return jsonify({"message": f"{total_inserted}건 저장 완료", "updatedPages": [new_start, new_end]})



def normalize_column_name(name):
    return re.sub(r'[^a-zA-Z0-9_]', '_', name).lower()

def generate_insert_sql(table_name, columns):
    placeholders = ', '.join(['%s'] * len(columns))
    quoted_cols = ', '.join([f'"{col}"' for col in columns])
    return f'INSERT INTO {table_name} ({quoted_cols}) VALUES ({placeholders})'



@app.route('/run-job-16', methods=['POST'])
def run_job_16():
    data = request.json
    api_name = data.get("apiName")
    resource_url = data.get("resourceUrl")
    api_id = data.get("apiId")
    # deal_ymd = datetime.now().strftime("%Y%m")
    deal_ymd = 202403
    table_name = "db_" + re.sub(r'\s+', '_', api_name).lower()

    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
    csv_path = os.path.join(BASE_DIR, "data", "only_code.csv")
    df_codes = pd.read_csv(csv_path)

    codes = df_codes["법정동코드"].dropna().astype(str).tolist()

    total_inserted = 0

    for code in codes:
        url = f"{resource_url}&LAWD_CD={code}&DEAL_YMD={deal_ymd}"
        print(f"📡 요청 URL: {url}")

        try:
            response = requests.get(url, headers=headers, timeout=10)
            response.raise_for_status()
            content = response.content.decode("utf-8")

            json_data = json.loads(content)
            top_key = next(iter(json_data))
            rows = json_data[top_key].get("row", [])

            if not rows:
                print(f"row 없음 - {code} 건너뜀")
                continue

            df = pd.DataFrame(rows)
            df.columns = [normalize_column_name(col) for col in df.columns]
            column_list = list(df.columns)

            insert_sql = generate_insert_sql(table_name, column_list)
            for _, row in df.iterrows():
                values = [str(row[col]) for col in column_list]
                cur.execute(insert_sql, values)
                total_inserted += 1

            conn.commit()

        except Exception as e:
            conn.rollback()
            print(f"❌ 에러 ({code}):", e)

    print(f"\n✅ 총 {total_inserted}건 저장 완료")
    return jsonify({"message": f"{total_inserted}건 저장 완료", "deal_ymd": deal_ymd})


if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)
