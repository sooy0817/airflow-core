import requests
import json
import pprint

def send_slack_alert(context):
    dag_id = context.get('dag').dag_id
    task_id = context.get('task_instance').task_id
    execution_date = context.get('execution_date')
    exception = context.get('exception')

    pprint.pprint(context)

    message = f"""
*Airflow Task 실패 알림*
*DAG*: `{dag_id}`
*Task*: `{task_id}`
*실행 시간*: `{execution_date}`
*에러 내용*: `{exception}`
"""
    webhook_url = "https://hooks.slack.com/services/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"

    payload = {
        "text": "*DAG 실패 알림*",
        "username": "airflow-bot",
        "icon_emoji": ":warning:",
        "attachments": [
            {
                "color": "#ff0000",
                "fields": [
                    {"title": "DAG", "value": dag_id, "short": True},
                    {"title": "Task", "value": task_id, "short": True},
                    {"title": "에러", "value": str(exception)[:300], "short": False}
                ]
            }
        ]
    }

    try:
        response = requests.post(webhook_url, data=json.dumps(payload),
                                 headers={'Content-Type': 'application/json'})
        response.raise_for_status()
    except Exception as e:
        print("Slack 알림 실패:", e)
