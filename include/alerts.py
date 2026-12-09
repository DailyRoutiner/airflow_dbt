import os
import requests
from requests.exceptions import RequestException


def notify_failure(context):
    exception = context.get("exception")
    task_id = context["ti"].task_id
    run_id = context["ti"].run_id
    dag_id = context["ti"].dag_id

    meg = f"[{task_id}] in DAG {dag_id} failed with error: {type(exception).__name__}"
    meg1 = f"Run ID: {run_id}"
    print(meg + "\n" + meg1)
    send_slack(meg + "\n" + meg1)

def send_slack(text):
    url = os.getenv("SLACK_WEBHOOK_URL")
    if not url:
        print("Slack URL이 설정되지 않았습니다.")
        return None

    try:
        resp = requests.post(url, json={"text": text}, timeout=10)

        if resp.status_code != 200:
            print(f"Slack 전송 실패: {resp.status_code}")

    except RequestException as e:
        print(f"Slack 전송 실패 : {type(e).__name__}")