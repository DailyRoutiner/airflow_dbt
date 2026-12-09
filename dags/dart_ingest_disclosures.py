from pathlib import Path
import os
from pendulum import datetime, timezone
from airflow.sdk import dag, task
from airflow.sdk import CronDataIntervalTimetable
from airflow.sdk.exceptions import AirflowFailException

from include.dart.corp_code import get_corp_code_list
from include.dart.client import DartClient
from include.dart.collect import fetch_disclosures
from include.dart.loader import get_workspace_client, load_to_volume, build_insert_sql, run_sql
from include.alerts import notify_failure

KST = timezone("Asia/Seoul")
WAREHOUSE_ID = os.environ.get("WAREHOUSE_ID", None)
AIRFLOW_HOME = Path(os.environ.get("AIRFLOW_HOME", "/usr/local/airflow"))

@dag(
    schedule= CronDataIntervalTimetable("0 1 * * *", timezone=KST),
    start_date= datetime(2026, 12, 1, tz=KST),
    default_args={"retries" : 2, 
                  "on_failure_callback": notify_failure
                  },
)
def dart_ingest_disclosures():


    @task()
    def extract_disclosure(data_interval_start=None):
        start_kst = data_interval_start.in_timezone(KST)
        bgn_de = start_kst.strftime("%Y%m%d")

        path = AIRFLOW_HOME / "data" / "target_corps.csv"
        corp_codes = get_corp_code_list(path)

        client = DartClient.from_conn()
        rows = fetch_disclosures(client, corp_codes, bgn_de, end_de=bgn_de)

        print(len(rows)) # check Rows count
        databrickc_ws = get_workspace_client()
        return load_to_volume(databrickc_ws, rows, 'disclosure', bgn_de)

    @task()
    def load_disclosure(path, ds=None, data_interval_start=None):
        start_kst = data_interval_start.in_timezone(KST)
        ds_kst = start_kst.strftime("%Y-%m-%d")
        bgn_de = start_kst.strftime("%Y%m%d")

        if not WAREHOUSE_ID:
            raise AirflowFailException("WAREHOUSE_ID 환경변수가 없습니다. .env 확인하세요")
        ws = get_workspace_client()
        sql = build_insert_sql('disclosure', path, ds_kst, replace_keys={"rcept_dt":bgn_de})
        print(sql)
        response = run_sql(ws, WAREHOUSE_ID, sql)
        print(response)


    disclosure_path = extract_disclosure()
    load_disclosure(disclosure_path)

dart_ingest_disclosures()