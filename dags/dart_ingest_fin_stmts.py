import os
from pendulum import datetime, duration
from pathlib import Path
from airflow.sdk import task, dag
from airflow.sdk.exceptions import AirflowFailException
from airflow.sdk import Asset

from include.dart.collect import fetch_companies, fetch_fin_stmts
from include.dart.loader import load_to_volume, get_workspace_client, build_insert_sql, run_sql
from include.dart.corp_code import get_corp_code_list
from include.dart.client import DartClient


DATABRICKS_HOST_URI = os.environ.get("DATABRICKS_HOST_URI", "")
WAREHOUSE_ID = os.environ.get("WAREHOUSE_ID", None)
AIRFLOW_HOME = Path(os.environ.get("AIRFLOW_HOME", "/usr/local/airflow"))
DBT_PROJECT_PATH  = AIRFLOW_HOME / "include" / "dbt" / "dart"

BSNS_YEAR = '2025' 
REPRT_CODE = '11011' # 현재는 상수, 추후 Airflow Param을 사용하여 여러 보고서 형태 수집

@dag(
    schedule=None,
    start_date= datetime(2025, 11, 6),
    default_args={"retries" : 1, 
                  "retry_delay": duration(minutes=1)},
)
def dart_ingest_fin_stmts():

    @task()
    def extract_fin_stmts(ds=None):
        path = f"{AIRFLOW_HOME}/data/target_corps.csv"
        corp_codes = get_corp_code_list(path)
        dart = DartClient.from_conn()

        cfs = fetch_fin_stmts(dart, corp_codes, bsns_year=BSNS_YEAR, reprt_code=REPRT_CODE, fs_div="CFS")
        ofs = fetch_fin_stmts(dart, corp_codes, bsns_year=BSNS_YEAR, reprt_code=REPRT_CODE, fs_div="OFS")
        rows = cfs + ofs
        ws = get_workspace_client()
        return load_to_volume(ws, rows, 'fin_stmts', ds)

    @task(outlets=[Asset(name=f"databricks://{DATABRICKS_HOST_URI}/workspace/analytics_raw/raw_fin_stmts")])
    def load_fin_stmts(path:str, ds=None):
        if not WAREHOUSE_ID:    
                    raise AirflowFailException("WAREHOUSE_ID 환경변수가 없습니다. .env 확인하세요")
        ws = get_workspace_client()
        sql = build_insert_sql('fin_stmts', path, ds)
        print(sql)
        resp = run_sql(ws, WAREHOUSE_ID, sql)
        
        
    
    fin_stmt_path = extract_fin_stmts()
    load_fin_stmts(fin_stmt_path)

dart_ingest_fin_stmts()
