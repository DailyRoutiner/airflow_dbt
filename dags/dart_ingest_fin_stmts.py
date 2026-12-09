import os
from pendulum import datetime, duration
from pathlib import Path
from airflow.sdk import task, dag, Param
from airflow.sdk.exceptions import AirflowFailException
from airflow.sdk import Asset

from include.dart.collect import  fetch_fin_stmts
from include.dart.loader import load_to_volume, get_workspace_client, build_insert_sql, run_sql
from include.dart.corp_code import get_corp_code_list
from include.dart.client import DartClient
from include.alerts import notify_failure


DATABRICKS_HOST_URI = os.environ.get("DATABRICKS_HOST_URI", "")
WAREHOUSE_ID = os.environ.get("WAREHOUSE_ID", None)
AIRFLOW_HOME = Path(os.environ.get("AIRFLOW_HOME", "/usr/local/airflow"))

@dag(
    schedule=None,
    start_date= datetime(2025, 11, 6),
    default_args={"retries" : 1, 
                  "retry_delay": duration(minutes=1),
                  "on_failure_callback": notify_failure,
                  },
    params={"bsns_year": Param(2025, type="integer"), 
            "reprt_code": Param("11011", enum=["11011", "11012","11013","11014"])}
)
def dart_ingest_fin_stmts():

    @task()
    def extract_fin_stmts(ds=None, params=None):    # param에 taskflow context를 넣어줌
        bsns_year = str(params["bsns_year"])
        reprt_code = params["reprt_code"]
        print(f"bsns_year={bsns_year}, reprt_code={reprt_code}")
        path = f"{AIRFLOW_HOME}/data/target_corps.csv"
        corp_codes = get_corp_code_list(path)
        dart = DartClient.from_conn()

        cfs = fetch_fin_stmts(dart, corp_codes, bsns_year=bsns_year, reprt_code=reprt_code, fs_div="CFS")
        ofs = fetch_fin_stmts(dart, corp_codes, bsns_year=bsns_year, reprt_code=reprt_code, fs_div="OFS")
        rows = cfs + ofs
        ws = get_workspace_client()
        # ds가 아닌 연도, 보고서 기준으로 
        return load_to_volume(ws, rows, 'fin_stmts', bsns_year, reprt_code)

    @task(outlets=[Asset(name=f"databricks://{DATABRICKS_HOST_URI}/workspace/analytics_raw/raw_fin_stmts")])
    def load_fin_stmts(path:str, ds=None, params=None):
        bsns_year = str(params["bsns_year"])
        reprt_code = params["reprt_code"]
        if not WAREHOUSE_ID:    
                    raise AirflowFailException("WAREHOUSE_ID 환경변수가 없습니다. .env 확인하세요")
        ws = get_workspace_client()
        sql = build_insert_sql('fin_stmts', path, ds, replace_keys={"bsns_year":bsns_year, "reprt_code":reprt_code})   # 연도, 보고서 파라미터로 보내기
        print(sql)
        resp = run_sql(ws, WAREHOUSE_ID, sql)
        
        
    
    fin_stmt_path = extract_fin_stmts()
    load_fin_stmts(fin_stmt_path)

dart_ingest_fin_stmts()
