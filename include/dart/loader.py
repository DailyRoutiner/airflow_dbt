""" 
1. API 응답 행(list[dict]) -> JSONL으로 변환
2. JSONL을 Volume에 적재

- 적재 전략: delete 단위 = 파일 단위 항상 덮어씀
- 0건이여도 파일을 올려야 하는 이유는 수행했는데, 건너뛰면 이전 데이터가 남아있어 원천과 달라진다.

"""
import json
import io
from databricks.sdk.service.sql import StatementState

TABLE_COLUMNS = {
    "company": ["corp_code","corp_name","corp_name_eng","stock_name","stock_code",
             "ceo_nm","corp_cls","jurir_no","bizr_no","adres","hm_url","ir_url",
             "phn_no","fax_no","induty_code","est_dt","acc_mt"
            ],
    "fin_stmts" : ['rcept_no', 'reprt_code', 'bsns_year', 'corp_code', 'sj_div', 'sj_nm',
       'account_id', 'account_nm', 'account_detail', 'thstrm_nm',
       'thstrm_amount', 'thstrm_add_amount', 
       'frmtrm_nm', 'frmtrm_amount',  'frmtrm_q_nm', 'frmtrm_q_amount', 'frmtrm_add_amount',
       'bfefrmtrm_nm', 'bfefrmtrm_amount', 'ord', 'currency',  '_fs_div'
        ],
    "disclosure" : ["corp_cls",
        "corp_code", 
        "corp_name",
        "flr_nm",
        "rcept_dt",
        "rcept_no",
        "report_nm",
        "rm",
        "stock_code"
        ],
}

# Volume Root는 상수
VOLUME_ROOT = "/Volumes/workspace/analytics_raw/dart_landing"

def build_volume_path(table: str,  *parts: str) -> str:
    """ table은 확장자 없이 ('disclosure'), parts는 하위 폴더/파일명 """
    path = "/".join([VOLUME_ROOT, table, *parts])
    path += ".jsonl"
    return path

# 왜 필요한가?
def to_jsonl(rows: list[dict]) -> bytes:
    
    json_list = [json.dumps(row, ensure_ascii=False) for row in rows]
    
    json_bytes = "\n".join(json_list).encode("utf-8")

    return json_bytes

# 왜 필요한가?
def upload_to_volume(client, data:bytes, path:str, overwrite: bool = True):
    file = io.BytesIO(data)

    client.files.upload(file_path=path, contents=file, overwrite=overwrite)

# 왜 필요한가?
def get_workspace_client(conn_id: str = "databricks-db"):
    # 함수 안에서 import 
    from airflow.sdk import BaseHook    # 3 버전
    from databricks.sdk import WorkspaceClient

    conn = BaseHook.get_connection(conn_id)
    return WorkspaceClient(host=conn.host, token=conn.password)


def load_to_volume(client, rows:list[dict], table:str, *parts: str):
    """ rows -> JSONL -> Volume 업로드. 업로드한 경로를 반환"""
    path = build_volume_path(table, *parts) # 펼쳐서 넘겨?
    data = to_jsonl(rows)
    upload_to_volume(client, data, path)
    return path

def build_insert_sql(table: str, path:str, ds: str, replace_keys: dict | None = None) -> str:
    """ Volume JSONL 에서 Raw 테이블로 INSERT REPLACE WHERE 생성 """

    target_table = f"workspace.analytics_raw.raw_{table}"
    cols =TABLE_COLUMNS[table]

    if replace_keys is None:
        where = f"_logical_date = DATE '{ds}'"
    else:
        where = " AND ".join(f"{k} = '{v}'" for k, v in replace_keys.items())

    sql = f"""
        INSERT INTO {target_table}
        REPLACE WHERE {where}
        SELECT {", ".join(cols)}, DATE '{ds}', _metadata.file_path
        FROM read_files('{path}', schema => '{", ".join([f'{col} STRING' for col in cols])}', format => 'json')
    """

    return sql

def run_sql(client, warehouse_id: str, sql: str):
    """ SQL 실행, 실패 시 예외"""

    response = client.statement_execution.execute_statement(
        statement= sql,
        warehouse_id= warehouse_id,
        wait_timeout= "50s",
    )

    if response.status.state != StatementState.SUCCEEDED:
        error = response.status.error
        detail = error.message if error is not None else "메시지 없음"
        raise RuntimeError(f"Databricks Server Error: {response.status.state} {detail}")
    return response

