# airflow_dbt — DART 공시 데이터 파이프라인

금융감독원 **[OpenDART](https://opendart.fss.or.kr/)** 공시 API에서 데이터를 수집해 Databricks에 적재하고, **dbt로 분석용 데이터 모델을 구축**하는 프로젝트입니다.

Airflow가 수집(EL)을, dbt가 변환(T)을 담당하며 [Astronomer Cosmos](https://astronomer.github.io/astronomer-cosmos/)가 dbt 모델 1개를 Airflow Task 1개로 자동 변환합니다.

> 설치·설정, 설계 근거, 트러블슈팅은 **[docs/SETUP.md](docs/SETUP.md)** 를 참고하세요.

---

## 아키텍처

<!-- 원본: docs/architecture.mmd -->
```mermaid
flowchart TB
    subgraph DART["OpenDART API (금융감독원)"]
        A1["corpCode.xml<br/>고유번호"]
        A2["company.json<br/>기업개황"]
        A3["list.json<br/>공시검색"]
        A4["fnlttSinglAcntAll.json<br/>재무제표"]
    end

    subgraph AF["Astro Runtime · Airflow 3.3"]
        B1["dart_ingest_company · dart_ingest_fin_stmts<br/>dart_ingest_disclosures DAG<br/>include/dart/"]
        B2["dart_dbt DAG<br/>Cosmos + dbt_venv"]
        B1 -. "Asset" .-> B2
    end

    subgraph DBX["Databricks · Unity Catalog"]
        C1[("UC Volume<br/>dart_landing")]
        C2[("analytics_raw<br/>raw_*")]
        C3[("analytics<br/>stg → int → marts")]
    end

    DART -->|"HTTPS · crtfc_key"| B1
    B1 -->|"① Files API 업로드"| C1
    C1 -->|"② INSERT … REPLACE WHERE"| C2
    C2 --> B2
    B2 -->|"③ dbt run"| C3
```

| 단계 | 하는 일 | 담당 |
|---|---|---|
| ① 추출 | DART API 호출 → 응답 원본을 JSONL로 Volume에 업로드 | `include/dart/client.py` · `collect.py` · `loader.py` |
| ② 적재 | `INSERT INTO … REPLACE WHERE` 로 Volume 파일(`read_files`)을 데이터 단위(기업개황은 실행 날짜 `ds`, 재무제표는 연도·보고서, 공시검색은 접수일)로 raw 테이블에 교체 적재 | `include/dart/loader.py` |
| ③ 변환 | raw → staging → intermediate → marts | `include/dbt/` |

**원본 파일을 Volume에 남기는 이유** — 파싱 로직이 바뀌어도 API 재호출 없이 재처리할 수 있습니다. 일일 한도가 있는 API에서 중요한 안전장치입니다.

**적재 규칙: 같은 날짜는 덮어쓰고, 다른 날짜는 이력으로 쌓는다**

| 위치 | 경로 / 기준 | 역할 |
|---|---|---|
| Volume | `dart_landing/<테이블>/<ds>.jsonl` | 응답 원본 그대로 보존 (API 봉투 `status`·`message` 포함). 같은 `ds`로 재실행하면 같은 파일을 덮어씀 |
| raw 테이블 | `REPLACE WHERE _logical_date = DATE '<ds>'` | 필요한 컬럼만 골라 적재. 그 날짜의 행만 통째로 교체. 적재 메타데이터 컬럼 `_logical_date`(스냅샷 날짜) · `_file_path`(원본 파일 경로)를 함께 기록 |
| Volume (재무제표) | `dart_landing/fin_stmts/<bsns_year>/<reprt_code>.jsonl` | 재무제표는 실행 날짜가 아니라 **어느 연도·보고서의 데이터인지**가 단위. 같은 날 `11011`·`11012` 를 돌려도 파일이 겹치지 않음 |
| raw 테이블 (재무제표) | `REPLACE WHERE bsns_year = '<연도>' AND reprt_code = '<보고서>'` | 해당 보고서 행만 교체. `_logical_date` 는 삭제 기준이 아니라 언제 적재했는지 기록용 |
| Volume (공시검색) | `dart_landing/disclosure/<YYYYMMDD>.jsonl` | 공시 접수일(KST) 하루가 단위 |
| raw 테이블 (공시검색) | `REPLACE WHERE rcept_dt = '<YYYYMMDD>'` | 해당 접수일 행만 교체. 행의 고유 키는 `rcept_no`(접수번호)지만, 수집 범위가 하루라 교체 범위도 하루로 맞춤 |

> `COPY INTO` 는 이미 적재한 파일 경로를 다시 읽지 않고(`force` 를 켜면 중복 추가), append 전용이라 "같은 날짜 덮어쓰기" 를 할 수 없어 `REPLACE WHERE` 로 변경했습니다.
>
> 기업개황은 파일 이름의 날짜 · `REPLACE WHERE` 조건 · `_logical_date` 값이 모두 같은 DAG run 의 `ds` 하나에서 나옵니다. 실행 시각(`now()`)을 쓰면 재실행할 때 날짜가 달라져 멱등성이 깨집니다.
>
> 재무제표는 연도·보고서를 Airflow Param(`bsns_year`, `reprt_code`)으로 받습니다. 처음에는 Param만 바꾸고 삭제 기준은 `ds` 로 두었는데, 같은 날 `11011` → `11012` 를 실행하자 뒤 실행이 앞 실행의 파일과 행을 지웠습니다. 삭제 기준을 데이터 단위로 맞춰 해결했고, `build_insert_sql(..., replace_keys=...)` 를 생략하면 기존 `_logical_date` 기준이 그대로 쓰입니다.
>
> 공시검색은 매일 01:00 KST에 전날 하루치를 수집합니다. 이때 `ds` 는 UTC 날짜라 KST보다 하루 전으로 나오므로(12/08 01:00 KST = 12/07 16:00 UTC), `data_interval_start` 를 KST로 변환해 파일 이름 · 교체 기준 · `_logical_date` 에 씁니다.

**검증 결과 (2026-11-12, `dart_ingest` DAG(현 `dart_ingest_company`) · 대상 15개사)**

| 실험 | 예상 | 실제 결과 |
|---|---|---|
| ① 같은 날 Trigger 2번 | 오늘치 15건 | `num_inserted_rows` 15건 |
| ② `load_company` 만 Clear 후 재실행 | `num_inserted_rows` 15건 | `num_inserted_rows` 15건 |
| ③ 수집 태스크에서 일부러 에러 (잘못된 `corp_code` 1개) | 전체 태스크 실패, 재시도 1회 | 전체 태스크 실패, 재시도 1회 |
| `WAREHOUSE_ID` 누락 | 재시도 없이 즉시 실패 | `AirflowFailException` 메시지로 즉시 실패 |


## 구현 현황

| # | 단계 | 상태 |
|---|---|---|
| 1 | `requests` 추가 · DAG 경로 환경변수화 | ✅ |
| 2 | Airflow Connection `dart_api` 등록 | ✅ |
| 3 | `include/dart/client.py` — API 클라이언트 | ✅ (재시도는 client에서 _request 최대 3회 처리 — 7~10단계) |
| 4 | `corpCode.xml` 수집 → 대상 종목 목록 확보 | ✅  |
| 4.5 | **[CI 1차]** GitHub Actions — push마다 단위 테스트(pytest) 자동 실행 | ✅ (`.github/workflows/ci.yml` — 모든 브랜치 push + 수동 실행(`workflow_dispatch`)에서 `tests/dart` 실행. Python 은 운영 이미지와 같은 3.14. master 브랜치 보호: PR 필수 + 필수 체크 `test`. CI 에는 `data/`·Databricks 환경변수가 없어 통합 테스트는 skip) |
| 5 | `include/dart/loader.py` — Volume 업로드 + raw 적재 SQL | ✅ (`build_insert_sql` — `INSERT … REPLACE WHERE` + `read_files`. `schema =>` 로 컬럼·타입을 직접 지정해 0건(빈 파일)도 0행으로 적재. 테이블별 컬럼은 `TABLE_COLUMNS` 에 정의 — 새 소스는 한 줄 추가) |
| 5.5 | **[멱등성 1차]** 같은 날짜로 두 번 적재해도 행 수·내용이 같은지, 다른 날짜는 쌓이는지 확인 | ✅ (같은 날짜 반복 적재 → 15건 유지, 다른 날짜는 따로 쌓임: `_logical_date` 별 15건씩) |
| 6 | Databricks raw 테이블 DDL | ✅ (`raw_company` — 소스 컬럼 17개 + `_logical_date`·`_file_path`. `raw_fin_stmts` — 소스 컬럼 21개 + `_fs_div`(연결 CFS/별도 OFS)·`_logical_date`·`_file_path`. `raw_disclosure` — 소스 컬럼 9개 + `_logical_date`·`_file_path`) |
| 7~9 | 공시검색 / 기업개황 / 재무제표 수집 태스크 | ✅ (기업개황 · 재무제표 — 2025 사업보고서 CFS·OFS 적재. 대상 15개사 중 비상장 9개사는 API 미지원으로 0건 → `fetch_fin_stmts` 가 0건 회사를 `fs_div` 별로 로그 출력 · 공시검색 — 회사별 `list.json` 을 페이지 끝까지 조회해 접수일 단위로 적재, 2번 실행해도 건수 동일) |
| 9.5 | **[재무제표 Param 단위 적재]** `bsns_year`·`reprt_code` 를 상수 → Airflow Param 으로 전환. 덮어쓰기 기준(`REPLACE WHERE`)과 Volume 경로를 `ds` 가 아니라 연도·보고서 기준으로 변경해 Param 단위 backfill 가능하게 (같은 날 `11011`·`11012` 를 돌려도 서로 덮어쓰지 않을 것) | ✅ (`reprt_code` 는 `enum` 으로 11011~11014만 허용. Volume `fin_stmts/<연도>/<보고서>.jsonl` · `build_insert_sql` 에 `replace_keys` 추가. 같은 날 11011 2500행 · 11012 2461행 공존, 11012 재실행 후에도 행 수 그대로) |
| 10 | 수집 DAG 조립 + Asset(구 Dataset) 발행 | ✅ (수집 주기·입력값·멱등성 기준이 달라 소스별 DAG 로 분리: `dags/dart_ingest_company.py`(`extract_company` → `load_company`) · `dags/dart_ingest_fin_stmts.py`(`extract_fin_stmts` → `load_fin_stmts`, `raw_fin_stmts` Asset 발행) · `dags/dart_ingest_disclosures.py`(`extract_disclosure` → `load_disclosure`, 매일 01:00 KST, Asset 발행은 아직 없음). `load_company` 는 SQL·적재 건수 로그, `WAREHOUSE_ID` 없으면 즉시 실패. 성공 시 `outlets` 로 `databricks://<호스트>/workspace/analytics_raw/raw_company` Asset 이벤트 발행 — 호스트는 `.env` 의 `DATABRICKS_HOST_URI`) |
| 10.5 | **[실패 알림]** `on_failure_callback` + Slack 알림, 일부러 실패시켜 수신 확인 (3번과 연관) | ✅ (`include/alerts.py` 의 `notify_failure` 를 수집 DAG 3개의 `default_args` 에 연결, 재시도 후 최종 실패만 알림. URL 은 `.env` 의 `SLACK_WEBHOOK_URL`. 예외 메시지에는 API 키·웹훅 URL 이 섞일 수 있어 예외 종류만 전송. 공시검색 DAG 를 일부러 실패시켜 Slack 수신 확인) |
| 10.6 | **[멱등성 2차]** 같은 logical date로 DAG를 두 번 돌려 전후 결과 비교 | ✅ (같은 날 Trigger 2번 · Clear 재실행 후에도 `2026-11-12` 는 15건 그대로) |
| 11~15 | dbt 프로젝트 · staging · marts · 테스트 (실제 DART 데이터 대상) | 🚧 (`include/dbt/` — raw 테이블 3개를 source `dart` 로 등록, `profiles.yml` 로 Databricks 접속(`dbt debug` 통과, 비밀 값은 `env_var`). dbt 결과는 `analytics` 스키마 · **staging ✅**: `stg_company`·`stg_disclosure`·`stg_fin_stmts` 3개 + 테스트 20개 (`dbt build` PASS=23). 금액은 `try_cast` + 유실 검사 singular test · marts ⬜) |
| 15.5 | **[증분 모델]** `fct_disclosure` 를 incremental로 전환, late data 처리 기준 정의 | ⬜ |
| 15.6 | **[CI 2차]** GitHub Actions에서 `dbt build` + `dbt test` 실행 (CI 전용 스키마) | ⬜ |
| 16~17 | `dags/dart_dbt.py` + **backfill** (특정 기간 재처리 결과와 full-refresh 결과 비교) | ⬜ |


> dbt 구조(staging → intermediate → marts)와 테스트 작성은 Chinook 샘플 데이터로 먼저 연습한 뒤(#3), 실제 DART 프로젝트를 시작하면서 실습 프로젝트는 삭제했습니다. 코드는 Git 기록에 남아 있습니다.

---|---|---|
| 1 | source·staging 모델 | ✅ |
| 2 | intermediate 계층 + `country_region` seed | ✅ |
| 3 | staging·intermediate·seed 테스트 20개 이상 | ✅ |
| 4 | marts 모델 | ✅ (`dim_customer` · `dim_track` · `fct_invoice_line`, #3) |

---

## 수집 범위

| 항목 | 결정 | 근거 |
|---|---|---|
| 적재 방식 | Volume + `INSERT … REPLACE WHERE` | 원본 보존 + 같은 날짜 재실행 시 덮어쓰기(멱등) |
| 대상 종목 | 관심 종목 50~100개 | `target_corps.csv` 로 관리, 확장 용이 |
| 재무제표 기간 | 최근 1년 | 파이프라인 검증 우선 |

이 설정에서 **일일 API 호출은 약 500건 / 20,000건(2.5%)** 입니다.

| 호출 대상 | 건수 |
|---|---|
| `corpCode.xml` | 1 (주 1회면 충분) |
| `company.json` × 100종목 | 100 |
| `list.json` (일자 전체, 페이징 포함) | 5~10 |
| `fnlttSinglAcntAll.json` 100종목 × 4개 보고서 | 400 (분기 단위) |

---

## 모델 매핑

| OpenDART API | raw 테이블 | staging 모델 | 성격 |
|---|---|---|---|
| `corpCode.xml` (고유번호) | `raw_corp_code` | `stg_corp_code` | 전체 스냅샷 |
| `company.json` (기업개황) | `raw_company` | `stg_company` | 스냅샷 |
| `list.json` (공시검색) | `raw_disclosure` | `stg_disclosure` | 일자 증분 |
| `fnlttSinglAcntAll.json` (재무제표) | `raw_fin_stmts` | `stg_fin_stmts` | 연도·보고서 증분 |

```
staging/                        intermediate/                    marts/
  stg_corp_code  ──┐                                        dim_corp
  stg_company    ──┼──▶ int_disclosure_categorized  ──┬──▶  fct_disclosure
  stg_disclosure ──┤                                  │     fct_financial_statement
  stg_fin_stmts  ──┴──▶ int_fin_stmts_pivoted       ──┴──▶  mart_corp_financial_summary
```

> ⚠️ 모든 API가 **8자리 `corp_code`(DART 고유번호)** 를 요구합니다. 6자리 종목코드로는 조회되지 않으므로, `corpCode.xml` 수집이 다른 모든 수집의 선행 조건입니다.

---

## 프로젝트 구조

```
airflow_dbt/
├── Dockerfile                      # Astro Runtime 이미지 + dbt 전용 venv
├── requirements.txt                # Docker 이미지용 — Cosmos, Databricks provider, requests
├── requirements-dev.txt            # 로컬 .venv 용 — pytest 등 테스트에 필요한 것만 (Airflow 제외)
├── .env                            # Connection 정의 (Git 제외)
│
├── docs/
│   ├── architecture.mmd            # 아키텍처 다이어그램 원본
│   ├── SETUP.md                    # 설정 · 설계 노트 · 트러블슈팅
│   └── blog/                       # 블로그 소재 메모 (Git 제외)
│
├── dags/
│   ├── check_databricks_conn.py    # Databricks Connection 확인용
│   ├── dart_ingest_company.py      # 기업개황 수집 DAG (수집 → Volume → raw 적재, ds 기준)
│   ├── dart_ingest_fin_stmts.py    # 재무제표 수집 DAG (CFS·OFS, 연도·보고서는 Param, 연도·보고서 기준 적재)
│   ├── dart_ingest_disclosures.py  # 공시검색 수집 DAG (매일 01:00 KST, 접수일 기준 적재)
│   └── dart_dbt.py                 # 예정 — Cosmos DbtDag
│
├── include/
│   ├── alerts.py                   # 태스크 실패 시 Slack 알림 (수집 DAG 공용)
│   ├── dart/                       # ★ Python 수집 로직
│   │   ├── client.py               # OpenDART API 클라이언트 (재시도 포함)
│   │   ├── corp_code.py            # corpCode.xml 파싱 → 대상 종목 CSV
│   │   ├── collect.py              # 무엇을 수집할지 (기업개황·재무제표·공시검색)
│   │   ├── loader.py               # JSONL 변환 · Volume 업로드 · SQL 실행
│   │   ├── sql/                    # raw 테이블 DDL (raw_company.sql · raw_fin_stmts.sql · raw_disclosure.sql)
│   │   └── endpoints.py            # 예정 — 엔드포인트별 파라미터 정의
│   │
│   └── dbt/                        # ★ DART dbt 프로젝트 (Python 파일 금지)
│       ├── dbt_project.yml
│       ├── profiles.yml            # Databricks 접속 (토큰 등은 env_var 로 .env 에서 읽음)
│       ├── seeds/                  # 예정 — target_corps.csv (수집·dbt 공용)
│       ├── models/
│       │   ├── staging/            # _source.yml (raw 테이블 3개) · _stg_models.yml (테스트) · stg_*
│       │   ├── intermediate/
│       │   └── marts/
│       └── tests/                  # singular test (예: 금액 변환 유실 검사)
│
├── data/                           # Git 제외 · 이미지 빌드 때 컨테이너로 복사
│   ├── roles.csv                   # 관심 종목 corp_code + role (사람이 관리)
│   └── target_corps.csv            # corp_code.py 가 생성하는 대상 종목 (현재 수집이 읽는 파일)
│
└── tests/
    ├── dags/                       # DAG 무결성 테스트
    └── dart/                       # 수집 로직 단위 테스트 (*_integ* 는 실데이터 통합 테스트)
```

> **`include/dart/` 는 Python 수집 코드, `include/dbt/` 는 dbt 프로젝트입니다.** `include/dbt/` 아래에 Python 파일을 두면 dbt 실행 시 뒤섞입니다.
>
> 컨테이너 안에서 dbt 를 직접 실행할 때는 `DBT_LOG_PATH`·`DBT_TARGET_PATH` 를 `/tmp` 아래로 지정합니다. `include/` 는 호스트 폴더를 마운트한 것이라 컨테이너 사용자(astro, uid 50000)가 쓸 수 없기 때문입니다 → [SETUP.md](docs/SETUP.md)

**`target_corps.csv` 가 단일 소스** — 수집 로직과 dbt seed가 같은 파일을 참조하므로, 종목 추가/제거가 이 파일 수정 한 번으로 끝납니다.

> 현재는 `data/target_corps.csv` 에 있고, 컨테이너 안에서는 `$AIRFLOW_HOME/data/target_corps.csv` 로 읽습니다. `data/` 는 마운트가 아니라 이미지 빌드 때 복사되므로 **목록을 바꾸면 `astro dev restart` 가 필요**하고, Git 제외 대상이라 CI·배포 환경에는 없습니다. 11단계에서 `include/dbt/seeds/` 로 옮겨 이 문제를 함께 정리합니다.
