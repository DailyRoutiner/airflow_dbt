with source as (

    select *
    from {{ source("dart", "raw_disclosure") }}
),
renamed as (
    select
    corp_cls as corp_class,
    corp_code,
    corp_name, 
    flr_nm as filer_name,
    to_date(rcept_dt, 'yyyyMMdd') as receipt_date,
    rcept_no as receipt_no,
    trim(report_nm) as report_name,
    rm as remarks, 
    stock_code,
    _logical_date,
    _file_path
    from source
)
select *
from renamed