with source as (
    select *
    from {{ source('dart', 'raw_fin_stmts') }}
),
renamed as (
    select
        -- 식별자
        rcept_no as receipt_no,
        corp_code,
        cast(bsns_year as int) as business_year,
        reprt_code as report_code,
        _fs_div as fs_div,

        -- 재무제표 구분
        sj_div as statement_div,
        trim(sj_nm) as statement_name,

        -- 계정
        account_id,
        regexp_replace(account_nm, '\\s+', '') as account_name,
        nullif(trim(account_detail), '-') as account_detail,
        cast(ord as int) as sort_order,

        -- 당기
        trim(thstrm_nm) as current_term_name,
        try_cast(thstrm_amount as bigint) as current_amount,
        try_cast(thstrm_add_amount as bigint) as current_cumulative_amount,

        -- 전기
        trim(frmtrm_nm) as prior_term_name,
        try_cast(frmtrm_amount as bigint) as prior_amount,
        trim(frmtrm_q_nm) as prior_quarter_term_name,
        try_cast(frmtrm_q_amount as bigint) as prior_quarter_amount,
        try_cast(frmtrm_add_amount as bigint) as prior_cumulative_amount,

        -- 전전기
        trim(bfefrmtrm_nm) as before_prior_term_name,
        try_cast(bfefrmtrm_amount as bigint) as before_prior_amount,

        currency,

        -- 적재 메타데이터
        _logical_date,
        _file_path
    from source
)
select *
from renamed