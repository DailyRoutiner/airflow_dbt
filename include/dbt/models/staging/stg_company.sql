with source as (
    select *
    from {{ source('dart', 'raw_company') }}
),
renamed as (
    select
        -- 식별자
        corp_code,
        corp_name,
        corp_name_eng as corp_name_en,
        nullif(stock_code, '') as stock_code,
        nullif(stock_name, '') as stock_name,
        corp_cls as corp_class,

        -- 등록 정보 (앞자리 0 이 의미 있는 번호라 문자열 유지)
        jurir_no as corporate_registration_no,
        bizr_no as business_registration_no,
        induty_code as industry_code,

        -- 회사 정보
        ceo_nm as ceo_name,
        to_date(est_dt, 'yyyyMMdd') as established_date,
        cast(acc_mt as int) as fiscal_year_end_month,

        -- 연락처 (빈 문자열은 null 로 통일)
        nullif(adres, '') as address,
        nullif(hm_url, '') as homepage_url,
        nullif(ir_url, '') as ir_url,
        nullif(phn_no, '') as phone_no,
        nullif(fax_no, '') as fax_no,

        -- 적재 메타데이터
        _logical_date,
        _file_path
    from source
)
select *
from renamed
