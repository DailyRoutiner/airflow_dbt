create table if not exists workspace.analytics_raw.raw_disclosure  (
    corp_cls string, 
    corp_code string, 
    corp_name string, 
    flr_nm string, 
    rcept_dt string not null, 
    rcept_no string not null, 
    report_nm string, 
    rm string, 
    stock_code string, 
    _logical_date date not null,
	_file_path string
)
