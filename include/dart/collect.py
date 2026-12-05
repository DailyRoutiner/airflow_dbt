"""
    무엇을 수집할지(공시검색, 기업개황, 재무제표)
"""

def fetch_companies(client, corp_codes:list[str]) -> list[dict]:

    companies = []
    for corp_code in corp_codes:
        corp_dict = client.get_dict("company.json", corp_code=corp_code)
        if corp_dict is not None:
            companies.append(corp_dict)

    return companies

def fetch_fin_stmts(client, corp_codes:list[str],
                    bsns_year:str , reprt_code:str, fs_div:str) -> list[dict]:
    fnl_list = []
    zero_fnl = []

    for corp_code in corp_codes:
        fnl = client.get_json("fnlttSinglAcntAll.json", corp_code=corp_code, bsns_year=bsns_year, reprt_code=reprt_code, fs_div=fs_div)

        # 회사에 대한 재무제표 0건 조회
        if not fnl:
            zero_fnl.append(corp_code)

        for acnt in fnl:
            acnt['_fs_div'] = fs_div
        fnl_list.extend(fnl)

    if zero_fnl:
        # log 남기기 Airflow 확인
        print(f"[fin_stmts {fs_div}] 재무제표 없음 {len(zero_fnl)} / {len(corp_codes)} {zero_fnl}")

    return fnl_list

def fetch_disclosures(client, corp_codes:list[str], bgn_de:str, end_de:str) -> list[dict]:
    disclosures_list = []

    for corp_code in corp_codes:
        rows = client.get_all_page('list.json', corp_code=corp_code, bgn_de=bgn_de, end_de=end_de )

        disclosures_list.extend(rows)

    return disclosures_list
