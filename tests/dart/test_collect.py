from unittest.mock import MagicMock, call

from include.dart.collect import fetch_companies, fetch_fin_stmts, fetch_disclosures

def test_fetch_companies():
    #준비
    client = MagicMock()
    corp_codes = ["00126380", "00164779", "01695300"]
    client.get_dict.side_effect = [{'corp_code': '00126380', 'corp_name': '삼성전자'}, None, { 'corp_code': '01695300', 'corp_name': '하이닉스'}]

    # 실행
    result = fetch_companies(client, corp_codes)

    # 확인
    assert len(result) == 2
    assert client.get_dict.call_count == 3
    assert client.get_dict.call_args_list[1] == call("company.json", corp_code="00164779")

    assert [r["corp_code"] for r in result] == ["00126380", "01695300"]

def test_fetch_fin_stmts(capsys):
    #준비
    client = MagicMock()
    corp_codes = ["00266961", "00164779", "01695300"]
    client.get_json.side_effect = [
        [{'corp_code': '00266961', 'account_nm': '매출액'},
         {'corp_code': '00266961', 'account_nm': '영업이익'}],
        [],
        [{'corp_code': '01695300', 'account_nm': '매출액'},
         {'corp_code': '01695300', 'account_nm': '영업이익'}]
        ]
    bsns_year = '2025'
    reprt_code = '11011'
    fs_div = "OFS"

    # 실행
    result = fetch_fin_stmts(client, corp_codes, bsns_year, reprt_code, fs_div)

    captured = capsys.readouterr()
    out = captured.out

    # 확인
    assert len(result) == 4
    assert client.get_json.call_count == 3
    assert client.get_json.call_args_list[0] == call("fnlttSinglAcntAll.json", corp_code="00266961", bsns_year= "2025" , reprt_code= "11011", fs_div="OFS")
    assert all( r["_fs_div"] == fs_div for r in result )

    assert "OFS" in out
    assert "1 / 3" in out
    assert "00164779" in out    # 빈 회사 
    assert "00266961" not in out  # 데이터 있는 회사는 없어야 함.
    # assert captured.out == ""
    
def test_fetch_disclosures():
    client = MagicMock()
    corp_codes = ["00266961", "00164779", "01695300"]
    bgn_de='20260101'
    end_de='20260331'

    client.get_all_page.side_effect = [
        [{"corp_code":"00266961" }],
        [],
        [{"corp_code":"01695300" }]
    ]

    # Act
    result = fetch_disclosures(client, corp_codes, bgn_de, end_de)

    # Assert
    assert len(result) == 2
    # 파라미터도 정확히 넣었는지 확인
    assert client.get_all_page.call_count == 3
    assert [r["corp_code"] for r in result] == ["00266961", "01695300"]
    assert client.get_all_page.call_args_list[0] == call("list.json", corp_code="00266961", bgn_de=bgn_de, end_de=end_de)




