from apidata.apikey import SEOUL_OPEN_API_KEY

BASE_URL = f"http://openapi.seoul.go.kr:8088/{SEOUL_OPEN_API_KEY}/json"

sales_api_list = [
    {
        "name": "추정매출 - 서울시",
        "endpoint": f"{BASE_URL}/VwsmMegaSelngW/1/2/",
        "authKey": "",
        "authKeyType": "path",
        "apiName": "VwsmMegaSelngW"
    },
    {
        "name": "추정매출 - 자치구",
        "endpoint": f"{BASE_URL}/VwsmSignguSelngW/1/2/",
        "authKey": "",
        "authKeyType": "path",
        "apiName": "VwsmSignguSelngW"
    },
    {
        "name": "추정매출 - 상권배후지",
        "endpoint": f"{BASE_URL}/VwsmTrdhlSelngQq/1/2/",
        "authKey": "",
        "authKeyType": "path",
        "apiName": "VwsmTrdhlSelngQq"
    },
    {
        "name": "추정매출 - 상권",
        "endpoint": f"{BASE_URL}/VwsmTrdarSelngQq/1/2/",
        "authKey": "",
        "authKeyType": "path",
        "apiName": "VwsmTrdarSelngQq"
    },
    {
        "name": "추정매출 - 행정동",
        "endpoint": f"{BASE_URL}/VwsmAdstrdSelngW/1/2/",
        "authKey": "",
        "authKeyType": "path",
        "apiName": "VwsmAdstrdSelngW"
    }
]
