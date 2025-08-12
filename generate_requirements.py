# generate_requirements.py  (루트: airflow-core/)
import ast, sys, argparse
from pathlib import Path

PROJECT_ROOT = Path(__file__).parent

# 🔎 기본 후보 디렉토리들: dags + apidata(+여러 위치 가정)
DEFAULT_CANDIDATES = ["dags", "apidata", "apidataproject", "../apidata", "../apidataproject"]

# 표준라이브러리 필터(3.10+)
try:
    STDLIB = set(sys.stdlib_module_names)
except Exception:
    STDLIB = set()

MODULE_TO_PKG = {
    "bs4": "beautifulsoup4","cv2":"opencv-python","PIL":"Pillow","yaml":"PyYAML",
    "sklearn":"scikit-learn","dateutil":"python-dateutil","pymysql":"PyMySQL",
    "mysql":"mysqlclient","psycopg2":"psycopg2-binary","boto3":"boto3",
    "google":"google-api-python-client","selenium":"selenium","requests":"requests",
    "pandas":"pandas","numpy":"numpy","beautifulsoup4":"beautifulsoup4","lxml":"lxml",
    "tqdm":"tqdm","fastapi":"fastapi","uvicorn":"uvicorn","openpyxl":"openpyxl",
    "xlsxwriter":"XlsxWriter","pydantic":"pydantic","sqlalchemy":"SQLAlchemy",
    "redis":"redis","kafka":"kafka-python","sentry_sdk":"sentry-sdk",
}

PROVIDER_PREFIX = "airflow.providers."
PROVIDER_MAP = {
    "http":"apache-airflow-providers-http","slack":"apache-airflow-providers-slack",
    "postgres":"apache-airflow-providers-postgres","google":"apache-airflow-providers-google",
    "amazon":"apache-airflow-providers-amazon","mysql":"apache-airflow-providers-mysql",
    "cncf":"apache-airflow-providers-cncf-kubernetes","telegram":"apache-airflow-providers-telegram",
}

def is_std_or_builtin(mod:str)->bool:
    if mod in STDLIB: return True
    if mod in {"typing","dataclasses","pathlib","asyncio","json","re","os","sys",
               "subprocess","logging","time","datetime","hashlib","itertools",
               "functools","collections","heapq","math","random","base64","glob"}:
        return True
    return False

def top_level(name:str)->str:
    return name.split(".")[0]

def collect_from_file(p:Path):
    try:
        tree = ast.parse(p.read_text(encoding="utf-8", errors="ignore"))
    except SyntaxError:
        return set(), set()
    mods, provs = set(), set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                m = alias.name
                if m.startswith(PROVIDER_PREFIX): provs.add(m)
                else: mods.add(top_level(m))
        elif isinstance(node, ast.ImportFrom) and node.module:
            m = node.module
            if m.startswith(PROVIDER_PREFIX): provs.add(m)
            else: mods.add(top_level(m))
    return mods, provs

def module_to_pkg(mod:str):
    if is_std_or_builtin(mod): return None
    return MODULE_TO_PKG.get(mod, mod)

def provider_to_pkg(path:str):
    parts = path.split(".")
    try:
        i = parts.index("providers")
        key = parts[i+1]
        return PROVIDER_MAP.get(key)
    except Exception:
        return None

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dirs", nargs="*", help="스캔할 디렉토리 목록(루트 기준). 미지정 시 자동 탐색")
    args = ap.parse_args()

    # 스캔 대상 결정
    candidates = args.dirs if args.dirs else DEFAULT_CANDIDATES
    targets = []
    for c in candidates:
        p = (PROJECT_ROOT / c).resolve()
        if p.exists() and p.is_dir():
            targets.append(p)
    print("🔍 스캔 대상:", [str(t.relative_to(PROJECT_ROOT)) if PROJECT_ROOT in t.parents or t==PROJECT_ROOT else str(t) for t in targets])

    if not targets:
        print("❌ 스캔할 폴더가 없습니다. --dirs 로 직접 지정하세요. 예) --dirs dags ..\\apidataproject")
        sys.exit(1)

    modules, providers = set(), set()
    for base in targets:
        for py in base.rglob("*.py"):
            m, p = collect_from_file(py)
            modules |= m; providers |= p

    pkgs = set()
    for m in sorted(modules):
        pkg = module_to_pkg(m)
        if pkg: pkgs.add(pkg)
    for pr in sorted(providers):
        pkg = provider_to_pkg(pr)
        if pkg: pkgs.add(pkg)

    out = "\n".join(sorted(pkgs)) + ("\n" if pkgs else "")
    (PROJECT_ROOT / "requirements.txt").write_text(out, encoding="utf-8")
    print("✅ requirements.txt 생성 완료")
    print(out if out else "(비어 있음)")

if __name__ == "__main__":
    main()
