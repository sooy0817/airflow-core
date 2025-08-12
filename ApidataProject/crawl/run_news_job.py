import sys
from crawl import crawl_articles
from categories import SUBCATEGORY_NAMES

sys.path.append('/opt/airflow/ApidataProject/crawl')

BASE_URL = "https://news.naver.com/breakingnews/section"

def crawl_articles_by_category(category_filter=None):
    from crawl import crawl_articles
    from categories import CATEGORY_CODES, SUBCATEGORY_NAMES

    crawled_data = {}

    for category, (main_code, subcodes) in CATEGORY_CODES.items():
        if category_filter and category != category_filter:
            continue

        all_articles = []
        for subcode in subcodes:
            url = f"{BASE_URL}/{main_code}/{subcode}"
            print(f"[{category.upper()}] {SUBCATEGORY_NAMES[subcode]} 크롤링 중: {url}")
            articles = crawl_articles(url)

            for article in articles:
                article["subcategory_code"] = subcode
                article["subcategory_name"] = SUBCATEGORY_NAMES[subcode]

            all_articles.extend(articles)

        crawled_data[category] = all_articles
    return crawled_data

def crawl_single_subcategory(main_code, subcode, category_key):
    url = f"{BASE_URL}/{main_code}/{subcode}"
    print(f"[{category_key}] {SUBCATEGORY_NAMES[subcode]} 크롤링 중: {url}")
    articles = crawl_articles(url)

    for article in articles:
        article["subcategory_code"] = subcode
        article["subcategory_name"] = SUBCATEGORY_NAMES[subcode]

    return articles

def save_articles_in_batches(table_name: str, articles: list, batch_size=100):
    from news_db import save_articles
    for i in range(0, len(articles), batch_size):
        batch = articles[i:i + batch_size]
        print(f"→ {table_name} : {i + 1} ~ {i + len(batch)} 저장 중")
        save_articles(table_name, batch)



if __name__ == "__main__":
    crawled = crawl_articles_by_category()
    for category, articles in crawled.items():
        save_articles_in_batches(category, articles)
