from selenium import webdriver
from selenium.webdriver.common.by import By
from bs4 import BeautifulSoup
import time


def crawl_articles(news_link):
    options = webdriver.ChromeOptions()
    options.add_argument('--headless')
    options.add_argument('--no-sandbox')
    options.add_argument('--disable-dev-shm-usage')


    # driver = webdriver.Chrome(executable_path='/usr/bin/chromedriver', options=options)
    driver = webdriver.Chrome(options=options)

    try:
        driver.get(news_link)
        time.sleep(2)

        # 더보기 버튼 클릭 반복
        max_clicks = 20
        click_count = 0
        while click_count < max_clicks:
            try:
                more_btn = driver.find_element(By.CSS_SELECTOR, 'a._CONTENT_LIST_LOAD_MORE_BUTTON')
                driver.execute_script("arguments[0].click();", more_btn)
                time.sleep(1.5)
                click_count += 1
            except:
                break

        # 기사 링크 수집
        soup = BeautifulSoup(driver.page_source, 'html.parser')
        link_tags = soup.select('a.sa_text_title')
        article_links = [a['href'] for a in link_tags if a.get('href')]
        print(f"총 기사 수: {len(article_links)}")

        results = []

        for url in article_links:
            driver.get(url)
            time.sleep(1.5)
            soup = BeautifulSoup(driver.page_source, 'html.parser')

            press = soup.select_one('img.media_end_head_top_logo_img')
            press_name = press['alt'] if press and 'alt' in press.attrs else None

            title_tag = soup.select_one('h2#title_area span')
            title = title_tag.text.strip() if title_tag else None

            created_tag = soup.select_one('span._ARTICLE_DATE_TIME')
            created_at = created_tag['data-date-time'] if created_tag and 'data-date-time' in created_tag.attrs else None

            modified_tag = soup.select_one('span._ARTICLE_MODIFY_DATE_TIME')
            modified_at = modified_tag['data-modify-date-time'] if modified_tag and 'data-modify-date-time' in modified_tag.attrs else None

            summary_tag = soup.select_one('strong.media_end_summary')
            summary = summary_tag.get_text(separator="\n", strip=True) if summary_tag else None

            tot_article = soup.select_one('article#dic_area')
            if not tot_article:
                continue

            if summary_tag:
                summary_tag.decompose()

            for tag in tot_article.select('span, div, em, img, br'):
                tag.decompose()

            content = tot_article.get_text(separator="\n", strip=True)

            results.append({
                'url': url,
                'press': press_name,
                'title': title,
                'summary': summary,
                'content': content,
                'modified': modified_at,
                'created': created_at,
            })

        return results

    finally:
        driver.quit()
