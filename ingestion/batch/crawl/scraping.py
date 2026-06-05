import json
from pathlib import Path

import requests
from bs4 import BeautifulSoup

BASE_URL = "https://books.toscrape.com/catalogue/page-{}.html"
list_books = []

for page in range(1, 51):

    url = BASE_URL.format(page)

    response = requests.get(url)
    soup = BeautifulSoup(response.text, "html.parser")
    all_li = soup.find_all("li", class_="col-xs-6 col-sm-4 col-md-3 col-lg-3")

    for li in all_li:
        href = li.find("a")["href"]
        list_books.append("https://books.toscrape.com/catalogue/" + href)

root_path = Path(__file__).resolve().parents[3]
bronze_dir = root_path / "data" / "bronze"
bronze_dir.mkdir(parents=True, exist_ok=True)

with open(bronze_dir / "list_books.json", "w") as f:
    json.dump(list_books, f, indent=4, ensure_ascii=False)



