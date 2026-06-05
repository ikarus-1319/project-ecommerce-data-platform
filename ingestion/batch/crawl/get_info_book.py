import json
from pathlib import Path

import requests
from bs4 import BeautifulSoup
from tqdm import tqdm

project_root = Path(__file__).resolve().parents[3]
bronze_dir = project_root / "data" / "bronze"
bronze_dir.mkdir(parents=True, exist_ok=True)

RATING_MAP = {
    "One": 1,
    "Two": 2,
    "Three": 3,
    "Four": 4,
    "Five": 5
}

with open(bronze_dir / "list_books.json", "r") as f:
    book_urls = json.load(f)

all_books = {}
failed_urls = []

for url in tqdm(book_urls, desc="Processing books"):

    try:
        response = requests.get(url, timeout=10)
        response.raise_for_status()

        soup = BeautifulSoup(response.text, "html.parser")

        # Category
        breadcrumb = soup.find("ul", class_="breadcrumb")
        category = breadcrumb.find_all("li")[2].text.strip()

        # Main info
        product_main = soup.find("div", class_="product_main")

        name = product_main.find("h1").text.strip()

        rating_class = product_main.find(
            "p", class_="star-rating"
        )["class"][1]

        rating = RATING_MAP[rating_class]

        # Description
        description = (
            soup.find("article", class_="product_page")
            .find_all("p")[3]
            .text.strip()
        )

        # Product table
        table = soup.find("table", class_="table table-striped")

        product_info = {
            row.find("th").text.strip(): row.find("td").text.strip()
            for row in table.find_all("tr")
        }

        upc = product_info["UPC"]

        all_books[upc] = {
            "name": name,
            "category": category,
            "rating": rating,
            "description": description,
            "product_type": product_info["Product Type"],
            "price_excl_tax": product_info["Price (excl. tax)"],
            "price_incl_tax": product_info["Price (incl. tax)"],
            "tax": product_info["Tax"],
            "availability": product_info["Availability"],
            "number_of_reviews": product_info["Number of reviews"]
        }

    except Exception as e:
        tqdm.write(f"[ERROR] {url}")
        tqdm.write(f"Reason: {e}")

        failed_urls.append(url)

with open(bronze_dir / "info_book.json", "w", encoding="utf-8") as f:
    json.dump(all_books, f, indent=4, ensure_ascii=False)

print(f"\nSuccess: {len(all_books)} books")
print(f"Failed: {len(failed_urls)} books")