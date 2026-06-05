import argparse
import shutil
import subprocess
from datetime import datetime
from pathlib import Path


def parse_args():
    parser = argparse.ArgumentParser(
        description="Crawl raw book URLs and detailed book info into Bronze partitioned data."
    )
    parser.add_argument(
        "--ingest-date",
        default=datetime.today().strftime("%Y-%m-%d"),
        help="Date partition for bronze output (YYYY-MM-DD).",
    )
    return parser.parse_args()


def run_script(script_path: Path) -> None:
    print(f"Running script: {script_path}")
    subprocess.run(["python", str(script_path)], check=True)


def move_bronze_files(root_path: Path, ingest_date: str) -> None:
    bronze_root = root_path / "data" / "bronze"
    partition_path = bronze_root / f"ingest_date={ingest_date}"
    partition_path.mkdir(parents=True, exist_ok=True)

    for filename in ["list_books.json", "info_book.json"]:
        source = bronze_root / filename
        destination = partition_path / filename

        if source.exists():
            print(f"Moving {source} -> {destination}")
            shutil.move(str(source), str(destination))
            continue

        if destination.exists():
            print(f"Already present in partition: {destination}")
            continue

        raise FileNotFoundError(f"Expected bronze file not found: {source}")


def main():
    args = parse_args()
    root_path = Path(__file__).resolve().parents[3]

    print(f"Using ingest date: {args.ingest_date}")
    print(f"Project root: {root_path}")

    run_script(root_path / "ingestion" / "batch" / "crawl" / "scraping.py")
    run_script(root_path / "ingestion" / "batch" / "crawl" / "get_info_book.py")
    move_bronze_files(root_path, args.ingest_date)

    print("Bronze crawl completed successfully.")


if __name__ == "__main__":
    main()
