from src.archiver.storage import S3Storage


if __name__ == "__main__":
    storage = S3Storage()

    storage.upload_file(
        "data/fixture/catalogue.jsonl",
        "raw/catalogue/catalogue.jsonl",
    )
