import os
import json
import boto3


class S3Storage:
    def __init__(self):
        endpoint = os.environ["S3_ENDPOINT"]
        self.bucket = os.environ["S3_BUCKET"]
        self.s3 = boto3.client("s3", endpoint_url=endpoint)

    def write_jsonl(self, key: str, records: list[dict]) -> None:
        body = "\n".join(
            json.dumps(record, ensure_ascii=False)
            for record in records
        ) + "\n"

        content = body.encode("utf-8")

        self.s3.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=content,
            ContentType="application/x-ndjson",
        )

    def upload_file(self, local_path: str, key: str) -> None:
        self.s3.upload_file(
            Filename=local_path,
            Bucket=self.bucket,
            Key=key,
        )
