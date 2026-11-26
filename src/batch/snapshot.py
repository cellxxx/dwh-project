import os

import boto3


def create_snapshot() -> dict[str, list[str]]:
    bucket = os.environ["S3_BUCKET"]

    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
    )

    paginator = s3.get_paginator("list_objects_v2")

    prefixes = {
        "events": "raw/events/",
        "profiles": "raw/profile_changes/",
        "catalogue": "raw/catalogue/",
    }

    snapshot = {}

    for name, prefix in prefixes.items():
        paths = []

        for page in paginator.paginate(
            Bucket=bucket,
            Prefix=prefix,
        ):
            for obj in page.get("Contents", []):
                key = obj["Key"]

                if key.endswith(".jsonl"):
                    paths.append(
                        f"s3a://{bucket}/{key}"
                    )

        if not paths:
            raise ValueError(f"No input files for {name}")

        snapshot[name] = sorted(paths)

    return snapshot
