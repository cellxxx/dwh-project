"""Infrastructure smoke test only. No cinema events or business tables are created."""
import os
import uuid
from urllib.request import urlopen

import boto3
import clickhouse_connect
from botocore.config import Config
from confluent_kafka.admin import AdminClient
from pyspark.sql import SparkSession


def main():
    topics = AdminClient({'bootstrap.servers': os.environ['KAFKA_BOOTSTRAP_SERVERS']}).list_topics(timeout=15).topics
    for name in ('cinema.events', 'cinema.profile_changes'):
        assert name in topics and topics[name].error is None, name
        assert len(topics[name].partitions) == 3, name
    print('OK Kafka: both topics, 3 partitions each', flush=True)

    with clickhouse_connect.get_client(host=os.environ['CLICKHOUSE_HOST'], port=int(os.environ['CLICKHOUSE_PORT']), username=os.environ['CLICKHOUSE_USER'], password=os.environ['CLICKHOUSE_PASSWORD'], database=os.environ['CLICKHOUSE_DB']) as ch:
        print('OK ClickHouse:', ch.query('SELECT version()').result_rows, flush=True)
        assert ch.query("SELECT count() FROM system.table_engines WHERE name = 'Kafka'").result_rows[0][0] == 1
    print('OK ClickHouse Kafka Engine available', flush=True)

    endpoint = os.environ['S3_ENDPOINT']
    bucket = os.environ['S3_BUCKET']
    with urlopen(endpoint + '/minio/health/live', timeout=10) as response:
        assert response.status == 200
    s3 = boto3.client('s3', endpoint_url=endpoint, config=Config(signature_version='s3v4', s3={'addressing_style': 'path'}))
    if bucket not in {b['Name'] for b in s3.list_buckets()['Buckets']}:
        s3.create_bucket(Bucket=bucket)
    print('OK S3 bucket:', bucket, flush=True)

    prefix = '_infra_smoke/' + uuid.uuid4().hex
    uri = f's3a://{bucket}/{prefix}'
    spark = None
    try:
        spark = (SparkSession.builder.appName('cinema-infra-smoke')
                 .master(os.environ['SPARK_MASTER'])
                 .config('spark.driver.memory', os.environ['SPARK_DRIVER_MEMORY'])
                 .config('spark.sql.shuffle.partitions', '4')
                 .config('spark.sql.session.timeZone', 'UTC')
                 .config('spark.ui.enabled', 'false')
                 .config('spark.hadoop.fs.s3a.impl', 'org.apache.hadoop.fs.s3a.S3AFileSystem')
                 .config('spark.hadoop.fs.s3a.endpoint', endpoint)
                 .config('spark.hadoop.fs.s3a.endpoint.region', 'us-east-1')
                 .config('spark.hadoop.fs.s3a.path.style.access', 'true')
                 .config('spark.hadoop.fs.s3a.connection.ssl.enabled', 'false')
                 .config('spark.hadoop.fs.s3a.aws.credentials.provider', 'com.amazonaws.auth.EnvironmentVariableCredentialsProvider')
                 .getOrCreate())
        spark.sparkContext.setLogLevel('WARN')
        print('OK Spark:', spark.version, 'Hadoop:', spark.sparkContext._jvm.org.apache.hadoop.util.VersionInfo.getVersion(), flush=True)
        spark.range(3).coalesce(1).write.mode('errorifexists').parquet(uri)
        assert spark.read.parquet(uri).count() == 3
        assert spark.sparkContext.parallelize([1, 2, 3], 2).sum() == 6
        print('OK Spark S3A Parquet write/read and RDD', flush=True)
    finally:
        if spark is not None:
            spark.stop()
        for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=prefix + '/'):
            objects = [{'Key': obj['Key']} for obj in page.get('Contents', [])]
            if objects:
                s3.delete_objects(Bucket=bucket, Delete={'Objects': objects})
    print('ALL DATA SERVICES OK', flush=True)


if __name__ == '__main__':
    main()
