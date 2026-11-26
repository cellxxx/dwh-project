import argparse
import hashlib
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import boto3
from botocore.exceptions import ClientError

from src.batch.snapshot import create_snapshot
from src.batch.spark_session import create_spark_session
from src.batch.readers import read_events, read_profile_changes, read_catalogue
from src.batch.preprocessing import prepare_events, prepare_profile_changes, prepare_catalogue
from src.batch.scd2 import build_scd2
from src.batch.joins import enrich_views
from src.batch.marts import (
    filter_interval, views_by_minute, views_by_country_tier,
    daily_top5, search_word_frequency,
)
from src.batch.rdd_tasks import daily_top5_rdd, search_word_frequency_rdd
from src.batch.quality import assert_unique, assert_scd2, assert_view_totals, assert_equal
from src.batch.publisher import publish_marts, validate_interval

logger = logging.getLogger(__name__)
STAGES = ('prepare', 'scd2', 'join', 'calculate', 'validate', 'publish')
MART_KEYS = {
    'minute': ['minute', 'content_id'],
    'country': ['date', 'country', 'subscription_tier'],
    'top5': ['date', 'content_id'],
    'words': ['date', 'word'],
}


def canonical_json(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':')).encode('utf-8')


def s3_client():
    return boto3.client('s3', endpoint_url=os.environ['S3_ENDPOINT'])


def read_manifest(key):
    response = s3_client().get_object(Bucket=os.environ['S3_BUCKET'], Key=key)
    body = response['Body']
    try:
        return json.loads(body.read())
    finally:
        body.close()


def freeze_run(run_id, interval_start, interval_end):
    validate_interval(interval_start, interval_end)
    run_key = hashlib.sha256(run_id.encode('utf-8')).hexdigest()
    key = f'manifests/{run_key}.json'
    context = {
        'run_id': run_id,
        'run_key': run_key,
        'manifest_key': key,
        'interval_start': interval_start.isoformat(),
        'interval_end': interval_end.isoformat(),
    }
    try:
        manifest = read_manifest(key)
    except ClientError as exc:
        if exc.response['Error']['Code'] not in ('NoSuchKey', '404', 'NotFound'):
            raise
        snapshot = create_snapshot()
        manifest = {
            **context,
            'snapshot_id': hashlib.sha256(canonical_json(snapshot)).hexdigest(),
            'snapshot': snapshot,
        }
        s3_client().put_object(
            Bucket=os.environ['S3_BUCKET'], Key=key,
            Body=canonical_json(manifest), ContentType='application/json',
        )
    for field, value in context.items():
        if manifest[field] != value:
            raise ValueError(f'Existing manifest differs in {field}')
    context['snapshot_id'] = manifest['snapshot_id']
    logger.info('Input snapshot: %s', context['snapshot_id'])
    return context


def path(ctx, layer, name):
    return f"s3a://{os.environ['S3_BUCKET']}/{layer}/{ctx['run_key']}/{name}"


def run_stage(stage, ctx):
    if stage not in STAGES:
        raise ValueError(f'Unknown stage: {stage}')
    start = datetime.fromisoformat(ctx['interval_start'])
    end = datetime.fromisoformat(ctx['interval_end'])
    spark = create_spark_session(f'cinema-dwh-{stage}')

    def read(layer, name):
        return spark.read.parquet(path(ctx, layer, name))

    def write(df, layer, name):
        df.write.mode('overwrite').parquet(path(ctx, layer, name))

    try:
        if stage == 'prepare':
            manifest = read_manifest(ctx['manifest_key'])
            snapshot = manifest['snapshot']
            if hashlib.sha256(canonical_json(snapshot)).hexdigest() != ctx['snapshot_id']:
                raise ValueError('Snapshot manifest mismatch')
            events = prepare_events(read_events(spark, snapshot['events']))
            profiles = prepare_profile_changes(read_profile_changes(spark, snapshot['profiles']))
            catalogue = prepare_catalogue(read_catalogue(spark, snapshot['catalogue']))
            write(filter_interval(events, start, end), 'silver', 'events')
            write(profiles, 'silver', 'profiles')
            write(catalogue, 'silver', 'catalogue')
        elif stage == 'scd2':
            history = build_scd2(read('silver', 'profiles'))
            assert_scd2(history)
            write(history, 'silver', 'scd2')
        elif stage == 'join':
            views = enrich_views(read('silver', 'events'), read('silver', 'catalogue'), read('silver', 'scd2'))
            write(views, 'silver', 'views')
        elif stage == 'calculate':
            events = read('silver', 'events').cache()
            views = read('silver', 'views').cache()
            marts = {
                'minute': views_by_minute(views),
                'country': views_by_country_tier(views),
                'top5': daily_top5(views),
                'words': search_word_frequency(events),
                'top5_rdd': daily_top5_rdd(spark, views),
                'words_rdd': search_word_frequency_rdd(spark, events),
            }
            for name, df in marts.items():
                write(df, 'gold', name)
        elif stage == 'validate':
            marts = {name: read('gold', name) for name in MART_KEYS}
            for name, keys in MART_KEYS.items():
                assert_unique(marts[name], keys, name)
            assert_unique(marts['top5'], ['date', 'rank'], 'top5_rank')
            assert_scd2(read('silver', 'scd2'))
            assert_view_totals(read('silver', 'views'), marts['minute'], marts['country'])
            assert_equal(marts['top5'], read('gold', 'top5_rdd'), ['date', 'content_id', 'views_count', 'rank'], 'top5')
            assert_equal(marts['words'], read('gold', 'words_rdd'), ['date', 'word', 'word_count'], 'words')
            logger.info('ALL DATA QUALITY CHECKS PASSED')
        elif stage == 'publish':
            marts = {name: read('gold', name) for name in MART_KEYS}
            publication_id = publish_marts(
                marts=marts, run_id=ctx['run_id'], snapshot_id=ctx['snapshot_id'],
                interval_start=start, interval_end=end,
            )
            logger.info('Publication ID: %s', publication_id)
            return publication_id
        logger.info('Stage %s completed', stage)
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description='Run daily batch without Airflow for integration testing')
    parser.add_argument('--date', required=True, help='UTC date YYYY-MM-DD')
    parser.add_argument('--run-id', default=None, help='Reuse to replay the same immutable snapshot')
    args = parser.parse_args()
    start = datetime.strptime(args.date, '%Y-%m-%d').replace(tzinfo=timezone.utc)
    end = start + timedelta(days=1)
    run_id = args.run_id or f'cli__{args.date}__{uuid4().hex}'
    logging.basicConfig(level=logging.INFO)
    ctx = freeze_run(run_id, start, end)
    for stage in STAGES:
        run_stage(stage, ctx)
    print(f'BATCH COMPLETED: run_id={run_id}; snapshot_id={ctx["snapshot_id"]}')


if __name__ == '__main__':
    main()
