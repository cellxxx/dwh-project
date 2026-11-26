from datetime import datetime, timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.timetables.interval import CronDataIntervalTimetable


@dag(
    dag_id='cinema_dwh',
    schedule=CronDataIntervalTimetable('0 0 * * *', timezone='UTC'),
    start_date=pendulum.datetime(2026, 1, 1, tz='UTC'),
    end_date=pendulum.datetime(2026, 1, 3, tz='UTC'),
    catchup=True,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    default_args={'retries': 1, 'retry_delay': timedelta(seconds=15)},
    tags=['dwh', 'cinema'],
)
def cinema_dwh():
    @task
    def freeze_snapshot():
        from src.batch.pipeline import freeze_run

        context = get_current_context()
        dag_run = context['dag_run']
        conf = dag_run.conf or {}
        has_start = 'interval_start' in conf
        has_end = 'interval_end' in conf
        if has_start != has_end:
            raise ValueError('Provide both interval_start and interval_end')
        if has_start:
            start = datetime.fromisoformat(conf['interval_start'].replace('Z', '+00:00'))
            end = datetime.fromisoformat(conf['interval_end'].replace('Z', '+00:00'))
        else:
            if dag_run.run_type == 'manual':
                raise ValueError('Manual runs require explicit interval_start and interval_end')
            start = context['data_interval_start']
            end = context['data_interval_end']
        return freeze_run(dag_run.run_id, start, end)

    @task(do_xcom_push=False)
    def execute_stage(stage, ctx):
        from src.batch.pipeline import run_stage
        run_stage(stage, ctx)

    ctx = freeze_snapshot()
    prepare = execute_stage.override(task_id='prepare_data')('prepare', ctx)
    scd2 = execute_stage.override(task_id='build_scd2')('scd2', ctx)
    join = execute_stage.override(task_id='enrich_views')('join', ctx)
    calculate = execute_stage.override(task_id='calculate_marts')('calculate', ctx)
    validate = execute_stage.override(task_id='validate_results')('validate', ctx)
    publish = execute_stage.override(task_id='publish_marts')('publish', ctx)
    prepare >> scd2 >> join >> calculate >> validate >> publish


cinema_dwh()
