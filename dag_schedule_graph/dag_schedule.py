from datetime import datetime, timedelta
from typing import Dict, List

import pendulum
from airflow.models import DagBag
from airflow.models.dag import DAG
from croniter import croniter
from pendulum import DateTime

from dag_schedule_graph.log import logger


def is_future_date(dt, base_dt: DateTime) -> bool:
    if dt and dt > base_dt:
        return True
    return False


def is_future_start_date(dag: DAG, base_dt: DateTime):
    start_date = dag.start_date
    default_args = getattr(dag, 'default_args', None) or {}
    default_start = default_args.get('start_date') if isinstance(default_args, dict) else None
    return is_future_date(start_date, base_dt) or is_future_date(default_start, base_dt)


def timestamp_ms(dt: DateTime):
    return dt.timestamp() * 1000


def get_qualified_dags(base_dt: DateTime) -> List[DAG]:
    def check(dag_id, dag):
        if dag.schedule is None:
            logger.info(f'Skipping DAG with no schedule: {dag_id}')
            return False
        if is_future_start_date(dag, base_dt):
            logger.info(f'Skipping DAG with future start_date: {dag_id}')
            return False
        return True

    dag_bag = DagBag()
    return [dag for dag_id, dag in dag_bag.dags.items() if check(dag_id, dag)]


DAGSchedule = Dict[float, List[str]]


def get_dag_schedules(from_dttm: DateTime, to_dttm: DateTime) -> DAGSchedule:
    logger.info('Getting qualified DAGs')
    dags = get_qualified_dags(to_dttm)
    dag_schedules = {}

    for dag in dags:
        schedule = dag.schedule
        logger.debug(
            f'DAG - dag_id: {dag.dag_id}, start_date: {dag.start_date}, '
            f'schedule: {schedule} (type: {type(schedule).__name__})')

        try:
            if schedule == '@once':
                continue

            if isinstance(schedule, str):
                # Cron expression or preset (@daily, @weekly, @hourly, etc.)
                # Start 1 second before window to include runs at exactly from_dttm
                cron = croniter(schedule, from_dttm - timedelta(seconds=1))
                while True:
                    next_run = cron.get_next(datetime)
                    next_run_p = pendulum.instance(next_run, tz=pendulum.timezone('UTC'))
                    if next_run_p > to_dttm:
                        break
                    start_ms = timestamp_ms(next_run_p)
                    dag_schedules.setdefault(start_ms, []).append(dag.dag_id)

            elif isinstance(schedule, timedelta):
                # timedelta-based schedule - calculate from dag start_date
                start = dag.start_date or from_dttm
                if not isinstance(start, DateTime):
                    start = pendulum.instance(start, tz=pendulum.timezone('UTC'))
                current = start
                # Advance into the window
                if current < from_dttm:
                    # Jump forward efficiently
                    diff = (from_dttm - current).total_seconds()
                    intervals = int(diff / schedule.total_seconds())
                    current = current + schedule * intervals
                while current < from_dttm:
                    current = current + schedule
                while current <= to_dttm:
                    start_ms = timestamp_ms(current)
                    dag_schedules.setdefault(start_ms, []).append(dag.dag_id)
                    current = current + schedule

            # Skip Asset-based and other non-time schedules silently
        except Exception as e:
            logger.error(f'Error getting schedule for DAG {dag.dag_id}: {e}')
            continue

    return dag_schedules
