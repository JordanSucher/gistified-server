"""Start the podcast run soon after someone subscribes to a podcast, instead of
waiting for the hourly schedule.

Every 2 minutes this compares the set of subscribed podcasts with the set it saw
last time (Airflow Variable "known_subscribed_publications"). If there is a new
one, it starts process_podcasts, unless a run is already queued. process_podcasts
allows one run at a time, so a triggered run waits for a running one to finish
and episodes are never processed twice at once.
"""
from datetime import datetime, timedelta, timezone
import logging
import os

import psycopg2
from airflow.decorators import dag, task
from airflow.models import DagRun, Variable
from airflow.api.common.trigger_dag import trigger_dag
from airflow.utils.state import DagRunState

from utils.alerts import notify_failure

KNOWN = "known_subscribed_publications"
TARGET_DAG = "process_podcasts"


@dag(
    schedule_interval="*/2 * * * *",
    start_date=datetime(2026, 11, 29),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    dagrun_timeout=timedelta(minutes=5),
    default_args={"retries": 0},
    on_failure_callback=notify_failure,
    tags=["podcast"],
)
def watch_new_subscriptions():

    @task
    def check_and_trigger():
        with psycopg2.connect(dbname="app_db", user="app_user", host="postgres", port="5432",
                              password=os.getenv("APP_DB_PASSWORD")) as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT DISTINCT "publicationId" FROM "Subscription"')
                current = {row[0] for row in cur.fetchall()}

        known = Variable.get(KNOWN, default_var=None, deserialize_json=True)
        Variable.set(KNOWN, sorted(current), serialize_json=True)
        if known is None:
            logging.info(f"First check: remembering {len(current)} subscribed podcasts")
            return "initialized"

        new = current - set(known)
        if not new:
            return "no new subscriptions"

        if DagRun.find(dag_id=TARGET_DAG, state=DagRunState.QUEUED):
            logging.info(f"New podcasts {sorted(new)}; a {TARGET_DAG} run is already queued")
            return "already queued"

        run_id = f"new_subscription__{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}"
        trigger_dag(dag_id=TARGET_DAG, run_id=run_id, conf={"new_publications": sorted(new)})
        logging.info(f"New podcasts {sorted(new)}; started {TARGET_DAG} run {run_id}")
        return run_id

    check_and_trigger()


watch_new_subscriptions()
