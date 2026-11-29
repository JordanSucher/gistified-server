"""Email the site owner when a DAG run fails, via Resend.

Attach with on_failure_callback=notify_failure on a DAG. The address is ALERT_EMAIL
if set, otherwise the email of user ALERT_USER_ID (default 1) in app_db. At most one
email per DAG every ALERT_THROTTLE_HOURS hours, so an hourly DAG that keeps failing
doesn't flood the inbox.
"""
from datetime import datetime, timedelta, timezone
from html import escape
import logging
import os

import psycopg2
import requests

RESEND_API_KEY = os.getenv("RESEND_API_KEY")
ALERT_FROM = os.getenv("ALERT_FROM", "Hearsay alerts <digest@jordansucher.com>")
ALERT_THROTTLE_HOURS = float(os.getenv("ALERT_THROTTLE_HOURS", "6"))


def _recipient():
    if os.getenv("ALERT_EMAIL"):
        return os.getenv("ALERT_EMAIL")
    conn = psycopg2.connect(dbname="app_db", user="app_user", host="postgres", port="5432",
                            password=os.getenv("APP_DB_PASSWORD"))
    try:
        with conn.cursor() as cur:
            cur.execute('SELECT email FROM "User" WHERE id = %s', (int(os.getenv("ALERT_USER_ID", "1")),))
            row = cur.fetchone()
            return row[0] if row else None
    finally:
        conn.close()


def _throttled(dag_id):
    from airflow.models import Variable
    key = f"last_failure_alert_{dag_id}"
    last = Variable.get(key, default_var=None)
    now = datetime.now(timezone.utc)
    if last and now - datetime.fromisoformat(last) < timedelta(hours=ALERT_THROTTLE_HOURS):
        return True
    Variable.set(key, now.isoformat())
    return False


def notify_failure(context):
    try:
        dag_run = context.get("dag_run")
        dag_id = dag_run.dag_id if dag_run else context.get("dag").dag_id
        if _throttled(dag_id):
            logging.info(f"Failure alert for {dag_id} skipped (sent one recently)")
            return
        to = _recipient()
        if not (RESEND_API_KEY and to):
            logging.warning("Failure alert not sent: no RESEND_API_KEY or recipient")
            return

        failed = [ti.task_id + (f"[{ti.map_index}]" if ti.map_index >= 0 else "")
                  for ti in dag_run.get_task_instances(state="failed")] if dag_run else []
        reason = context.get("reason") or ""
        lines = [
            f"<p><b>{escape(dag_id)}</b> failed (run {escape(dag_run.run_id if dag_run else '?')}).</p>",
            f"<p>Failed tasks: {escape(', '.join(failed[:20]) or 'unknown')}" + (" …" if len(failed) > 20 else "") + "</p>",
            f"<p>{escape(reason)}</p>" if reason else "",
            "<p>Logs: open Airflow with <code>ssh -L 8080:localhost:8080 root@65.109.13.184</code> "
            "and go to http://localhost:8080.</p>",
            f"<p style='color:#888'>You'll get at most one of these per job every {ALERT_THROTTLE_HOURS:g} hours.</p>",
        ]
        r = requests.post(
            "https://api.resend.com/emails",
            headers={"Authorization": f"Bearer {RESEND_API_KEY}"},
            json={"from": ALERT_FROM, "to": [to], "subject": f"Hearsay job failed: {dag_id}",
                  "html": "".join(lines)},
            timeout=30,
        )
        if r.status_code not in (200, 201):
            logging.error(f"Failure alert not sent: {r.status_code} {r.text[:200]}")
        else:
            logging.info(f"Failure alert sent for {dag_id}")
    except Exception:
        logging.exception("Failure alert crashed")
