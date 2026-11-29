from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta, timezone
from html import escape
import logging
import os
import json
import random
import psycopg2
import requests

from utils.alerts import notify_failure
from utils.dag_functions import get_llm_client, _chat, _strip_code_fence

# Database connection settings
DB_CONN = {
    "dbname": "app_db",
    "user": "app_user",
    "password": os.getenv("APP_DB_PASSWORD"),
    "host": "postgres",
    "port": "5432",
}

# Sent with Resend (resend.com). The sender's domain must be verified there.
RESEND_API_KEY = os.getenv("RESEND_API_KEY")
DIGEST_FROM = os.getenv("DIGEST_FROM", "Hearsay <digest@jordansucher.com>")
SITE_URL = os.getenv("GISTIFIED_SITE_URL", "https://podcasts.jordansucher.com")

# Weekly digests go out on this day (Monday=0 ... Sunday=6), with the past 7 days.
WEEKLY_DIGEST_WEEKDAY = 6

FALLBACK_INTROS = [
    "Your podcasts talked so you didn't have to. Here's what they said.",
    "Hours of audio, boiled down to the good bits. Pour a coffee.",
    "The hosts rambled, we took notes. You're welcome.",
    "Everything your earbuds missed, in the time it takes to toast a bagel.",
]

EDITOR_PROMPT = """
You write the two-sentence opener of a podcast digest email called Hearsay.
Voice: warm, dry wit, like a smart friend who listened for you. No exclamation
marks, no emojis, no cliches like "dive in" or "buckle up". Mention one or two of
the specific topics below so it feels personal. Under 40 words. Plain text only.
"""


def _digest_kind(run_date):
    return "weekly" if run_date.weekday() == WEEKLY_DIGEST_WEEKDAY else None


def fetch_users(**kwargs):
    """Users due an email today: daily users every day, weekly users on the weekly day."""
    conf = (kwargs.get("dag_run") and kwargs["dag_run"].conf) or {}
    run_date = datetime.now(timezone.utc)
    prefs = ["daily"]
    if _digest_kind(run_date) == "weekly" or conf.get("include_weekly"):
        prefs.append("weekly")

    with psycopg2.connect(**DB_CONN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT id, name, email, "emailPreference" FROM "User" WHERE "emailPreference"::text = ANY(%s)',
                (prefs,),
            )
            users = [{"id": r[0], "name": r[1], "email": r[2], "pref": r[3]} for r in cur.fetchall()]

    if conf.get("only_email"):
        users = [u for u in users if u["email"] == conf["only_email"]]
    if conf.get("only_user_id"):
        users = [u for u in users if u["id"] == int(conf["only_user_id"])]
    logging.info(f"{len(users)} users due a digest ({', '.join(prefs)})")
    kwargs["ti"].xcom_push(key="users", value=users)
    return len(users)


def _parse(content):
    try:
        data = json.loads(_strip_code_fence(content or ""))
        return data if isinstance(data, dict) else None
    except ValueError:
        return None


def fetch_summaries(**kwargs):
    """Summaries of episodes published in each user's window (1 day, or 7 for weekly)."""
    users = kwargs["ti"].xcom_pull(task_ids="fetch_users", key="users") or []
    digests = []

    with psycopg2.connect(**DB_CONN) as conn:
        with conn.cursor() as cur:
            for user in users:
                days = 7 if user["pref"] == "weekly" else 1
                cur.execute("""
                    SELECT s.id, s.content, e.title, p.title, p.imageurl
                    FROM "Summary" s
                    JOIN "Episode" e ON s."episodeId" = e.id
                    JOIN "Publication" p ON e."publicationId" = p.id
                    JOIN "Subscription" sub ON sub."publicationId" = p.id
                    WHERE sub."userId" = %s AND s.status = 'published'
                      AND e."publishedAt" >= NOW() - make_interval(days => %s)
                    ORDER BY e."publishedAt" DESC
                """, (user["id"], days))
                items = []
                for sid, content, ep_title, pub_title, image in cur.fetchall():
                    data = _parse(content)
                    if data:
                        items.append({"id": sid, "content": data, "episode_title": ep_title,
                                      "publication_title": pub_title, "publication_image": image})
                if items:
                    digests.append({"user": user, "days": days, "summaries": items})

    logging.info(f"{len(digests)} digests to send")
    kwargs["ti"].xcom_push(key="digests", value=digests)
    return len(digests)


def _editor_note(summaries, days):
    """A short, specific opener from the LLM; a canned one if that fails."""
    kind = "weekly digest (the past 7 days)" if days == 7 else "daily digest (today)"
    topics = f"This is a {kind}. Episodes:\n" + "\n".join(f"- {s['publication_title']}: {s['episode_title']}" for s in summaries[:8])
    try:
        note = _chat(get_llm_client(), EDITOR_PROMPT, topics, 200).strip().strip('"')
        if 10 < len(note) < 400:
            return note
    except Exception as e:
        logging.warning(f"Editor's note fell back to a canned line: {e}")
    return random.choice(FALLBACK_INTROS)


def _subject(digest):
    first = digest["summaries"][0]["episode_title"]
    if len(first) > 60:
        first = first[:57].rstrip() + "…"
    more = len(digest["summaries"]) - 1
    label = "This week's hearsay" if digest["days"] == 7 else "Today's hearsay"
    return f"{label}: {first}" + (f" + {more} more" if more else "")


def _render(digest, note):
    user = digest["user"]
    first_name = (user.get("name") or "").split(" ")[0] or "there"
    n = len(digest["summaries"])
    span = "this week" if digest["days"] == 7 else "since yesterday"

    cards = []
    for s in digest["summaries"]:
        c = s["content"]
        takeaways = [t for t in c.get("takeaways", []) if isinstance(t, str)][:3]
        quotes = [q for q in c.get("quotes", []) if isinstance(q, str)][:1]
        link = f"{SITE_URL}/summaries/{s['id']}"
        img = (f'<img src="{escape(s["publication_image"])}" width="56" height="56" alt="" '
               f'style="border-radius:8px;display:block;" />') if s.get("publication_image") else ""
        cards.append(f"""
        <tr><td style="padding:20px 0;border-top:1px solid #eee;">
          <table role="presentation" cellpadding="0" cellspacing="0"><tr>
            <td valign="top" style="padding-right:12px;">{img}</td>
            <td valign="top">
              <div style="font-size:12px;color:#6b7280;text-transform:uppercase;letter-spacing:.04em;">{escape(s['publication_title'])}</div>
              <a href="{link}" style="font-size:18px;font-weight:700;color:#111827;text-decoration:none;line-height:1.3;">{escape(s['episode_title'])}</a>
            </td>
          </tr></table>
          <ul style="margin:12px 0 0 0;padding-left:20px;color:#1f2937;font-size:15px;line-height:1.5;">
            {''.join(f'<li style="margin-bottom:6px;">{escape(t)}</li>' for t in takeaways)}
          </ul>
          {''.join(f'<p style="margin:12px 0 0 0;padding:10px 14px;background:#f5f3ff;border-left:3px solid #6d28d9;font-style:italic;color:#374151;">{escape(q)}</p>' for q in quotes)}
          <p style="margin:12px 0 0 0;"><a href="{link}" style="color:#6d28d9;font-weight:600;text-decoration:none;">Read the whole thing &rarr;</a></p>
        </td></tr>""")

    return f"""<!DOCTYPE html>
<html><body style="margin:0;background:#f3f4f6;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Helvetica,Arial,sans-serif;">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr><td align="center" style="padding:24px 12px;">
  <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="max-width:600px;background:#ffffff;border-radius:12px;padding:28px;">
    <tr><td>
      <div style="font-size:22px;font-weight:800;color:#111827;">Hearsay</div>
      <p style="font-size:16px;color:#111827;margin:18px 0 6px 0;">Hi {escape(first_name)},</p>
      <p style="font-size:16px;color:#374151;line-height:1.5;margin:0;">{escape(note)}</p>
      <p style="font-size:14px;color:#6b7280;margin:12px 0 0 0;">{n} new {'episode' if n == 1 else 'episodes'} {span}.</p>
    </td></tr>
    {''.join(cards)}
    <tr><td style="padding-top:20px;border-top:1px solid #eee;font-size:12px;color:#9ca3af;line-height:1.5;">
      You're getting this because your Hearsay digest is set to {'weekly' if digest['days'] == 7 else 'daily'}.
      <a href="{SITE_URL}/settings" style="color:#6b7280;">Change how often</a>.
    </td></tr>
  </table>
</td></tr></table>
</body></html>"""


def _plain_text(digest, note):
    lines = [note, ""]
    for s in digest["summaries"]:
        lines.append(f"{s['publication_title']}: {s['episode_title']}")
        lines += [f"  - {t}" for t in s["content"].get("takeaways", [])[:3] if isinstance(t, str)]
        lines.append(f"  {SITE_URL}/summaries/{s['id']}")
        lines.append("")
    return "\n".join(lines)


def send_email(**kwargs):
    """Send each digest with Resend. Trigger with conf {"dry_run": true} to only
    write the emails to /tmp/digest_preview_*.html."""
    conf = (kwargs.get("dag_run") and kwargs["dag_run"].conf) or {}
    digests = kwargs["ti"].xcom_pull(task_ids="fetch_summaries", key="digests") or []
    if not digests:
        logging.info("No summaries to send. Skipping email.")
        return

    if not conf.get("dry_run") and not RESEND_API_KEY:
        raise RuntimeError("RESEND_API_KEY is not set in the server .env")

    failures = 0
    for digest in digests:
        email = digest["user"]["email"]
        note = _editor_note(digest["summaries"], digest["days"])
        html, subject = _render(digest, note), _subject(digest)

        if conf.get("dry_run"):
            path = f"/tmp/digest_preview_{digest['user']['id']}.html"
            with open(path, "w") as f:
                f.write(html)
            logging.info(f"Dry run: wrote '{subject}' for user {digest['user']['id']} to {path}")
            continue

        response = requests.post(
            "https://api.resend.com/emails",
            headers={"Authorization": f"Bearer {RESEND_API_KEY}"},
            json={
                "from": DIGEST_FROM,
                "to": [email],
                "subject": subject,
                "html": html,
                "text": _plain_text(digest, note),
            },
            timeout=30,
        )
        if response.status_code not in (200, 201):
            failures += 1
            logging.error(f"Failed to send digest to user {digest['user']['id']}: {response.text[:300]}")
        else:
            logging.info(f"Digest sent to user {digest['user']['id']}")

    if failures:
        raise RuntimeError(f"{failures} digest(s) failed to send")


default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 2, 22),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    "send_daily_email_digest",
    default_args=default_args,
    description="Daily digest email; weekly digest users get theirs on Sundays.",
    schedule_interval="0 15 * * *",  # every day at 15:00 UTC
    catchup=False,
    on_failure_callback=notify_failure,
)

fetch_users_task = PythonOperator(task_id="fetch_users", python_callable=fetch_users, dag=dag)
fetch_summaries_task = PythonOperator(task_id="fetch_summaries", python_callable=fetch_summaries, dag=dag)
send_email_task = PythonOperator(task_id="send_email", python_callable=send_email, dag=dag)

fetch_users_task >> fetch_summaries_task >> send_email_task
