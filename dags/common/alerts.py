"""Failure alerting shared by all three DAGs (Section 6.2 of the spec).

`on_failure_callback=slack_alert` posts the failed task, run id, and log
link to a Slack incoming webhook. If SLACK_WEBHOOK_URL isn't set (e.g. in
CI, or a laptop without a webhook configured), it just logs instead of
raising -- alerting infra being absent shouldn't itself fail the pipeline.
"""
from __future__ import annotations

import logging
import os

import requests

log = logging.getLogger(__name__)


def send_slack_message(text: str) -> None:
    webhook_url = os.environ.get("SLACK_WEBHOOK_URL", "").strip()
    if not webhook_url:
        log.warning("SLACK_WEBHOOK_URL not set; alert not sent. Message would have been:\n%s", text)
        return
    try:
        response = requests.post(webhook_url, json={"text": text}, timeout=10)
        response.raise_for_status()
    except requests.RequestException:
        log.exception("Failed to post alert to Slack")


def slack_alert(context: dict) -> None:
    """`on_failure_callback` target: reports a task's failure + log link."""
    task_instance = context.get("task_instance")
    dag_run = context.get("dag_run")
    exception = context.get("exception")

    task_id = getattr(task_instance, "task_id", "unknown_task")
    dag_id = getattr(task_instance, "dag_id", "unknown_dag")
    run_id = getattr(dag_run, "run_id", "unknown_run")
    log_url = getattr(task_instance, "log_url", "")

    message = (
        f":rotating_light: *SecureFlow pipeline failure*\n"
        f"*DAG*: `{dag_id}`  *Task*: `{task_id}`  *Run*: `{run_id}`\n"
        f"*Error*: `{exception}`\n"
        f"*Logs*: {log_url}"
    )
    send_slack_message(message)
