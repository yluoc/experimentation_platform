"""Alerts: JSON POSTed to a webhook (the local stub in orchestration/webhook.py).

The pipeline never fails because an alert could not be delivered: a failed
POST is logged and the run goes on.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import urllib.request

log = logging.getLogger(__name__)


def send(url: str, level: str, title: str, details: dict | None = None, timeout: float = 3) -> bool:
    """POST one alert. Returns whether the webhook accepted it."""
    if not url:
        return False
    body = {
        "level": level,  # "error" (a blocking check or a run failed) or "warn"
        "title": title,
        "details": details or {},
        "sent_at": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
    }
    req = urllib.request.Request(
        url,
        data=json.dumps(body, default=str).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return 200 <= r.status < 300
    except OSError as e:
        log.warning("alert not delivered to %s: %s (%s)", url, e, title)
        return False
