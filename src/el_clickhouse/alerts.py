from __future__ import annotations

import json
from urllib import request

from loguru import logger


def send_alert(webhook_url: str | None, text: str, timeout: int = 10) -> bool:
    """Send a JSON webhook notification (Slack/Teams/generic). Returns True on success."""
    if not webhook_url:
        return False
    payload = json.dumps({"text": text}).encode("utf-8")
    req = request.Request(
        webhook_url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with request.urlopen(req, timeout=timeout) as resp:
            return 200 <= resp.status < 300
    except Exception as exc:
        logger.warning("Failed to send alert webhook: {}", exc)
        return False
