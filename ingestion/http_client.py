"""Resilient HTTP client with exponential backoff + jitter."""
import random
import time
from typing import Any

import requests

from config.logger import get_logger
from config.settings import MAX_RETRIES, REQUEST_TIMEOUT_SEC

logger = get_logger("http_client")
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


def request_with_retry(
    session: requests.Session,
    method: str,
    url: str,
    max_retries: int = MAX_RETRIES,
    base_delay: float = 1.0,
    **kwargs: Any,
) -> requests.Response:
    """Retry transient 429/5xx/network errors; fail fast on non-retryable 4xx."""
    for attempt in range(1, max_retries + 1):
        try:
            resp = session.request(method, url, timeout=REQUEST_TIMEOUT_SEC, **kwargs)
        except (requests.ConnectionError, requests.Timeout) as exc:
            resp, error = None, repr(exc)
        else:
            if resp.status_code not in RETRYABLE_STATUS:
                resp.raise_for_status()
                return resp
            error = f"HTTP {resp.status_code}"

        if attempt == max_retries:
            break

        retry_after = resp.headers.get("Retry-After") if resp is not None else None
        if retry_after and retry_after.isdigit():
            delay = float(retry_after)
        else:
            delay = base_delay * (2 ** (attempt - 1)) + random.uniform(0, 0.5)

        logger.warning(f"{error} {method} {url} attempt={attempt}/{max_retries} sleep={delay:.2f}s")
        time.sleep(delay)

    raise RuntimeError(f"Gave up after {max_retries} attempts: {method} {url}")