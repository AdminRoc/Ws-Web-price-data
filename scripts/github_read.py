"""Bounded, read-only GitHub requests for production workflow guards."""
from __future__ import annotations

import json
import math
import time
from datetime import timezone
from email.utils import parsedate_to_datetime
from http.client import HTTPException
from urllib.error import HTTPError
from urllib.request import urlopen


class ReadFailure(RuntimeError):
    def __init__(self, kind, status=None, delay=0, *, remaining=None, reset_in=None, retry_after=None, detail=None):
        self.kind = kind
        self.status = status
        self.delay = delay
        self.retry_after = retry_after
        fields = {
            "http": status, "rate_remaining": remaining, "reset_in": reset_in, "retry_after": retry_after,
        }
        super().__init__(" ".join([kind if detail is None else f"{kind} ({detail})", *(f"{key}={value}" for key, value in fields.items() if value is not None)]))


def header(headers, name):
    return (headers.get(name) or headers.get(name.lower()) or "") if headers else ""


def nonnegative_integer(value):
    return int(value) if isinstance(value, str) and len(value) <= 12 and value.isascii() and value.isdecimal() else None


def retry_after_seconds(value, now):
    seconds = nonnegative_integer(value)
    if seconds is not None:
        return seconds
    try:
        parsed = parsedate_to_datetime(value)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return max(0, math.ceil(parsed.timestamp() - now))
    except (ValueError, TypeError, OverflowError, OSError):
        return None


def http_failure(error, *, now=None):
    now = time.time() if now is None else now
    remaining = nonnegative_integer(header(error.headers, "X-RateLimit-Remaining"))
    reset = nonnegative_integer(header(error.headers, "X-RateLimit-Reset"))
    reset_in = max(0, math.ceil(reset - now)) if reset is not None else None
    retry_after = retry_after_seconds(header(error.headers, "Retry-After"), now)
    status = error.code
    message = ""
    if status == 403 and remaining != 0 and retry_after is None and error.fp is not None:
        try:
            payload = json.loads(error.read(4096))
            if isinstance(payload, dict) and isinstance(payload.get("message"), str):
                message = payload["message"].casefold()
        except (ValueError, OSError, HTTPException):
            pass
    delay = retry_after or 0
    if status in (403, 429) and (remaining == 0 or "api rate limit exceeded" in message):
        kind = "primary-rate-limit"
        delay = max(delay, (reset_in or 1) if reset_in is not None else 60)
    elif status == 429 or (status == 403 and (retry_after is not None or "secondary rate limit" in message)):
        kind = "secondary-rate-limit"
        delay = retry_after if retry_after is not None else 60
    elif status in (401, 403):
        kind = "permission"
    elif status == 404:
        kind = "unavailable"
    elif status in (408, 425) or 500 <= status <= 599:
        kind = "server-error"
    else:
        kind = "http-error"
    return ReadFailure(kind, status, delay, remaining=remaining, reset_in=reset_in, retry_after=retry_after)


def transport_failure(error):
    is_timeout = isinstance(error, TimeoutError) or isinstance(getattr(error, "reason", None), TimeoutError)
    return ReadFailure("timeout" if is_timeout else "network")


def json_once(request, seconds):
    try:
        with urlopen(request, timeout=seconds) as response:
            return json.load(response)
    except HTTPError as error:
        with error:
            raise http_failure(error) from None
    except (OSError, HTTPException) as error:
        raise transport_failure(error) from None
    except (ValueError, UnicodeError):
        raise ReadFailure("invalid-json") from None


def monotonic_deadline(seconds):
    return time.monotonic() + seconds


def within(deadline, cap):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise ReadFailure("time-budget")
    return min(cap, remaining)


def bounded_read(operation, stage, deadline, *, timeout=12, delays=(2, 5)):
    """Share one wall-clock budget across the guard's read-only requests."""
    transient = {
        "primary-rate-limit", "secondary-rate-limit", "server-error", "network",
        "timeout", "invalid-json", "pending-evidence",
    }
    started = time.monotonic()
    secondary_delay = 0
    for index, next_delay in enumerate((*delays, None), start=1):
        try:
            result = operation(within(deadline, timeout))
            within(deadline, timeout)
            return result
        except ReadFailure as error:
            elapsed = time.monotonic() - started
            detail = f"{stage} attempt={index} elapsed={elapsed:.1f}s {error}"
            if error.kind not in transient or next_delay is None:
                raise RuntimeError(detail) from None
            delay = max(next_delay, error.delay)
            if error.kind == "secondary-rate-limit":
                secondary_delay = max(delay, 2 * secondary_delay)
                delay = secondary_delay
            if delay + 1 >= deadline - time.monotonic():
                raise RuntimeError(f"{detail} time-budget no retry") from None
            print(f"{detail} retry_in={delay}s", flush=True)
            time.sleep(delay)
