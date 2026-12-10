#!/usr/bin/env python3
"""
automation_worker.py - Resilient publishing client built on `requests`.

What it demonstrates
--------------------
1. Persistent session   Cookies are written to session_state.json and reused by the next run.
                        A fresh login happens only when nothing valid is stored or the server answers 401.
2. Queue-based batch    Tasks live in a collections.deque. A task that cannot be completed is put back at
                        the FRONT of the queue, so ordering is preserved and nothing is ever dropped silently.
3. Human-like pacing    Randomized delays (random.uniform) plus jitter between tasks.
4. Rate-limit handling  HTTP 429 -> honour Retry-After (seconds or HTTP-date). When the header is missing or
                        unusable, fall back to exponential backoff with jitter. The cooldown is logged live.

Usage
-----
    python automation_worker.py [--tasks 10] [--base-url http://127.0.0.1:8765] [--fresh-login]
"""

from __future__ import annotations

import argparse
import json
import os
import random
import socket
import sys
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from enum import Enum
from math import isfinite
from pathlib import Path
from typing import Deque, List, Optional, Tuple
from urllib.parse import urlparse

import requests
from requests.cookies import create_cookie

DEFAULT_BASE_URL = "http://127.0.0.1:8765"
LOGIN_PATH = "/login"
PUBLISH_PATH = "/publish"
STATE_VERSION = 1

SAMPLE_TOPICS = [
    "Weekly product update",
    "Release notes",
    "Community spotlight",
    "Engineering deep dive",
    "Customer success story",
    "Roadmap preview",
    "Maintenance announcement",
    "Tips and tricks",
    "Security bulletin",
    "Year-end review",
]


# ----------------------------------------------------------------------------------------
# Configuration, logging and small pure helpers
# ----------------------------------------------------------------------------------------
@dataclass(frozen=True)
class WorkerConfig:
    base_url: str = DEFAULT_BASE_URL
    username: str = "demo_user"
    password: str = "demo_password"
    state_file: Path = Path("session_state.json")
    task_count: int = 10
    min_delay: float = 1.0               # human-like pause between tasks, drawn uniformly ...
    max_delay: float = 2.5               # ... from [min_delay, max_delay] ...
    delay_jitter: float = 0.4            # ... and then perturbed by +/- this many seconds
    max_attempts: int = 8                # per task, counted across all failure types
    backoff_base: float = 1.0            # first exponential-backoff step (seconds)
    backoff_cap: float = 60.0            # upper bound for any single cooldown (seconds)
    retry_after_jitter: Tuple[float, float] = (0.25, 1.0)  # safety margin added to Retry-After
    request_timeout: float = 10.0


def log(tag: str, message: str) -> None:
    """Print one timestamped, tagged line, e.g. '2026-12-10 14:03:21 [SUCCESS]    Task 3 published'."""
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    label = f"[{tag}]"
    print(f"{timestamp} {label:<12} {message}", flush=True)


def parse_retry_after(value: Optional[str]) -> Optional[float]:
    """Return the wait (in seconds) encoded in a Retry-After header, or None when it is unusable.

    The header may hold a number of seconds ("3") or an HTTP-date ("Wed, 21 Oct 2026 07:28:00 GMT").
    """
    if value is None:
        return None
    text = value.strip()
    if not text:
        return None
    try:
        seconds = float(text)
    except ValueError:
        pass
    else:
        return seconds if isfinite(seconds) and seconds >= 0 else None
    try:
        retry_at = parsedate_to_datetime(text)
    except (TypeError, ValueError, IndexError):
        return None
    if retry_at is None:
        return None
    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=timezone.utc)
    return max(0.0, (retry_at - datetime.now(timezone.utc)).total_seconds())


def exponential_backoff(attempt: int, base: float, cap: float) -> float:
    """Exponential backoff with additive jitter: min(cap, base * 2^(attempt-1)) + up to 25 % random extra."""
    step = min(cap, base * (2 ** max(0, attempt - 1)))
    return min(cap, step + random.uniform(0.0, step * 0.25))


def human_delay(minimum: float, maximum: float, jitter: float) -> float:
    """Human-like pause: a uniformly random base interval perturbed by symmetric jitter."""
    base = random.uniform(minimum, maximum)
    return max(0.1, base + random.uniform(-jitter, jitter))


def countdown(seconds: float, tag: str, label: str) -> None:
    """Sleep for `seconds` while logging the remaining time (every 1 s, or every 5 s for long waits)."""
    deadline = time.monotonic() + seconds
    step = 1.0 if seconds <= 10 else 5.0
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0.05:
            return
        log(tag, f"{label}: {remaining:4.1f}s remaining")
        time.sleep(min(step, remaining))


def server_reachable(base_url: str, timeout: float = 3.0) -> bool:
    """Fail-fast TCP check so a stopped server produces one clear message instead of long retries."""
    parsed = urlparse(base_url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


# ----------------------------------------------------------------------------------------
# Persistent session management
# ----------------------------------------------------------------------------------------
class AuthenticationError(RuntimeError):
    """A valid session could not be established. The batch stops; unfinished tasks stay queued."""


class SessionManager:
    """Owns the requests.Session and keeps its authentication state persistent on disk."""

    def __init__(self, config: WorkerConfig) -> None:
        self.config = config
        self.http = requests.Session()
        self.http.headers.update({"User-Agent": "resilient-automation-poc/1.0", "Accept": "application/json"})

    def _url(self, path: str) -> str:
        return self.config.base_url + path

    # -- persistence -----------------------------------------------------------------------
    def load_saved_session(self) -> bool:
        """Restore cookies from the state file. Returns True when at least one live cookie was restored."""
        path = self.config.state_file
        if not path.is_file():
            log("SESSION", f"No saved session found at '{path}'")
            return False
        try:
            state = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(state, dict):
                raise ValueError("unexpected file structure")
        except (OSError, ValueError) as exc:
            log("SESSION", f"Saved session is unreadable ({exc}) - ignoring it")
            return False

        if (
            state.get("version") != STATE_VERSION
            or state.get("base_url") != self.config.base_url
            or state.get("username") != self.config.username
        ):
            log("SESSION", "Saved session belongs to a different server or user - ignoring it")
            return False

        restored = 0
        for item in state.get("cookies", []):
            try:
                cookie = create_cookie(
                    name=item["name"],
                    value=item["value"],
                    domain=item.get("domain", ""),
                    path=item.get("path", "/"),
                    secure=bool(item.get("secure", False)),
                    expires=item.get("expires"),
                )
                if cookie.is_expired():
                    continue
            except (KeyError, TypeError):
                continue
            self.http.cookies.set_cookie(cookie)
            restored += 1

        if restored == 0:
            log("SESSION", "Saved session has expired - a fresh login is required")
            return False
        saved_at = state.get("saved_at", "unknown")
        log("SESSION", f"Restored {restored} cookie(s) from '{path}' (saved {saved_at}) - login skipped")
        return True

    def save_session(self) -> None:
        """Persist the cookie jar atomically (temp file + os.replace) with owner-only permissions."""
        path = self.config.state_file
        state = {
            "version": STATE_VERSION,
            "base_url": self.config.base_url,
            "username": self.config.username,
            "saved_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "cookies": [
                {
                    "name": c.name,
                    "value": c.value,
                    "domain": c.domain,
                    "path": c.path,
                    "secure": c.secure,
                    "expires": c.expires,
                }
                for c in self.http.cookies
            ],
        }
        temp_path = path.with_name(path.name + ".tmp")
        temp_path.write_text(json.dumps(state, indent=2), encoding="utf-8")
        try:
            os.chmod(temp_path, 0o600)  # the file holds a live session secret
        except OSError:
            pass  # best effort (e.g. on Windows)
        os.replace(temp_path, path)  # a crash can never leave a half-written state file behind

    def discard_saved_session(self) -> None:
        self.http.cookies.clear()
        try:
            self.config.state_file.unlink()
        except FileNotFoundError:
            pass
        except OSError as exc:
            log("SESSION", f"Could not delete the stale state file: {exc}")

    # -- authentication --------------------------------------------------------------------
    def login(self) -> None:
        log("SESSION", f"Logging in as '{self.config.username}' at {self._url(LOGIN_PATH)}")
        self.http.cookies.clear()
        try:
            response = self.http.post(
                self._url(LOGIN_PATH),
                json={"username": self.config.username, "password": self.config.password},
                timeout=self.config.request_timeout,
            )
        except requests.RequestException as exc:
            raise AuthenticationError(f"login request failed ({exc.__class__.__name__}: {exc})") from exc
        if response.status_code != 200:
            raise AuthenticationError(f"login rejected with HTTP {response.status_code}")
        if not self.http.cookies:
            raise AuthenticationError("login succeeded but the server issued no session cookie")
        self.save_session()
        log("SESSION", f"Login successful - session stored in '{self.config.state_file}'")

    def ensure_session(self, force_login: bool = False) -> None:
        """Reuse the saved session when possible; log in only when there is nothing valid to reuse."""
        if force_login:
            log("SESSION", "Fresh login requested - ignoring any saved session")
        elif self.load_saved_session():
            return  # validity is confirmed lazily: the first protected call reveals a stale session via 401
        self.login()

    # -- authenticated requests ------------------------------------------------------------
    def _post(self, path: str, payload: dict) -> requests.Response:
        return self.http.post(self._url(path), json=payload, timeout=self.config.request_timeout)

    def post_json(self, path: str, payload: dict) -> requests.Response:
        """POST JSON. On HTTP 401, re-authenticate once and replay the request."""
        response = self._post(path, payload)
        if response.status_code != 401:
            return response

        log("SESSION", "HTTP 401 Unauthorized - stored session is invalid or expired, re-authenticating")
        self.discard_saved_session()
        self.login()
        log("SESSION", "Re-authentication complete - replaying the request once")
        response = self._post(path, payload)
        if response.status_code == 401:
            raise AuthenticationError("the server still answers 401 right after a fresh login")
        return response


# ----------------------------------------------------------------------------------------
# Queue-based task execution
# ----------------------------------------------------------------------------------------
@dataclass
class PublishTask:
    task_id: int
    title: str
    body: str
    attempts: int = 0
    last_error: Optional[str] = None

    @property
    def payload(self) -> dict:
        return {"title": self.title, "body": self.body}


class Kind(Enum):
    PUBLISHED = "published"
    RATE_LIMITED = "rate_limited"
    TRANSIENT_ERROR = "transient_error"
    FAILED = "failed"


@dataclass
class Result:
    kind: Kind
    detail: str = ""
    post_id: str = ""
    wait_seconds: float = 0.0


def build_tasks(count: int) -> List[PublishTask]:
    return [
        PublishTask(
            task_id=i,
            title=f"{SAMPLE_TOPICS[(i - 1) % len(SAMPLE_TOPICS)]} #{i}",
            body=f"Automated demo post {i}, published by automation_worker.py.",
        )
        for i in range(1, count + 1)
    ]


class AutomationWorker:
    """Drains a deque of publishing tasks while respecting rate limits and keeping the session alive."""

    def __init__(self, config: WorkerConfig, session: SessionManager, tasks: List[PublishTask]) -> None:
        self.config = config
        self.session = session
        self.queue: Deque[PublishTask] = deque(tasks)
        self.total_tasks = len(tasks)
        self.published: List[Tuple[PublishTask, str]] = []
        self.failed: List[PublishTask] = []
        self.rate_limit_events = 0
        self.cooldown_seconds = 0.0

    def run(self) -> bool:
        """Process the queue until it is empty. Returns True when every task was published."""
        started = time.monotonic()
        log("QUEUE", f"Batch loaded: {self.total_tasks} publishing task(s) queued")

        while self.queue:
            task = self.queue.popleft()
            task.attempts += 1
            log(
                "QUEUE",
                f"Dequeued task {task.task_id}/{self.total_tasks} '{task.title}' "
                f"(attempt {task.attempts}, {len(self.queue)} still waiting)",
            )
            try:
                result = self._attempt(task)
            except BaseException:
                self.queue.appendleft(task)  # an in-flight task is never lost (auth failure, Ctrl+C, bug)
                raise

            if result.kind is Kind.PUBLISHED:
                self.published.append((task, result.post_id))
                log(
                    "SUCCESS",
                    f"Task {task.task_id} published as {result.post_id} "
                    f"({len(self.published)}/{self.total_tasks} done)",
                )
            elif result.kind in (Kind.RATE_LIMITED, Kind.TRANSIENT_ERROR):
                self.queue.appendleft(task)  # back to the FRONT: same order, no data loss
                tag = "RATE-LIMIT" if result.kind is Kind.RATE_LIMITED else "QUEUE"
                log(tag, result.detail)
                log(tag, f"Task {task.task_id} re-queued at the FRONT of the queue ({len(self.queue)} task(s) waiting)")
                self._cooldown(result.wait_seconds, tag)
                continue  # retry immediately after the cooldown; no extra human pause needed
            else:
                task.last_error = result.detail
                self.failed.append(task)
                log("ERROR", f"Task {task.task_id} failed permanently: {result.detail}")

            if self.queue:
                self._human_pause()

        self._summary(time.monotonic() - started)
        return not self.failed

    # -- one attempt -------------------------------------------------------------------------
    def _attempt(self, task: PublishTask) -> Result:
        try:
            response = self.session.post_json(PUBLISH_PATH, task.payload)
        except requests.RequestException as exc:
            return self._transient(task, f"network error ({exc.__class__.__name__})")

        status = response.status_code
        if status == 200:
            return Result(Kind.PUBLISHED, post_id=self._extract_post_id(response))
        if status == 429:
            return self._rate_limited(task, response)
        if status >= 500:
            return self._transient(task, f"server error HTTP {status}")
        return Result(Kind.FAILED, detail=f"HTTP {status} - {response.text.strip()[:120]}")

    @staticmethod
    def _extract_post_id(response: requests.Response) -> str:
        try:
            return str(response.json().get("post_id", "unknown"))
        except (ValueError, AttributeError):
            return "unknown"

    def _rate_limited(self, task: PublishTask, response: requests.Response) -> Result:
        self.rate_limit_events += 1
        task.last_error = "HTTP 429 Too Many Requests"
        if task.attempts >= self.config.max_attempts:
            return Result(Kind.FAILED, detail=f"still rate-limited after {task.attempts} attempts")

        header = response.headers.get("Retry-After")
        server_wait = parse_retry_after(header)
        if server_wait is not None:
            low, high = self.config.retry_after_jitter
            jitter = random.uniform(low, high)
            wait = min(server_wait + jitter, self.config.backoff_cap)
            detail = (
                f"HTTP 429 on task {task.task_id} - server asked for Retry-After={header.strip()}; "
                f"cooling down {wait:.1f}s ({server_wait:.1f}s + {jitter:.2f}s jitter)"
            )
        else:
            wait = exponential_backoff(task.attempts, self.config.backoff_base, self.config.backoff_cap)
            shown = repr(header) if header else "absent"
            detail = (
                f"HTTP 429 on task {task.task_id} - Retry-After header is {shown}; "
                f"exponential backoff {wait:.1f}s (attempt {task.attempts})"
            )
        return Result(Kind.RATE_LIMITED, detail=detail, wait_seconds=wait)

    def _transient(self, task: PublishTask, reason: str) -> Result:
        task.last_error = reason
        if task.attempts >= self.config.max_attempts:
            return Result(Kind.FAILED, detail=f"{reason}; giving up after {task.attempts} attempts")
        wait = exponential_backoff(task.attempts, self.config.backoff_base, self.config.backoff_cap)
        return Result(
            Kind.TRANSIENT_ERROR,
            detail=f"Transient failure on task {task.task_id}: {reason}; backing off {wait:.1f}s",
            wait_seconds=wait,
        )

    # -- pacing and reporting ------------------------------------------------------------------
    def _cooldown(self, seconds: float, tag: str) -> None:
        self.cooldown_seconds += seconds
        countdown(seconds, tag, "Cooldown")
        log(tag, "Cooldown complete - resuming the queue")

    def _human_pause(self) -> None:
        delay = human_delay(self.config.min_delay, self.config.max_delay, self.config.delay_jitter)
        log("QUEUE", f"Human-like pause of {delay:.2f}s before the next task ({len(self.queue)} waiting)")
        time.sleep(delay)

    def _summary(self, elapsed: float) -> None:
        log("QUEUE", "Queue drained - batch finished")
        log(
            "SUCCESS" if not self.failed else "ERROR",
            f"Summary: {len(self.published)}/{self.total_tasks} published, {len(self.failed)} failed, "
            f"{self.rate_limit_events} rate-limit event(s), {self.cooldown_seconds:.1f}s total cooldown, "
            f"{elapsed:.1f}s elapsed",
        )
        for task in self.failed:
            log("ERROR", f"  - task {task.task_id} '{task.title}': {task.last_error}")


# ----------------------------------------------------------------------------------------
# Entry point
# ----------------------------------------------------------------------------------------
def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Resilient publishing worker: persistent session, task queue, rate-limit aware."
    )
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL, help=f"API base URL (default: {DEFAULT_BASE_URL})")
    parser.add_argument("--tasks", type=int, default=10, help="Number of publishing tasks to enqueue (default: 10)")
    parser.add_argument(
        "--min-delay", type=float, default=1.0, help="Minimum pause between tasks in seconds (default: 1.0)"
    )
    parser.add_argument(
        "--max-delay", type=float, default=2.5, help="Maximum pause between tasks in seconds (default: 2.5)"
    )
    parser.add_argument(
        "--state-file",
        type=Path,
        default=Path("session_state.json"),
        help="Session state file (default: session_state.json)",
    )
    parser.add_argument("--fresh-login", action="store_true", help="Ignore the saved session and log in again")
    args = parser.parse_args(argv)
    if args.tasks < 1:
        parser.error("--tasks must be at least 1")
    if args.min_delay < 0 or args.max_delay < args.min_delay:
        parser.error("--min-delay must be >= 0 and <= --max-delay")
    return args


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    config = WorkerConfig(
        base_url=args.base_url.rstrip("/"),
        username=os.getenv("MOCK_API_USERNAME", "demo_user"),
        password=os.getenv("MOCK_API_PASSWORD", "demo_password"),
        state_file=args.state_file,
        task_count=args.tasks,
        min_delay=args.min_delay,
        max_delay=args.max_delay,
    )

    if not server_reachable(config.base_url):
        log("ERROR", f"Cannot reach {config.base_url} - is mock_server.py running in another terminal?")
        return 2

    session = SessionManager(config)
    worker = AutomationWorker(config, session, build_tasks(config.task_count))
    try:
        session.ensure_session(force_login=args.fresh_login)
        all_published = worker.run()
    except AuthenticationError as exc:
        log("ERROR", f"Authentication failed: {exc}")
        log("QUEUE", f"Aborted: {len(worker.queue)} task(s) still queued, {len(worker.published)} published")
        return 2
    except KeyboardInterrupt:
        log(
            "QUEUE",
            f"Interrupted by user: {len(worker.queue)} task(s) still queued, {len(worker.published)} published",
        )
        return 130
    return 0 if all_published else 1


if __name__ == "__main__":
    sys.exit(main())
