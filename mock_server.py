#!/usr/bin/env python3
"""
mock_server.py - Local mock publishing API for exercising a resilient automation client.

Endpoints
---------
POST /login
    Body:    {"username": "demo_user", "password": "demo_password"}
    200 OK   Issues a session: "Set-Cookie: session_id=<token>" (the token is also in the JSON body).
    401      Invalid credentials.
    400      Malformed JSON.

POST /publish
    Cookie:  session_id=<token>
    Body:    {"title": "...", "body": "..."}
    401      Missing, invalid or expired session.
    429      More than 2 requests inside a 6-second sliding window (includes a Retry-After header).
    400      Malformed payload.
    200 OK   {"status": "published", "post_id": "post_0001", ...}

Only the Python standard library is used, so there is nothing to install for this file.

Usage
-----
    python mock_server.py [--host 127.0.0.1] [--port 8765] [--session-ttl 900] [--no-retry-after]
"""

from __future__ import annotations

import argparse
import json
import math
import secrets
import threading
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime
from http import HTTPStatus
from http.cookies import CookieError, SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Deque, Dict, Optional, Tuple

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8765
DEFAULT_SESSION_TTL_SECONDS = 900.0

MOCK_USERS = {"demo_user": "demo_password"}  # demo credentials only
SESSION_COOKIE_NAME = "session_id"

RATE_LIMIT_MAX_REQUESTS = 2        # at most this many requests ...
RATE_LIMIT_WINDOW_SECONDS = 6.0    # ... inside any sliding window of this length


def server_log(tag: str, message: str) -> None:
    """Print one timestamped, tagged line (a single print call keeps lines intact across threads)."""
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    label = f"[{tag}]"
    print(f"{timestamp} {label:<12} {message}", flush=True)


@dataclass(frozen=True)
class RateDecision:
    allowed: bool
    used: int          # requests currently counted in the window (including this one when allowed)
    retry_after: int   # whole seconds until a slot frees up (0 when allowed)


class ServerState:
    """Thread-safe, in-memory state: sessions, per-user rate-limit windows and the post counter."""

    def __init__(self, session_ttl: float, send_retry_after: bool = True) -> None:
        self.session_ttl = session_ttl
        self.send_retry_after = send_retry_after
        self._lock = threading.Lock()
        self._sessions: Dict[str, Tuple[str, float]] = {}   # token -> (username, expires_at)
        self._windows: Dict[str, Deque[float]] = {}         # username -> timestamps of accepted calls
        self._published = 0

    def create_session(self, username: str) -> str:
        token = secrets.token_urlsafe(24)
        with self._lock:
            self._sessions[token] = (username, time.monotonic() + self.session_ttl)
        return token

    def user_for_token(self, token: Optional[str]) -> Optional[str]:
        """Return the session owner, or None when the token is unknown or expired."""
        if not token:
            return None
        with self._lock:
            entry = self._sessions.get(token)
            if entry is None:
                return None
            username, expires_at = entry
            if time.monotonic() >= expires_at:
                del self._sessions[token]
                return None
            return username

    def check_rate_limit(self, username: str) -> RateDecision:
        """Sliding-window log: allow RATE_LIMIT_MAX_REQUESTS calls per RATE_LIMIT_WINDOW_SECONDS.

        Rejected calls are not recorded, so Retry-After is exactly the time until the oldest
        accepted call leaves the window (rounded up to whole seconds, as the header requires).
        """
        now = time.monotonic()
        with self._lock:
            window = self._windows.setdefault(username, deque())
            while window and now - window[0] >= RATE_LIMIT_WINDOW_SECONDS:
                window.popleft()
            if len(window) >= RATE_LIMIT_MAX_REQUESTS:
                wait = window[0] + RATE_LIMIT_WINDOW_SECONDS - now
                return RateDecision(False, len(window), max(1, math.ceil(wait)))
            window.append(now)
            return RateDecision(True, len(window), 0)

    def next_post_id(self) -> str:
        with self._lock:
            self._published += 1
            return f"post_{self._published:04d}"


class MockAPIHandler(BaseHTTPRequestHandler):
    server_version = "MockPublishAPI/1.0"
    protocol_version = "HTTP/1.1"  # keep-alive: every response must carry a correct Content-Length

    @property
    def state(self) -> ServerState:
        return self.server.state  # type: ignore[attr-defined]

    def log_message(self, format: str, *args) -> None:  # noqa: A002 - signature fixed by the stdlib
        """Silence the default access log; each route emits its own tagged line instead."""

    # ------------------------------------------------------------------ helpers
    def _read_body(self) -> bytes:
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = 0
        return self.rfile.read(length) if length > 0 else b""

    @staticmethod
    def _parse_json_object(raw: bytes) -> Optional[dict]:
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return None
        return data if isinstance(data, dict) else None

    def _session_token(self) -> Optional[str]:
        raw_cookie = self.headers.get("Cookie")
        if not raw_cookie:
            return None
        jar = SimpleCookie()
        try:
            jar.load(raw_cookie)
        except CookieError:
            return None
        morsel = jar.get(SESSION_COOKIE_NAME)
        return morsel.value if morsel else None

    def _send_json(self, status: HTTPStatus, payload: dict, headers: Optional[Dict[str, str]] = None) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status.value)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    # ------------------------------------------------------------------ routing
    def do_GET(self) -> None:
        self._send_json(HTTPStatus.METHOD_NOT_ALLOWED, {"error": "method_not_allowed"}, {"Allow": "POST"})

    def do_POST(self) -> None:
        raw = self._read_body()  # always drain the body first so keep-alive connections stay in sync
        route = self.path.split("?", 1)[0]
        if route == "/login":
            self._handle_login(raw)
        elif route == "/publish":
            self._handle_publish(raw)
        else:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "not_found"})

    # ------------------------------------------------------------------ POST /login
    def _handle_login(self, raw: bytes) -> None:
        data = self._parse_json_object(raw)
        if data is None:
            server_log("LOGIN", "400 malformed JSON body")
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid_json"})
            return

        username = str(data.get("username", ""))
        password = str(data.get("password", ""))
        expected = MOCK_USERS.get(username)
        if expected is None or not secrets.compare_digest(password.encode("utf-8"), expected.encode("utf-8")):
            server_log("LOGIN", f"401 rejected credentials for user={username!r}")
            self._send_json(HTTPStatus.UNAUTHORIZED, {"error": "invalid_credentials"})
            return

        token = self.state.create_session(username)
        max_age = max(1, int(self.state.session_ttl))
        cookie = f"{SESSION_COOKIE_NAME}={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age={max_age}"
        server_log("LOGIN", f"200 user={username} token={token[:8]}... ttl={max_age}s")
        self._send_json(
            HTTPStatus.OK,
            {"status": "authenticated", "token": token, "expires_in": max_age},
            {"Set-Cookie": cookie},
        )

    # ------------------------------------------------------------------ POST /publish
    def _handle_publish(self, raw: bytes) -> None:
        # 1) Authentication
        username = self.state.user_for_token(self._session_token())
        if username is None:
            server_log("AUTH", "401 missing, invalid or expired session")
            self._send_json(
                HTTPStatus.UNAUTHORIZED,
                {"error": "unauthorized", "message": "Missing, invalid or expired session. Please log in."},
            )
            return

        # 2) Rate limiting (every request that reaches the endpoint counts)
        decision = self.state.check_rate_limit(username)
        if not decision.allowed:
            body: dict = {"error": "rate_limited", "message": "Too many requests. Slow down."}
            headers: Dict[str, str] = {}
            if self.state.send_retry_after:
                body["retry_after"] = decision.retry_after
                headers["Retry-After"] = str(decision.retry_after)
            note = f"Retry-After={decision.retry_after}s" if headers else "Retry-After header suppressed"
            server_log("RATE-LIMIT", f"429 user={username} window={decision.used}/{RATE_LIMIT_MAX_REQUESTS} {note}")
            self._send_json(HTTPStatus.TOO_MANY_REQUESTS, body, headers)
            return

        # 3) Payload validation
        data = self._parse_json_object(raw) or {}
        title, body_text = data.get("title"), data.get("body")
        if not (isinstance(title, str) and title.strip() and isinstance(body_text, str) and body_text.strip()):
            server_log("PUBLISH", "400 payload must contain non-empty string fields 'title' and 'body'")
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error": "invalid_payload", "message": "'title' and 'body' must be non-empty strings."},
            )
            return

        # 4) Success
        post_id = self.state.next_post_id()
        server_log(
            "PUBLISH",
            f"200 {post_id} title={title!r} window={decision.used}/{RATE_LIMIT_MAX_REQUESTS}",
        )
        self._send_json(HTTPStatus.OK, {"status": "published", "post_id": post_id, "title": title})


class MockServer(ThreadingHTTPServer):
    """ThreadingHTTPServer that carries the shared in-memory state for all request handlers."""

    daemon_threads = True

    def __init__(self, address: Tuple[str, int], state: ServerState) -> None:
        super().__init__(address, MockAPIHandler)
        self.state = state


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Mock publishing API with sessions and strict rate limiting.")
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"Interface to bind (default: {DEFAULT_HOST})")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"Port to listen on (default: {DEFAULT_PORT})")
    parser.add_argument(
        "--session-ttl",
        type=float,
        default=DEFAULT_SESSION_TTL_SECONDS,
        help="Session lifetime in seconds (default: 900). Use a small value to watch re-authentication mid-run.",
    )
    parser.add_argument(
        "--no-retry-after",
        action="store_true",
        help="Omit the Retry-After header on 429 responses to exercise the client's exponential-backoff fallback.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    state = ServerState(session_ttl=args.session_ttl, send_retry_after=not args.no_retry_after)
    try:
        server = MockServer((args.host, args.port), state)
    except OSError as exc:
        server_log("ERROR", f"Cannot bind to {args.host}:{args.port} - {exc}")
        return 1

    server_log("SERVER", f"Mock API listening on http://{args.host}:{args.port}  (press Ctrl+C to stop)")
    server_log("SERVER", f"Demo credentials: {next(iter(MOCK_USERS))} / {next(iter(MOCK_USERS.values()))}")
    server_log(
        "SERVER",
        f"POST /publish allows {RATE_LIMIT_MAX_REQUESTS} requests per {RATE_LIMIT_WINDOW_SECONDS:g}s | "
        f"session TTL {args.session_ttl:g}s | Retry-After header {'off' if args.no_retry_after else 'on'}",
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server_log("SERVER", "Shutting down")
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
