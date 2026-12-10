# Resilient Web/API Automation - Proof of Concept

A compact reference project showing how to build an automation client that **survives rate limits and expired sessions** instead of crashing, losing work, or hammering a server.

It ships with a local mock API that behaves like a strict real-world service, and a worker that publishes a batch of posts to it while handling session persistence, queueing, pacing and `HTTP 429` recovery.

## The problem it solves

Automated workflows that talk to web services tend to fail in the same three ways:

1. **Repeated logins.** Authenticating on every run is slow, noisy, and often rate-limited or flagged by abuse detection itself.
2. **Rate limiting (HTTP 429).** Firing requests as fast as possible gets the client throttled. Naive scripts either crash or retry immediately, which makes the situation worse.
3. **Lost or reordered work.** When a request fails in the middle of a batch, tasks get skipped, duplicated or processed out of order.

This project demonstrates a small architecture that addresses all three, using only `requests` and the Python standard library.

## Features

- **Persistent sessions** - cookies are stored in `session_state.json` and reused across runs; a new login happens only when a `401` proves the session is no longer valid.
- **Queue-based execution** - a `collections.deque` holds the batch; failed tasks go back to the *front* of the queue, so order is preserved and nothing is dropped.
- **Human-like pacing** - randomized delays (`random.uniform`) with jitter between tasks.
- **Rate-limit aware** - honors `Retry-After` (seconds or HTTP-date), falls back to exponential backoff with jitter, and logs a live cooldown countdown.
- **Readable logs** - timestamps and status tags: `[SESSION]`, `[QUEUE]`, `[RATE-LIMIT]`, `[SUCCESS]`, `[ERROR]`.

## Project structure

```text
.
├── mock_server.py        # Local test API (standard library only)
├── automation_worker.py  # Resilient client (requests)
├── requirements.txt      # Single runtime dependency: requests
└── README.md
```

## Architecture

```mermaid
flowchart TD
    A([Start]) --> B{Valid saved session?}
    B -- yes --> D[Reuse stored cookies]
    B -- no --> C[POST /login and persist cookies]
    C --> E
    D --> E[Dequeue next task with popleft]
    E --> F[POST /publish]
    F -- 200 --> G[Log SUCCESS and wait a human-like delay]
    F -- 401 --> H[Re-authenticate, persist, replay request once]
    F -- 429 --> I[Read Retry-After or use exponential backoff plus jitter]
    H --> F
    I --> J[appendleft: task returns to the FRONT of the queue]
    J --> K[Countdown cooldown]
    K --> E
    G --> L{Queue empty?}
    L -- no --> E
    L -- yes --> M([Print summary])
```

### 1. Session persistence (`SessionManager`)

- The cookie jar of the `requests.Session` is serialized to `session_state.json` (name, value, domain, path, expiry).
- The file is written **atomically** (temp file + `os.replace`) with owner-only permissions (`0600`), so a crash can never leave a half-written session behind.
- On startup the saved state is reused only if it belongs to the same server and user and its cookie has not expired locally. No login request is made in that case.
- Validation is **lazy**: the stored session is trusted until the server says otherwise. A `401` triggers exactly one re-authentication, the state file is rewritten, and the same request is replayed. If the replay is rejected again, the worker aborts with the queue intact instead of looping forever.

### 2. Task queue (`AutomationWorker`)

- `deque.popleft()` takes the next task; `deque.appendleft()` puts a task back at the **front**. Both are O(1).
- Re-queueing at the front means a task that hit a rate limit is retried *before* anything else, so processing order is preserved and no task is lost.
- If the run is interrupted (Ctrl+C, unrecoverable authentication failure), the in-flight task is returned to the queue before the program exits.
- Between successful tasks the worker sleeps for `random.uniform(min_delay, max_delay)` plus symmetric jitter, so request timing never forms a fixed pattern.
- Each task has an attempt budget (`max_attempts`, default 8). Exhausted tasks are reported in the final summary instead of retrying forever.

### 3. Backoff strategy

| Situation | Behavior |
|---|---|
| `429` with a valid `Retry-After` (seconds or HTTP-date) | Wait that long **plus 0.25-1.0 s of jitter**, so several workers do not wake up in lockstep and small clock or rounding differences are absorbed. |
| `429` with a missing or unusable `Retry-After` | Exponential backoff: `min(60, 1 * 2^(attempt-1))` seconds plus up to 25 % jitter (about 1 s, 2 s, 4 s, 8 s, ...). |
| Network errors and `5xx` responses | Same exponential backoff, task re-queued at the front. |
| Other `4xx` (for example `400`) | Not retried; the task is recorded as failed. |

Every cooldown is capped at 60 seconds and is logged as a live countdown.

## Setup

Requires Python 3.9 or newer (developed and tested on 3.12). Put the four files in one folder and open a terminal there.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

On macOS and Linux, use `python3` in place of `python` if `python` is not available.

## Running the demo (two terminals)

**Terminal 1 - start the mock API**

```bash
python mock_server.py
```

You should see the server listening on `http://127.0.0.1:8765`.

**Terminal 2 - run the worker**

```bash
python automation_worker.py
```

Watch both terminals. The server allows only **2 requests per 6 seconds** on `POST /publish`, while the worker sends a request roughly every 1-3 seconds, so `429` responses appear within the first few tasks. Abridged worker output (timings differ on every run because delays are randomized):

```text
2026-12-10 21:43:13 [SESSION]    No saved session found at 'session_state.json'
2026-12-10 21:43:13 [SESSION]    Logging in as 'demo_user' at http://127.0.0.1:8765/login
2026-12-10 21:43:13 [SESSION]    Login successful - session stored in 'session_state.json'
2026-12-10 21:43:13 [QUEUE]      Batch loaded: 10 publishing task(s) queued
2026-12-10 21:43:13 [QUEUE]      Dequeued task 1/10 'Weekly product update #1' (attempt 1, 9 still waiting)
2026-12-10 21:43:13 [SUCCESS]    Task 1 published as post_0001 (1/10 done)
2026-12-10 21:43:13 [QUEUE]      Human-like pause of 1.03s before the next task (9 waiting)
2026-12-10 21:43:14 [QUEUE]      Dequeued task 2/10 'Release notes #2' (attempt 1, 8 still waiting)
2026-12-10 21:43:14 [SUCCESS]    Task 2 published as post_0002 (2/10 done)
2026-12-10 21:43:14 [QUEUE]      Human-like pause of 1.51s before the next task (8 waiting)
2026-12-10 21:43:16 [QUEUE]      Dequeued task 3/10 'Community spotlight #3' (attempt 1, 7 still waiting)
2026-12-10 21:43:16 [RATE-LIMIT] HTTP 429 on task 3 - server asked for Retry-After=4; cooling down 4.6s (4.0s + 0.64s jitter)
2026-12-10 21:43:16 [RATE-LIMIT] Task 3 re-queued at the FRONT of the queue (8 task(s) waiting)
2026-12-10 21:43:16 [RATE-LIMIT] Cooldown:  4.6s remaining
2026-12-10 21:43:17 [RATE-LIMIT] Cooldown:  3.6s remaining
2026-12-10 21:43:18 [RATE-LIMIT] Cooldown:  2.6s remaining
2026-12-10 21:43:19 [RATE-LIMIT] Cooldown:  1.6s remaining
2026-12-10 21:43:20 [RATE-LIMIT] Cooldown:  0.6s remaining
2026-12-10 21:43:21 [RATE-LIMIT] Cooldown complete - resuming the queue
2026-12-10 21:43:21 [QUEUE]      Dequeued task 3/10 'Community spotlight #3' (attempt 2, 7 still waiting)
2026-12-10 21:43:21 [SUCCESS]    Task 3 published as post_0003 (3/10 done)
...
2026-12-10 21:43:43 [QUEUE]      Queue drained - batch finished
2026-12-10 21:43:43 [SUCCESS]    Summary: 10/10 published, 0 failed, 4 rate-limit event(s), 18.1s total cooldown, 30.2s elapsed
```

What to look for:

- In the sample above, task 3 receives a `429`, goes back to the **front** of the queue, waits out the cooldown, and is published on its second attempt. Post IDs (`post_0001`, `post_0002`, `post_0003`, ...) stay strictly in task order.
- In the server terminal, each `[RATE-LIMIT] 429 ...` line is followed by a successful `[PUBLISH] 200 ...` once the worker returns.

## More scenarios

| # | Scenario | How to trigger it | What you should see |
|---|---|---|---|
| A | Session reuse | Run `python automation_worker.py` a second time | `[SESSION] Restored 1 cookie(s) ... login skipped`; the server log has no new `[LOGIN]` line |
| B | Automatic re-authentication | Stop the server with Ctrl+C, start it again (sessions live in memory), then run the worker | `[SESSION] HTTP 401 Unauthorized ... re-authenticating`, a new login, and the request is replayed |
| C | Exponential-backoff fallback | `python mock_server.py --no-retry-after`, then run the worker | `Retry-After header is absent; exponential backoff 1.2s (attempt 1)`, then about 2 s, 4 s, ... until the task succeeds |
| D | Session expiring mid-run | `python mock_server.py --session-ttl 8`, then `python automation_worker.py --fresh-login` | One or more transparent re-logins while the batch continues |
| E | Server not running | Run the worker with the server stopped | One clear `[ERROR]` message and exit code `2` instead of long retries |
| F | Interruption | Press Ctrl+C during a run | Log line with the number of tasks still queued, exit code `130` |

## Command-line reference

`mock_server.py`

| Option | Default | Description |
|---|---|---|
| `--host` | `127.0.0.1` | Interface to bind |
| `--port` | `8765` | Port to listen on |
| `--session-ttl` | `900` | Session lifetime in seconds |
| `--no-retry-after` | off | Omit the `Retry-After` header on `429` to exercise the backoff fallback |

`automation_worker.py`

| Option | Default | Description |
|---|---|---|
| `--base-url` | `http://127.0.0.1:8765` | API base URL |
| `--tasks` | `10` | Number of publishing tasks to enqueue |
| `--min-delay` / `--max-delay` | `1.0` / `2.5` | Bounds of the pause between tasks, in seconds |
| `--state-file` | `session_state.json` | Where the session is persisted |
| `--fresh-login` | off | Ignore the saved session and log in again |

Credentials come from the environment (`MOCK_API_USERNAME`, `MOCK_API_PASSWORD`) and default to the demo account `demo_user` / `demo_password`.

Exit codes: `0` all tasks published, `1` some tasks failed, `2` authentication failure or server unreachable, `130` interrupted by the user.

## Mock API reference

| Endpoint | Behavior |
|---|---|
| `POST /login` | Body `{"username", "password"}`. Returns `200` and sets a `session_id` cookie, or `401` for bad credentials. |
| `POST /publish` | Needs the session cookie (`401` otherwise). Body `{"title", "body"}`. Returns `429` with `Retry-After` when more than 2 requests arrive inside a 6-second sliding window, `400` for an invalid payload, otherwise `200` with a `post_id`. |

Quick manual check with curl:

```bash
curl -i -c cookies.txt -X POST http://127.0.0.1:8765/login \
  -H "Content-Type: application/json" \
  -d '{"username":"demo_user","password":"demo_password"}'

curl -i -b cookies.txt -X POST http://127.0.0.1:8765/publish \
  -H "Content-Type: application/json" \
  -d '{"title":"Hello","body":"First post"}'
```

## Design notes and production hardening

- **Why not `urllib3.Retry` or an `HTTPAdapter`?** Adapter-level retries are invisible to the application: they cannot re-queue a task, persist state, or produce one coherent log of the cooldown. Implementing the policy at the queue level keeps ordering, observability and control in one place.
- **Idempotency.** A timeout can mean the server processed the request but the response was lost. In production, send an `Idempotency-Key` header per task so that retries can never create duplicates.
- **Durable queue.** The queue lives in memory. For crash recovery across process restarts, persist it (SQLite or a JSON file) next to the session state.
- **Multiple workers.** When several workers share one account, move session state and rate-limit budgeting into shared storage (for example Redis) and use a shared token bucket.
- **Operations.** Emit structured (JSON) logs and metrics, and add a circuit breaker for sustained failure.
- **Secrets.** `session_state.json` contains a live session token. Keep it out of version control and pass credentials through the environment:

```gitignore
session_state.json
session_state.json.tmp
.venv/
__pycache__/
```

## Troubleshooting

- **`Cannot reach http://127.0.0.1:8765`** - start `mock_server.py` first, or make sure `--port` and `--base-url` agree.
- **Port already in use** - start the server with `--port 8766` and the worker with `--base-url http://127.0.0.1:8766`.
- **Corporate or system HTTP proxy** - exclude loopback addresses, for example `NO_PROXY=127.0.0.1` (macOS/Linux) or `$env:NO_PROXY="127.0.0.1"` (PowerShell).
- **Reset the demo** - delete `session_state.json`, or run the worker with `--fresh-login`.
