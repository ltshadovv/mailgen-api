#!/usr/bin/env python3
"""
Stress test for hostupdated.py SessionPool.

Usage:
    1. Start the host:  python hostupdated.py serve
    2. Run this script: python stress_test.py

Config (first match wins):
    1. .env file in this project folder (recommended for stress_test)
    2. MAILGEN_API_KEY environment variable
    3. ~/.config/mailgen_host/config.json (written on first `hostupdated.py serve`)

Optional .env / env vars:
    MAILGEN_API_KEY    API key for X-API-Key header
    MAILGEN_BASE_URL   default http://127.0.0.1:8765
    STRESS_WORKERS     default 20
    STRESS_REQUESTS    default 50
"""

from __future__ import annotations

import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import requests
from dotenv import load_dotenv

PROJECT_DIR = Path(__file__).resolve().parent
load_dotenv(PROJECT_DIR / ".env")

DEFAULT_BASE = os.getenv("MAILGEN_BASE_URL", "http://127.0.0.1:8765")
CONFIG_PATH = (
    Path(os.environ["MAILGEN_HOST_HOME"])
    if os.environ.get("MAILGEN_HOST_HOME")
    else (Path.home() / ".config" / "mailgen_host" / "config.json")
)
WORKERS = int(os.getenv("STRESS_WORKERS", "20"))
REQUESTS_COUNT = int(os.getenv("STRESS_REQUESTS", "50"))
POLL_INTERVAL = float(os.getenv("STRESS_POLL_INTERVAL", "0.2"))


def load_api_key() -> str:
    key = os.getenv("MAILGEN_API_KEY")
    if key:
        return key
    if CONFIG_PATH.exists():
        with open(CONFIG_PATH, encoding="utf-8") as f:
            cfg = json.load(f)
        key = cfg.get("api_key")
        if key:
            return key
    print("[!] No API key found. Use one of:")
    print(f"    1. Create {PROJECT_DIR / '.env'} with:  MAILGEN_API_KEY=your-key-here")
    print("    2. Set MAILGEN_API_KEY in your shell")
    print(f"    3. Run hostupdated.py serve once (writes {CONFIG_PATH})")
    sys.exit(1)


def headers(api_key: str) -> dict:
    return {"X-API-Key": api_key, "Content-Type": "application/json"}


def create_email(base: str, api_key: str, i: int) -> dict[str, Any]:
    t0 = time.monotonic()
    try:
        r = requests.post(
            f"{base}/generate",
            json={"username": f"stress{i}_{int(time.time())}", "domain": "1"},
            headers=headers(api_key),
            timeout=120,
        )
        elapsed = time.monotonic() - t0
        body = r.json() if r.headers.get("content-type", "").startswith("application/json") else {"raw": r.text}
        return {
            "index": i,
            "status": r.status_code,
            "elapsed": round(elapsed, 2),
            "success": body.get("success"),
            "email": (body.get("data") or {}).get("email"),
            "error": body.get("error") or (body.get("data") or {}).get("error"),
        }
    except Exception as e:
        return {"index": i, "status": 0, "elapsed": round(time.monotonic() - t0, 2), "success": False, "error": str(e)}


def fetch_sessions(base: str, api_key: str) -> dict[str, Any]:
    r = requests.get(f"{base}/sessions", headers=headers(api_key), timeout=10)
    r.raise_for_status()
    return r.json().get("data", {})


def fetch_queue(base: str, api_key: str) -> dict[str, Any]:
    r = requests.get(f"{base}/queue", headers=headers(api_key), timeout=10)
    r.raise_for_status()
    return r.json()


def print_session_snapshot(label: str, sessions: dict[str, Any]):
    print(f"\n--- {label} ---")
    for name, info in sessions.items():
        print(
            f"  {name:12} state={info.get('state'):12} "
            f"queue={info.get('queue_size', 0):3} "
            f"job={info.get('current_job') or '-'}"
        )


def print_worker_metrics(sessions: dict[str, Any]):
    print("\n=== Worker Metrics ===")
    for name, info in sessions.items():
        m = info.get("metrics") or {}
        print(f"\n{name}")
        print(f"  processed:          {m.get('jobs_processed', 0)}")
        print(f"  success:            {m.get('jobs_success', 0)}")
        print(f"  failed:             {m.get('jobs_failed', 0)}")
        print(f"  bot_rate_limits:    {m.get('bot_rate_limits', 0)}")
        print(f"  telegram_floodwaits:{m.get('telegram_floodwaits', 0)}")
        print(f"  queue_rejections:   {m.get('queue_rejections', 0)}")
        print(f"  timeouts:           {m.get('timeouts', 0)}")
        print(f"  other_errors:       {m.get('other_errors', 0)}")
        print(f"  max_queue_depth:    {m.get('max_queue_depth', 0)}")
        print(f"  state:              {info.get('state')}")

def verify_postconditions(sessions: dict, queue: dict) -> list[str]:
    issues = []
    total_pending = queue.get("total_pending", 0)
    if total_pending != 0:
        issues.append(f"queue not drained: total_pending={total_pending}")

    for name, info in sessions.items():
        state = info.get("state")
        if state != "ready":
            issues.append(f"{name} stuck in state={state}")
        if info.get("current_job"):
            issues.append(f"{name} still has current_job={info['current_job']}")
        if info.get("queue_size", 0) > 0:
            issues.append(f"{name} queue_size={info['queue_size']}")

    return issues


def main():
    api_key = load_api_key()
    base = DEFAULT_BASE.rstrip("/")

    print(f"Target:     {base}")
    print(f"Workers:    {WORKERS}")
    print(f"Requests:   {REQUESTS_COUNT}")
    print(f"Config:     {CONFIG_PATH}")

    # Pre-flight
    try:
        health = requests.get(f"{base}/health", timeout=5).json()
        print(f"Health:     {health.get('status')} ({health.get('healthy_sessions')}/{health.get('sessions')} sessions ready)")
    except requests.RequestException as e:
        print(f"[!] Cannot reach host at {base}: {e}")
        print("    Start it first: python hostupdated.py serve")
        sys.exit(1)

    snapshots: list[tuple[float, dict]] = []
    stop_poll = False
    run_start = time.monotonic()

    def poll_sessions():
        while not stop_poll:
            try:
                snap = fetch_sessions(base, api_key)
                now = time.monotonic()
                snapshots.append((now, snap))
                ts = now - run_start
                for name, info in sorted(snap.items()):
                    state = info.get("state", "?")
                    print(
                        f"  [{ts:7.2f}] {name:8} {state:>12} q={info.get('queue_size', 0)}",
                        flush=True,
                    )
            except Exception as e:
                print(f"  [poll] error: {e}", flush=True)
            time.sleep(POLL_INTERVAL)

    import threading
    poller = threading.Thread(target=poll_sessions, daemon=True)
    poller.start()

    print(f"\nFiring {REQUESTS_COUNT} concurrent /generate requests...")
    t_start = time.monotonic()
    results: list[dict] = []

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futures = {pool.submit(create_email, base, api_key, i): i for i in range(REQUESTS_COUNT)}
        for fut in as_completed(futures):
            results.append(fut.result())

    stop_poll = True
    poller.join(timeout=2)
    elapsed = time.monotonic() - t_start

    # Summary
    ok = [r for r in results if r.get("success")]
    failed = [r for r in results if not r.get("success")]

    print(f"\n=== Results ===")
    print(f"  Succeeded: {len(ok)}/{REQUESTS_COUNT}")
    print(f"  Failed:    {len(failed)}/{REQUESTS_COUNT}")
    print(f"  Elapsed:   {elapsed:.1f}s")
    if failed:
        errors: dict[str, int] = {}
        for r in failed:
            err = str(r.get("error") or r.get("status"))
            errors[err] = errors.get(err, 0) + 1
        print(f"  error breakdown: {errors}")

    issues: list[str] = []
    if len(ok) != REQUESTS_COUNT:
        issues.append(f"Only {len(ok)}/{REQUESTS_COUNT} requests succeeded")

    # Post-condition check (give workers a moment to settle)
    time.sleep(2)
    final_sessions = fetch_sessions(base, api_key)
    final_queue = fetch_queue(base, api_key)
    print_session_snapshot("Final sessions", final_sessions)
    print_worker_metrics(final_sessions)
    print(f"\nFinal queue: total_pending={final_queue.get('total_pending', '?')}")

    issues.extend(verify_postconditions(final_sessions, final_queue))

    # Check for mixed replies (same email returned twice)
    emails = [r["email"] for r in ok if r.get("email")]
    dupes = len(emails) - len(set(emails))
    if dupes:
        issues.append(f"duplicate emails in responses: {dupes}")

    # Check state alternation during run
    if len(snapshots) >= 2:
        states_seen: dict[str, set] = {}
        for _, snap in snapshots:
            for name, info in snap.items():
                states_seen.setdefault(name, set()).add(info.get("state"))
        busy_seen = any("busy" in s for s in states_seen.values())
        ready_seen = any("ready" in s for s in states_seen.values())
        print(f"\nStates observed during run:")
        for name, states in states_seen.items():
            print(f"  {name}: {sorted(states)}")
        if not (busy_seen and ready_seen) and len(final_sessions) > 1:
            issues.append("expected BUSY/READY alternation across workers during load")

    if len(final_sessions) > 1 and len(ok) == REQUESTS_COUNT:
        usage = {
            name: (info.get("metrics") or {}).get("jobs_processed", 0)
            for name, info in final_sessions.items()
        }
        idle = [name for name, count in usage.items() if count == 0]
        if idle:
            issues.append(f"workers received no jobs: {', '.join(idle)}")
        elif max(usage.values()) - min(usage.values()) > REQUESTS_COUNT // 2:
            issues.append(f"uneven job distribution: {usage}")

    if issues:
        print("\n*** VERIFICATION FAILED ***")
        for issue in issues:
            print(f"  - {issue}")
        sys.exit(1)

    print("\n*** VERIFICATION PASSED ***")
    print("  no stuck BUSY workers, queues drained, all READY")


if __name__ == "__main__":
    main()