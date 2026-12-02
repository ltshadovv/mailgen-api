#!/usr/bin/env python3
"""
MailGen_hostupdated.py — Modern multi-session FakeMail bot host + local HTTP API
================================================================================
A complete rewrite of host.py with a clean SessionPool / SessionWorker architecture.

Key improvements:
- Supports multiple Telegram accounts (sessions) out of the box
- Each SessionWorker owns its own event loop, queue, Telethon client, reconnect logic, FloodWait handling
- SessionPool schedules jobs across workers (round-robin + health-aware)
- Backward compatible: old single-session config.json is automatically upgraded to a 1-element pool
- All public HTTP routes remain unchanged (/generate, /otp, /mailboxes, /inbox, /mailbox, /poll, etc.)
- Shared resources: RECENT_MAILS buffer, OTP_CACHE, mail storage
- Robust watchdog, metrics, and health reporting per session + global

Run exactly like before:

    python hostupdated.py -p +911234567890
    python hostupdated.py -api 9844616 abcdef123456
    python hostupdated.py serve

Or with multiple sessions (new format in config.json):

    {
      "sessions": [
        {"name": "primary", "phone": "+91...", "api_id": 123, "api_hash": "..."},
        {"name": "backup",  "phone": "+1...", "api_id": 456, "api_hash": "..."}
      ]
    }

The Flask API is identical. Existing main.py / callers do not need changes.
Only the internal implementation changed for scalability and maintainability.

Storage layout (same as before, plus per-session):
    ~/.config/mailgen_host/config.json
    ~/.config/mailgen_host/session/          (now contains multiple .session files)
    ~/.config/mailgen_host/mails/
    ~/.config/mailgen_host/logs/

Override base dir with MAILGEN_HOST_HOME.
"""

from __future__ import annotations

import os
import sys
import platform
import time
import json
import logging
import re
import secrets
import threading
import asyncio
import atexit
import getpass
import argparse
from collections import OrderedDict, deque
from concurrent.futures import Future, TimeoutError as FutureTimeoutError
from datetime import datetime, timedelta, timezone
from enum import Enum
from functools import wraps
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

import requests
from bs4 import BeautifulSoup
import tenacity

# ---------------------------------------------------------------------------
# Console setup
# ---------------------------------------------------------------------------
def _prepare_console():
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
    if platform.system() == "Windows":
        try:
            os.system("chcp 65001 >NUL 2>&1")
        except Exception:
            pass

_prepare_console()

# ---------------------------------------------------------------------------
# Windows event loop policy (must be set before any asyncio loops are created)
# ---------------------------------------------------------------------------
if platform.system() == "Windows":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

# ---------------------------------------------------------------------------
# Dependency check
# ---------------------------------------------------------------------------
_MISSING = []
try:
    import rich
except ImportError:
    _MISSING.append("rich")
try:
    import telethon
except ImportError:
    _MISSING.append("telethon")
try:
    import flask
except ImportError:
    _MISSING.append("flask")

if _MISSING:
    print("hostupdated.py needs packages that are not installed:\n")
    print(f"    pip install {' '.join(_MISSING)}\n")
    print("For SOCKS5 proxy support also: pip install pysocks")
    sys.exit(1)

from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from telethon import TelegramClient, events
from telethon.errors import (
    SessionPasswordNeededError,
    FloodWaitError,
    PhoneCodeInvalidError,
    PhoneCodeExpiredError,
)
from flask import Flask, request, jsonify

__version__ = "2.0.0-hostupdated"

console = Console()

# ---------------------------------------------------------------------------
# Paths & Constants
# ---------------------------------------------------------------------------
def _home_dir() -> Path:
    try:
        return Path.home()
    except RuntimeError:
        return Path.cwd()

BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = BASE_DIR / "config.json"
SESSION_DIR = BASE_DIR / "session"
SESSION_DIR.mkdir(parents=True, exist_ok=True)
MAILS_DIR = BASE_DIR / "mails"
LOGS_DIR = BASE_DIR / "logs"
LOG_FILE = LOGS_DIR / "host.log"

BOT_USERNAME = "fakemailbot"
SEP_RUN = "➖" * 5
LIST_HEADER_HINT = "here are the list of fake mail ids you have"
NEW_MAIL_HINT = "your new fake mail id is"

DOMAIN_MAP = {
    "1": "@hi2.in",
    "2": "@telegmail.com",
    "hi2.in": "@hi2.in",
    "telegmail.com": "@telegmail.com",
}

ON_TAKEN_OPTIONS = {
    "retry": "retry",
    "error": "error",
    "random": "random",
    1: "retry",
    2: "error",
    3: "random",
}

OTP_METHODS = {
    1: "HTML Button",
    2: "Telegram Text Parse",
    3: "Cached / Full Content",
}

DEFAULT_MAX_RETRY = 3
QUEUE_MAXSIZE = 100
DEFAULT_SESSION_NAME = "primary"

# API Response Standards
SUCCESS = {"success": True}
ERROR_EMAIL_TAKEN = "EMAIL_ALREADY_EXISTS"
ERROR_OTP_NOT_FOUND = "OTP_NOT_FOUND"
ERROR_GENERATION_FAILED = "EMAIL_GENERATION_FAILED"
ERROR_MISSING_PARAMS = "MISSING_PARAMS"

BANNER = r"""
███╗   ███╗ █████╗ ██╗██╗      ██████╗ ███████╗███╗   ██╗    ██╗  ██╗ ██████╗ ███████╗████████╗
████╗ ████║██╔══██╗██║██║     ██╔════╝ ██╔════╝████╗  ██║    ██║  ██║██╔═══██╗██╔════╝╚══██╔══╝
██╔████╔██║███████║██║██║     ██║  ███╗█████╗  ██╔██╗ ██║    ███████║██║   ██║███████╗   ██║
██║╚██╔╝██║██╔══██║██║██║     ██║   ██║██╔══╝  ██║╚██╗██║    ██╔══██║██║   ██║╚════██║   ██║
██║ ╚═╝ ██║██║  ██║██║███████╗╚██████╔╝███████╗██║ ╚████║    ██║  ██║╚██████╔╝███████║   ██║
╚═╝     ╚═╝╚═╝  ╚═╝╚═╝╚══════╝ ╚═════╝ ╚══════╝╚═╝  ╚═══╝    ╚═╝  ╚═╝ ╚═════╝ ╚══════╝   ╚═╝
"""
BANNER_FALLBACK = "=== MailGen HOST (updated) v2 ==="

log = logging.getLogger("mailgen_hostupdated")

def _print_banner():
    try:
        console.print(BANNER, style="bold green")
    except Exception:
        console.print(BANNER_FALLBACK, style="bold green")

# ---------------------------------------------------------------------------
# TTLCache (shared)
# ---------------------------------------------------------------------------
class TTLCache:
    def __init__(self, maxsize: int = 500, ttl: int = 86400):
        self.cache: OrderedDict = OrderedDict()
        self.maxsize = maxsize
        self.ttl = ttl

    def get(self, key: str):
        if key not in self.cache:
            return None
        value, timestamp = self.cache[key]
        if time.time() - timestamp > self.ttl:
            del self.cache[key]
            return None
        self.cache.move_to_end(key)
        return value

    def set(self, key: str, value: Any):
        self.cache[key] = (value, time.time())
        self.cache.move_to_end(key)
        if len(self.cache) > self.maxsize:
            self.cache.popitem(last=False)

OTP_CACHE = TTLCache(maxsize=500, ttl=86400)

# Shared recent mails buffer (fed by live monitors of all workers)
RECENT_MAILS: deque = deque(maxlen=2000)
_buffer_lock = threading.Lock()

def ensure_dirs():
    for d in (BASE_DIR, SESSION_DIR, MAILS_DIR, LOGS_DIR):
        d.mkdir(parents=True, exist_ok=True)

def setup_logging():
    ensure_dirs()
    logging.basicConfig(
        filename=str(LOG_FILE),
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        force=True,
    )

# ---------------------------------------------------------------------------
# Config (supports legacy single-session + new multi-session)
# ---------------------------------------------------------------------------
DEFAULT_CONFIG = {
    "sessions": [],
    "proxy": None,
    "api_key": None,
}

LEGACY_KEYS = ("phone", "api_id", "api_hash")

def load_config() -> dict:
    ensure_dirs()
    cfg = dict(DEFAULT_CONFIG)

    if CONFIG_PATH.exists():
        try:
            with open(CONFIG_PATH, "r", encoding="utf-8") as f:
                loaded = json.load(f)
                cfg.update(loaded)
        except Exception as e:
            console.print(f"[bold red][!] Failed to read config: {e}[/bold red]")

    # Environment overrides (legacy single session style)
    phone = os.getenv("PHONE")
    if phone:
        # If using legacy env, we will convert later
        cfg["_env_phone"] = phone
    api_id = os.getenv("API_ID")
    if api_id:
        try:
            cfg["_env_api_id"] = int(api_id)
        except ValueError:
            pass
    if os.getenv("API_HASH"):
        cfg["_env_api_hash"] = os.getenv("API_HASH")
    if os.getenv("MAILGEN_API_KEY"):
        cfg["api_key"] = os.getenv("MAILGEN_API_KEY")

    return cfg

def save_config(cfg: dict):
    ensure_dirs()
    # Never persist transient _env_ keys
    clean = {k: v for k, v in cfg.items() if not k.startswith("_env_")}
    with open(CONFIG_PATH, "w", encoding="utf-8") as f:
        json.dump(clean, f, indent=2)
    try:
        os.chmod(CONFIG_PATH, 0o600)
    except OSError:
        pass

def migrate_legacy_config(cfg: dict) -> dict:
    """Convert old single-session config to new multi-session format if needed."""
    if cfg.get("sessions"):
        return cfg  # already new format

    has_legacy = any(cfg.get(k) for k in LEGACY_KEYS)
    if not has_legacy:
        return cfg

    phone = cfg.get("phone") or cfg.get("_env_phone")
    api_id = cfg.get("api_id") or cfg.get("_env_api_id")
    api_hash = cfg.get("api_hash") or cfg.get("_env_api_hash")

    if phone and api_id and api_hash:
        legacy_session = {
            "name": DEFAULT_SESSION_NAME,
            "phone": phone,
            "api_id": int(api_id),
            "api_hash": api_hash,
            "enabled": True,
        }
        cfg["sessions"] = [legacy_session]
        # Keep legacy keys for backward display but mark migrated
        console.print("[yellow]Migrated legacy single-session config → sessions list[/yellow]")
        save_config(cfg)
    return cfg

def get_sessions(cfg: dict) -> List[dict]:
    cfg = migrate_legacy_config(cfg)
    sessions = cfg.get("sessions", [])
    # Filter enabled ones
    return [s for s in sessions if s.get("enabled", True)]

def _require_sessions(cfg: dict) -> bool:
    sessions = get_sessions(cfg)
    if not sessions:
        console.print("[bold red][!] No sessions configured.[/bold red]")
        console.print("Use -p / -api or edit config.json (see --help)")
        return False
    return True

def _build_proxy(cfg: dict):
    proxy = cfg.get("proxy")
    if not proxy:
        return None
    return ("socks5", proxy["host"], int(proxy["port"]), True, proxy.get("user"), proxy.get("pass"))

def _mask_phone(phone: Optional[str]) -> str:
    if not phone:
        return "(not set)"
    return f"{phone[:3]}{'*' * 7}"

def _mask_secret(secret: Optional[str], keep: int = 4) -> str:
    if not secret:
        return "(not set)"
    s = str(secret)
    if len(s) <= keep:
        return "*" * max(len(s), 4)
    return s[:keep] + "*" * max(len(s) - keep, 4)

def show_config():
    cfg = load_config()
    cfg = migrate_legacy_config(cfg)
    sessions = get_sessions(cfg)

    table = Table(show_header=False, box=None, padding=(0, 2))
    table.add_row("API Key", _mask_secret(cfg.get("api_key"), keep=6))
    proxy = cfg.get("proxy")
    table.add_row("Proxy", f"{proxy.get('host')}:{proxy.get('port')}" if proxy else "(not set)")
    table.add_row("Config file", str(CONFIG_PATH))
    table.add_row("Session dir", str(SESSION_DIR))
    table.add_row("Sessions configured", str(len(sessions)))

    for i, s in enumerate(sessions, 1):
        table.add_row(
            f"  Session {i}",
            f"{s.get('name', 'unnamed')} | {_mask_phone(s.get('phone'))} | enabled={s.get('enabled', True)}"
        )

    console.print(Panel(table, title="MailGen_hostupdated config (v2)", border_style="cyan"))

def cmd_set_phone(phone: str):
    cfg = load_config()
    # For simplicity in v2 we put it into the default session
    sessions = cfg.get("sessions", [])
    if not sessions:
        sessions = [{"name": DEFAULT_SESSION_NAME, "enabled": True}]
        cfg["sessions"] = sessions
    sessions[0]["phone"] = phone
    save_config(cfg)
    console.print("[bold green][✓] Phone saved to default session.[/bold green]")

def cmd_set_api(api_id: str, api_hash: str):
    cfg = load_config()
    try:
        api_id_int = int(api_id)
    except ValueError:
        console.print("[bold red][!] API ID must be a number.[/bold red]")
        return
    sessions = cfg.get("sessions", [])
    if not sessions:
        sessions = [{"name": DEFAULT_SESSION_NAME, "enabled": True}]
        cfg["sessions"] = sessions
    sessions[0]["api_id"] = api_id_int
    sessions[0]["api_hash"] = api_hash
    save_config(cfg)
    console.print("[bold green][✓] API credentials saved to default session.[/bold green]")

def cmd_set_proxy(host: str, port: str, user: str, password: str):
    cfg = load_config()
    try:
        port_int = int(port)
    except ValueError:
        console.print("[bold red][!] Proxy port must be a number.[/bold red]")
        return
    cfg["proxy"] = {"host": host, "port": port_int, "user": user, "pass": password}
    save_config(cfg)
    console.print("[bold green][✓] Proxy saved.[/bold green]")

# ---------------------------------------------------------------------------
# Shared mail parsing helpers (identical to original)
# ---------------------------------------------------------------------------
def is_mail_header(text: str) -> bool:
    return bool(text) and text.strip().startswith(SEP_RUN)

def group_into_mails(messages: List) -> List[str]:
    mails = []
    current = []
    for msg in messages:
        text = msg.message if hasattr(msg, "message") else str(msg)
        if text is None:
            continue
        if text.startswith("/id"):
            continue
        if LIST_HEADER_HINT in text.lower():
            continue
        if NEW_MAIL_HINT in text.lower():
            continue
        if is_mail_header(text):
            if current:
                mails.append("\n".join(current))
            current = [text]
        elif current:
            current.append(text)
    if current:
        mails.append("\n".join(current))
    return mails

def _extract_to_address(mail_text: str) -> Optional[str]:
    match = re.search(r"To:\s*<([^>]+)>", mail_text, re.IGNORECASE)
    return match.group(1).lower() if match else None

def _save_mail(mail_text: str) -> Path:
    ensure_dirs()
    ts = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    subject_match = re.search(r"Subject:\s*(.+)", mail_text)
    subject = subject_match.group(1)[:40] if subject_match else "mail"
    subject = re.sub(r"[^a-zA-Z0-9_-]+", "_", subject).strip("_") or "mail"
    path = MAILS_DIR / f"{ts}_{subject}.txt"
    path.write_text(mail_text, encoding="utf-8")
    return path

# ---------------------------------------------------------------------------
# OTP extraction helpers (from original host.py)
# ---------------------------------------------------------------------------
@tenacity.retry(
    stop=tenacity.stop_after_attempt(4),
    wait=tenacity.wait_exponential(multiplier=1, min=2, max=10),
    retry=tenacity.retry_if_exception_type((requests.exceptions.RequestException,)),
    reraise=True,
)
def extract_html_from_checker(url: str) -> str:
    r = requests.get(url, timeout=20)
    r.raise_for_status()
    page = r.text
    m = re.search(r"String\.raw`(.*?)`", page, re.DOTALL)
    if not m:
        raise ValueError("Couldn't locate String.raw block")
    html = m.group(1).replace(r"\`", "`").replace(r"\\", "\\").replace(r"\/", "/")
    return html

def extract_otp_from_html(html: str) -> Optional[str]:
    soup = BeautifulSoup(html, "html.parser")
    text = soup.get_text("\n")
    m = re.search(r"please enter.*?(\d{4,8}).*?valid", text, re.I | re.S)
    if m:
        return m.group(1)
    m = re.search(r"\b(\d{4,8})\b", text)
    if m:
        return m.group(1)
    print("=" * 80)
    print(text)
    print("=" * 80)
    return None

async def _try_otp_html(client: TelegramClient, address: str, sender: str):
    async for msg in client.iter_messages(BOT_USERNAME, limit=500):
        text = msg.message or ""
        if address not in text.lower() or sender not in text.lower():
            continue
        if not msg.buttons:
            continue
        url = msg.buttons[0][0].url
        cached = OTP_CACHE.get(url)
        if cached:
            return {"found": True, "otp": cached}
        try:
            html = extract_html_from_checker(url)
            otp = extract_otp_from_html(html)
            if otp:
                OTP_CACHE.set(url, otp)
                return {"found": True, "otp": otp}
        except Exception:
            log.exception("HTML OTP extraction failed")
    return {"found": False}

async def _try_otp_text(client: TelegramClient, address: str, sender: str):
    async for msg in client.iter_messages(BOT_USERNAME, limit=500):
        text = (msg.message or "").lower()
        if address not in text or sender not in text:
            continue
        m = re.search(r"\b(\d{4,8})\b", msg.message or "")
        if m:
            return {"found": True, "otp": m.group(1)}
    return {"found": False}

async def _try_otp_full(client: TelegramClient, address: str, sender: str):
    return await _try_otp_text(client, address, sender)

# ---------------------------------------------------------------------------
# Core Models: TelegramJob, SessionState, WorkerMetrics
# ---------------------------------------------------------------------------
class TelegramJob:
    __slots__ = ("id", "kind", "payload", "future", "submitted_at")

    def __init__(self, kind: str, payload: dict):
        self.id = secrets.token_hex(6)
        self.kind = kind
        self.payload = payload
        self.future: Future = Future()
        self.submitted_at = time.monotonic()

class SessionState(Enum):
    STARTING      = "starting"
    READY         = "ready"
    BUSY          = "busy"
    RECONNECTING  = "reconnecting"
    FLOOD_WAIT    = "flood_wait"
    DISCONNECTED  = "disconnected"
    ERROR         = "error"
    STOPPED       = "stopped"

class WorkerMetrics:
    """Granular metrics per SessionWorker for better observability."""

    def __init__(self):
        self.jobs_processed = 0
        self.jobs_success = 0
        self.jobs_failed = 0

        # Classified failure reasons
        self.telegram_floodwaits = 0
        self.bot_rate_limits = 0
        self.queue_rejections = 0
        self.timeouts = 0
        self.other_errors = 0
        self.max_queue_depth = 0

        self.last_job_at: Optional[float] = None
        self.reconnects = 0
        self.last_error: Optional[str] = None

        # Reconnect metrics
        self.reconnect_attempts = 0
        self.successful_reconnects = 0
        self.failed_reconnects = 0
        self.last_reconnect_duration: Optional[float] = None

    def to_dict(self) -> dict:
        return {
            "jobs_processed": self.jobs_processed,
            "jobs_success": self.jobs_success,
            "jobs_failed": self.jobs_failed,
            "telegram_floodwaits": self.telegram_floodwaits,
            "bot_rate_limits": self.bot_rate_limits,
            "queue_rejections": self.queue_rejections,
            "timeouts": self.timeouts,
            "other_errors": self.other_errors,
            "max_queue_depth": self.max_queue_depth,
            "last_job_at": self.last_job_at,
            "reconnects": self.reconnects,
            "reconnect_attempts": self.reconnect_attempts,
            "successful_reconnects": self.successful_reconnects,
            "failed_reconnects": self.failed_reconnects,
            "last_reconnect_duration": self.last_reconnect_duration,
            "last_error": self.last_error,
        }

# ---------------------------------------------------------------------------
# SessionWorker — owns everything for ONE Telegram account
# ---------------------------------------------------------------------------
class SessionWorker:
    def __init__(self, session_config: dict, proxy: Optional[tuple], queue_maxsize: int = QUEUE_MAXSIZE):
        self.config = session_config
        self.name = session_config.get("name", "unnamed")
        self.phone = session_config.get("phone")
        self.api_id = session_config.get("api_id")
        self.api_hash = session_config.get("api_hash")
        self.proxy = proxy
        self.queue_maxsize = queue_maxsize

        # Initial state (direct assignment is fine here)
        self.state = SessionState.DISCONNECTED
        self.state_changed_at = time.monotonic()
        self.metrics = WorkerMetrics()
        self.client: Optional[TelegramClient] = None
        self.loop: Optional[asyncio.AbstractEventLoop] = None
        self.thread: Optional[threading.Thread] = None
        self.queue: Optional[asyncio.Queue] = None
        self.worker_task: Optional[asyncio.Task] = None
        self.current_job: Optional[str] = None
        self.current_job_started_at: Optional[float] = None
        self._stop_event = asyncio.Event()
        self._reconnect_lock = asyncio.Lock()

        self.session_file = str(SESSION_DIR / f"{self.name}.session")

        # Connection tracking
        self.last_disconnect_reason: Optional[str] = None
        self.flood_until: Optional[float] = None

    @property
    def connected(self) -> bool:
        """True if the underlying TelegramClient has an active connection."""
        return bool(self.client and self.client.is_connected())

    def transition(self, new_state: SessionState, reason: Optional[str] = None):
        """Centralized state transition with logging. All state changes should go through this."""
        if self.state == new_state:
            return

        old_state = self.state
        self.state = new_state
        self.state_changed_at = time.monotonic()

        if reason:
            log.info(f"[{self.name}] {old_state.value} → {new_state.value} | {reason}")
        else:
            log.info(f"[{self.name}] {old_state.value} → {new_state.value}")

        # Future hook point for metrics / callbacks
        if new_state == SessionState.RECONNECTING:
            self.metrics.reconnects += 1

    # ---------- Lifecycle ----------
    async def _connect(self):
        if self.client and self.client.is_connected():
            return
        self.transition(SessionState.STARTING, reason="connecting to Telegram")
        self.client = TelegramClient(
            self.session_file,
            self.api_id,
            self.api_hash,
            proxy=self.proxy,
        )
        try:
            await self.client.connect()
            self.transition(SessionState.STARTING, reason="connected to Telegram")
            log.info(f"[{self.name}] Connected to Telegram")
        except Exception as e:
            self.transition(SessionState.ERROR, reason=str(e))
            self.metrics.last_error = str(e)
            log.exception(f"[{self.name}] Connection failed")
            raise

    async def login(self):
        await self._connect()
        if await self.client.is_user_authorized():
            self.transition(SessionState.READY, reason="existing session valid")
            console.print(f"[green][✓][/green] [{self.name}] Existing session valid")
            return True

        console.print(f"[yellow][·][/yellow] [{self.name}] Logging in fresh...")
        self.transition(SessionState.STARTING, reason="logging in fresh")
        try:
            sent = await self.client.send_code_request(self.phone)
            code = input(f"Enter OTP for {self.phone} (session {self.name}): ").strip()
            await self.client.sign_in(phone=self.phone, code=code, phone_code_hash=sent.phone_code_hash)
        except SessionPasswordNeededError:
            pw = getpass.getpass(f"2FA password for {self.name}: ")
            await self.client.sign_in(password=pw)
        except (PhoneCodeInvalidError, PhoneCodeExpiredError) as e:
            self.transition(SessionState.ERROR, reason=str(e))
            raise
        self.transition(SessionState.READY, reason="login successful")
        console.print(f"[bold green][✓][/bold green] [{self.name}] Login successful")
        return True

    async def ensure_connected(self):
        """Thin gateway. Every important Telegram operation should call this first."""
        if self.connected:
            return
        await self.reconnect()

    async def reconnect(self):
        """
        Main reconnect entry point.
        Uses a lock to prevent concurrent reconnect attempts.
        """
        if self.connected:
            return True

        async with self._reconnect_lock:
            if self.connected:
                return True

            self.transition(SessionState.RECONNECTING, reason="connection lost")

            start_time = time.monotonic()
            self.metrics.reconnect_attempts += 1

            success = await self._attempt_reconnect()

            duration = time.monotonic() - start_time
            self.metrics.last_reconnect_duration = round(duration, 2)

            if success:
                self.metrics.successful_reconnects += 1
                self.transition(SessionState.READY, reason=f"reconnected in {duration:.2f}s")
                self.last_disconnect_reason = None
                log.info(f"[{self.name}] Reconnected in {duration:.2f} s")
            else:
                self.metrics.failed_reconnects += 1
                self.transition(SessionState.ERROR, reason="reconnect failed")
                log.warning(f"[{self.name}] Reconnect failed after {duration:.2f} s")

            return success

    async def _attempt_reconnect(self) -> bool:
        """Single reconnect attempt. Returns True on success."""
        try:
            if self.client:
                try:
                    await self.client.disconnect()
                except Exception:
                    pass
                self.client = None

            await self._connect()

            if await self.client.is_user_authorized():
                return True

            return False
        except Exception as e:
            self.last_disconnect_reason = str(e)
            log.warning(f"[{self.name}] Reconnect attempt failed: {e}")
            return False

    async def handle_floodwait(self, seconds: int):
        """Centralized FloodWait handling."""
        self.transition(SessionState.FLOOD_WAIT, reason=f"FloodWait {seconds}s")
        self.flood_until = time.monotonic() + seconds

        try:
            await asyncio.sleep(seconds)
        finally:
            self.flood_until = None
            self.transition(SessionState.READY, reason="FloodWait recovered")

    def start(self):
        """Synchronous start: spawns the worker's dedicated event loop thread."""
        if self.thread and self.thread.is_alive():
            return
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(
            target=self._run_loop, daemon=True, name=f"worker-{self.name}"
        )
        self.thread.start()
        # Small grace period for the loop thread to initialize
        time.sleep(0.15)
        # Create queue and start the worker coroutine on THIS worker's loop
        self.queue = asyncio.Queue(maxsize=self.queue_maxsize)
        self.worker_task = asyncio.run_coroutine_threadsafe(
            self._worker_loop(), self.loop
        )
        # Attach live monitor (schedule the coroutine on the worker's loop)
        asyncio.run_coroutine_threadsafe(self._attach_live_monitor(), self.loop)
        log.info(f"[{self.name}] SessionWorker started")

    def _run_loop(self):
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()

    async def stop(self):
        self._stop_event.set()
        if self.worker_task:
            self.worker_task.cancel()
        if self.client:
            try:
                await self.client.disconnect()
            except Exception:
                pass
        if self.loop:
            self.loop.call_soon_threadsafe(self.loop.stop)
        if self.thread:
            self.thread.join(timeout=5)
        self.transition(SessionState.STOPPED, reason="worker stopped")
        log.info(f"[{self.name}] SessionWorker stopped")

    # ---------- Job handling ----------
    async def _worker_loop(self):
        log.info(f"[{self.name}] Worker loop started")
        while not self._stop_event.is_set():
            try:
                job: TelegramJob = await asyncio.wait_for(self.queue.get(), timeout=1.0)
            except asyncio.TimeoutError:
                continue
            self.current_job = job.kind
            self.current_job_started_at = time.monotonic()
            self.transition(SessionState.BUSY)
            try:
                result = await self._dispatch_job(job)
                if not job.future.done():
                    job.future.set_result(result)
                self.metrics.jobs_processed += 1
            except FloodWaitError as e:
                self.metrics.telegram_floodwaits += 1
                self.metrics.jobs_failed += 1
                self.metrics.last_error = f"FloodWait: {e.seconds}s"
                if not job.future.done():
                    job.future.set_exception(e)
                log.warning(f"[{self.name}] FloodWaitError on job {job.id} ({e.seconds}s)")
                # Handle FloodWait (this will pause the worker)
                await self.handle_floodwait(e.seconds)
            except Exception as e:
                if not job.future.done():
                    job.future.set_exception(e)
                self.metrics.jobs_failed += 1
                self.metrics.other_errors += 1
                self.metrics.last_error = str(e)
                log.exception(f"[{self.name}] Job {job.id} ({job.kind}) failed")
            finally:
                self.current_job = None
                self.current_job_started_at = None
                # Only go back to READY if we're not in a paused/recovering state
                if self.state not in (SessionState.FLOOD_WAIT, SessionState.RECONNECTING):
                    self.transition(SessionState.READY)
                self.queue.task_done()
                self.metrics.last_job_at = time.monotonic()

    async def _dispatch_job(self, job: TelegramJob) -> Any:
        if job.kind == "generate":
            self._current_job_payload = job.payload

        if job.kind == "generate":
            return await self.generate_email(
                username=job.payload.get("username", ""),
                domain_choice=job.payload.get("domain", "1"),
                on_taken=job.payload.get("on_taken", "retry"),
                max_retry=int(job.payload.get("max_retry", DEFAULT_MAX_RETRY)),
                format_gmail_if_taken=bool(job.payload.get("format_gmail_if_taken", False)),  # ← NEW
            )
        if job.kind == "otp":
            return await self.get_otp(
                job.payload["address"],
                job.payload["sender"],
                job.payload.get("method", 1),
                job.payload.get("on_failure", "next"),
            )
        if job.kind == "mailboxes":
            return await self.list_mailboxes()
        if job.kind == "inbox":
            return await self.inbox(days=job.payload.get("days", 7))
        if job.kind == "mailbox":
            return await self.inbox(
                days=job.payload.get("days", 30),
                address=job.payload.get("address"),
            )
        raise ValueError(f"Unknown job kind: {job.kind}")

    def submit(self, kind: str, payload: dict, timeout: float = 30) -> Tuple[Any, int]:
        if self.queue is None:
            raise RuntimeError(f"[{self.name}] Worker not started")
        job = TelegramJob(kind, payload)
        queued_ahead = self.queue.qsize()

        def _enqueue():
            try:
                self.queue.put_nowait(job)
                # Track peak queue usage
                if self.queue.qsize() > self.metrics.max_queue_depth:
                    self.metrics.max_queue_depth = self.queue.qsize()
            except asyncio.QueueFull:
                self.metrics.queue_rejections += 1
                if not job.future.done():
                    job.future.set_exception(
                        QueueFullError(f"[{self.name}] queue full ({self.queue_maxsize})")
                    )

        self.loop.call_soon_threadsafe(_enqueue)
        try:
            result = job.future.result(timeout=timeout)
            return result, queued_ahead
        except FutureTimeoutError:
            raise TimeoutError(f"[{self.name}] {kind} timed out after {timeout}s")

    async def health(self) -> dict:
        return {
            "name": self.name,
            "state": self.state.value if isinstance(self.state, SessionState) else str(self.state),
            "connected": self.connected,
            "ready": self.state == SessionState.READY,
            "phone": _mask_phone(self.phone),
            "metrics": self.metrics.to_dict(),
            "queue_size": self.queue.qsize() if self.queue else 0,
            "current_job": self.current_job,
            "last_disconnect_reason": self.last_disconnect_reason,
            "flood_until": self.flood_until,
        }

    def available(self) -> bool:
        """True if the worker is currently idle (no active job). Used for dashboards/health."""
        return (
            self.state == SessionState.READY
            and self.current_job is None
            and self.client is not None
            and self.client.is_connected()
        )

    def accepting_jobs(self) -> bool:
        """
        True if this worker can accept new jobs into its queue.
        Skip workers that are in FLOOD_WAIT or still within their flood window.
        """
        if self.state in (SessionState.DISCONNECTED, SessionState.ERROR, SessionState.STOPPED, SessionState.RECONNECTING):
            return False

        # Skip if currently in FLOOD_WAIT state or still within flood window
        if self.state == SessionState.FLOOD_WAIT:
            return False
        if self.flood_until and time.monotonic() < self.flood_until:
            return False

        if self.queue is None:
            return False
        try:
            current = self.queue.qsize()
            if current > self.metrics.max_queue_depth:
                self.metrics.max_queue_depth = current
            return current < self.queue.maxsize
        except Exception:
            return False

    # ---------- Telegram Operations (per-worker) ----------
    # async def generate_email(
    #     self, username: str, domain_choice: str, on_taken: str = "retry", max_retry: int = DEFAULT_MAX_RETRY
    # ):
    #     domain = DOMAIN_MAP.get(str(domain_choice))
    #     if not domain:
    #         raise ValueError("Invalid domain choice")
    #     if not username or not re.fullmatch(r"[a-zA-Z0-9._-]+", username):
    #         raise ValueError("Invalid username format")

    #     original_username = username
    #     attempt = 0
    #     while attempt <= max_retry:
    #         attempt += 1
    #         email = f"{username}{domain}"
    #         log.info(f"[{self.name}] Generate attempt {attempt}: {email}")

    #         await self.ensure_connected()

    #         try:
    #             await self.client.send_message(BOT_USERNAME, email)
    #             response = await self._safe_wait_for_bot_reply()
    #         except (ConnectionError, OSError, asyncio.TimeoutError) as e:
    #             self.last_disconnect_reason = str(e)
    #             # Reconnect before continuing
    #             await self.reconnect()
    #             raise TimeoutError(f"Connection lost during generate: {e}") from e

    #         if response is None:
    #             self.metrics.timeouts += 1
    #             raise TimeoutError("No reply from @fakemailbot")

    #         reply_text = (response.text or "").lower()

    #         if "too many attempts" in reply_text:
    #             self.metrics.bot_rate_limits += 1
    #             return {"success": False, "error": "RATE_LIMIT", "message": "too many attempts", "attempt": attempt}

    #         if any(x in reply_text for x in ("already taken", "already registered", "email address already taken")):
    #             if on_taken == "error":
    #                 return {"success": False, "error": "EMAIL_TAKEN", "message": "email already taken", "attempt": attempt}
    #             if on_taken == "random":
    #                 username = secrets.token_hex(5)
    #                 continue

    #             if attempt > max_retry:
    #                 break

    #             suffix = secrets.token_hex(3) if attempt >= 3 else str(secrets.randbelow(9999))

    #             # Use clean format (no underscore) if requested
    #             use_clean_format = bool(self._current_job_payload.get("format_gmail_if_taken", False)) if hasattr(self, '_current_job_payload') else False

    #             if use_clean_format:
    #                 username = f"{original_username}{suffix}"
    #             else:
    #                 username = f"{original_username}_{suffix}"

    #             continue

    #         if "your new fake mail id is" in reply_text:
    #             self.metrics.jobs_success += 1
    #             return {"success": True, "email": email, "attempt": attempt, "bot_reply": response.text}

    #         return {"success": False, "error": "EMAIL_GENERATION_FAILED", "message": response.text, "attempt": attempt}

    #     return {"success": False, "error": "EMAIL_GENERATION_FAILED", "message": f"Failed after {max_retry} attempts"}
    async def generate_email(
        self,
        username: str,
        domain_choice: str,
        on_taken: str = "retry",
        max_retry: int = DEFAULT_MAX_RETRY,
        format_gmail_if_taken: bool = False,   # ← NEW PARAMETER
    ):
        domain = DOMAIN_MAP.get(str(domain_choice))
        if not domain:
            raise ValueError("Invalid domain choice")

        if not username or not re.fullmatch(r"[a-zA-Z0-9._-]+", username):
            raise ValueError("Invalid username format")

        original_username = username
        attempt = 0

        while attempt <= max_retry:
            attempt += 1
            email = f"{username}{domain}"
            log.info(f"[{self.name}] Generate attempt {attempt}: {email}")

            await self.ensure_connected()

            try:
                await self.client.send_message(BOT_USERNAME, email)
                response = await self._safe_wait_for_bot_reply()
            except (ConnectionError, OSError, asyncio.TimeoutError) as e:
                self.last_disconnect_reason = str(e)
                await self.reconnect()
                raise TimeoutError(f"Connection lost during generate: {e}") from e

            if response is None:
                self.metrics.timeouts += 1
                raise TimeoutError("No reply from @fakemailbot")

            reply_text = (response.text or "").lower()

            if "too many attempts" in reply_text:
                self.metrics.bot_rate_limits += 1
                return {
                    "success": False,
                    "error": "RATE_LIMIT",
                    "message": "too many attempts",
                    "attempt": attempt
                }

            if any(x in reply_text for x in ("already taken", "already registered", "email address already taken")):
                if on_taken == "error":
                    return {
                        "success": False,
                        "error": "EMAIL_TAKEN",
                        "message": "email already taken",
                        "attempt": attempt
                    }

                if on_taken == "random":
                    username = secrets.token_hex(5)
                    continue

                if attempt > max_retry:
                    break

                suffix = secrets.token_hex(3) if attempt >= 3 else str(secrets.randbelow(9999))

                # === NEW: Clean format without underscore ===
                if format_gmail_if_taken:
                    username = f"{original_username}{suffix}"        # Clean: john4321
                else:
                    username = f"{original_username}_{suffix}"       # Old behavior

                continue

            if "your new fake mail id is" in reply_text:
                self.metrics.jobs_success += 1
                return {
                    "success": True,
                    "email": email,
                    "attempt": attempt,
                    "bot_reply": response.text
                }

            return {
                "success": False,
                "error": "EMAIL_GENERATION_FAILED",
                "message": response.text,
                "attempt": attempt
            }

        return {
            "success": False,
            "error": "EMAIL_GENERATION_FAILED",
            "message": f"Failed after {max_retry} attempts"
        }
    async def get_otp(self, address: str, sender: str, method: int = 1, on_failure: str = "next"):
        await self.ensure_connected()

        address = address.lower()
        sender = sender.lower()
        tried = []
        current = method
        while True:
            tried.append(current)
            if current == 1:
                res = await _try_otp_html(self.client, address, sender)
            elif current == 2:
                res = await _try_otp_text(self.client, address, sender)
            else:
                res = await _try_otp_full(self.client, address, sender)

            if res.get("found"):
                return {"success": True, "otp": res["otp"], "method": current}
            if on_failure != "next":
                break
            if current == 1:
                current = 2
            elif current == 2:
                current = 3
            else:
                break
        return {"success": False, "error": "OTP_NOT_FOUND", "tried_methods": tried}

    async def list_mailboxes(self):
        await self.ensure_connected()
        await self.client.send_message(BOT_USERNAME, "/id")
        response = await self._safe_wait_for_bot_reply()
        if response is None:
            raise TimeoutError("No reply from @fakemailbot")
        text = response.text or ""
        emails = re.findall(r"([a-zA-Z0-9._%+-]+@(?:hi2\.in|telegmail\.com))", text)
        return emails or []

    async def inbox(self, days: int = 7, address: Optional[str] = None):
        await self.ensure_connected()
        cutoff = datetime.now(timezone.utc) - timedelta(days=days)
        raw = []
        async for msg in self.client.iter_messages(BOT_USERNAME, limit=5000):
            if msg.date < cutoff:
                break
            raw.append(msg)
        raw.reverse()
        mails = group_into_mails(raw)
        results = [{"to": _extract_to_address(m), "text": m} for m in mails]
        if address:
            results = [m for m in results if m["to"] == address.lower()]
        return results

    async def _safe_wait_for_bot_reply(self, timeout: float = 25):
        try:
            return await self._wait_for_bot_reply(timeout)
        except asyncio.TimeoutError:
            return None

    async def _wait_for_bot_reply(self, timeout: float = 25):
        await self.ensure_connected()
        future = self.loop.create_future()

        async def handler(event):
            if not future.done():
                future.set_result(event.message)

        self.client.add_event_handler(handler, events.NewMessage(from_users=BOT_USERNAME))
        try:
            return await asyncio.wait_for(future, timeout=timeout)
        finally:
            self.client.remove_event_handler(handler, events.NewMessage(from_users=BOT_USERNAME))

    async def _attach_live_monitor(self, flush_delay: float = 3.0):
        flush_task_holder = {"task": None}
        global _live_buffer
        _live_buffer = []

        async def _flush():
            global _live_buffer
            with _buffer_lock:
                if not _live_buffer:
                    return
                mail_text = "\n".join(_live_buffer)
                _live_buffer = []
            to_addr = _extract_to_address(mail_text)
            entry = {
                "received_at": datetime.now(timezone.utc).isoformat(),
                "to": to_addr,
                "text": mail_text,
                "session": self.name,
            }
            with _buffer_lock:
                RECENT_MAILS.append(entry)
            try:
                _save_mail(mail_text)
            except Exception:
                log.exception(f"[{self.name}] Failed to save mail")
            log.info(f"[{self.name}] Captured live mail for {to_addr or 'unknown'}")

        async def _schedule_flush():
            if flush_task_holder["task"] and not flush_task_holder["task"].done():
                flush_task_holder["task"].cancel()

            async def _delayed():
                await asyncio.sleep(flush_delay)
                await _flush()
            flush_task_holder["task"] = asyncio.create_task(_delayed())

        async def handler(event):
            global _live_buffer
            text = event.message.message
            if text is None:
                return
            if is_mail_header(text):
                await _flush()
                with _buffer_lock:
                    _live_buffer = [text]
            else:
                with _buffer_lock:
                    if _live_buffer:
                        _live_buffer.append(text)
            await _schedule_flush()

        self.client.add_event_handler(handler, events.NewMessage(from_users=BOT_USERNAME))

# ---------------------------------------------------------------------------
# SessionPool — manages multiple SessionWorkers
# ---------------------------------------------------------------------------
class QueueFullError(Exception):
    pass

class SessionPool:
    def __init__(self, queue_maxsize: int = QUEUE_MAXSIZE):
        self.workers: Dict[str, SessionWorker] = {}
        self.proxy = None
        self.queue_maxsize = queue_maxsize
        self._rr_index = 0
        self._lock = threading.Lock()

    def load_from_config(self, cfg: dict):
        sessions = get_sessions(cfg)
        self.proxy = _build_proxy(cfg)
        for s in sessions:
            name = s.get("name", f"session_{len(self.workers)}")
            if name in self.workers:
                continue
            worker = SessionWorker(s, self.proxy, self.queue_maxsize)
            self.workers[name] = worker
            log.info(f"SessionPool registered worker: {name}")

    async def start_all(self):
        for name, w in self.workers.items():
            try:
                w.start()           # start() is synchronous
                await w.login()
            except Exception as e:
                log.exception(f"Failed to start/login worker {name}: {e}")
                w.state = SessionState.ERROR

    async def stop_all(self):
        for w in self.workers.values():
            await w.stop()

    def stop_all_sync(self):
        """Synchronous shutdown for atexit / main thread.
        Tries to drain queues briefly then stops workers cleanly.
        """
        for w in list(self.workers.values()):
            try:
                # Best effort: give current job a moment to finish
                if w.current_job and w.current_job_started_at:
                    time.sleep(2)
                # Stop the worker (this stops its loop and joins thread)
                if w.loop and w.thread:
                    # Schedule stop on its loop
                    w.loop.call_soon_threadsafe(lambda ww=w: asyncio.create_task(ww.stop()))
                    w.thread.join(timeout=8)
            except Exception:
                pass
        log.info("All workers stopped (sync shutdown)")

    def get_healthy_worker(self, preferred: Optional[str] = None) -> Optional[SessionWorker]:
        """
        Scheduler: returns a worker that can accept new jobs (queue not full).
        A worker being BUSY (currently processing) is perfectly fine —
        new jobs will be queued. Only skips workers that are genuinely unavailable
        (DISCONNECTED, ERROR, FLOOD_WAIT, STOPPED, or queue full).
        """
        with self._lock:
            candidates = [w for w in self.workers.values() if w.accepting_jobs()]
            if not candidates:
                return None
            if preferred and preferred in self.workers and self.workers[preferred].accepting_jobs():
                return self.workers[preferred]
            # Round-robin
            self._rr_index = (self._rr_index + 1) % len(candidates)
            return candidates[self._rr_index]

    def submit(self, kind: str, payload: dict, timeout: float = 30, preferred_session: Optional[str] = None) -> Tuple[Any, int]:
        worker = self.get_healthy_worker(preferred_session)
        if worker is None:
            raise RuntimeError("No worker available (all queues full or sessions unhealthy)")
        return worker.submit(kind, payload, timeout=timeout)

    def health(self) -> dict:
        result = {}
        for name, w in self.workers.items():
            try:
                fut = asyncio.run_coroutine_threadsafe(w.health(), w.loop)
                worker_health = fut.result(timeout=5)

                # Ensure state is always serializable
                if isinstance(worker_health.get("state"), SessionState):
                    worker_health["state"] = worker_health["state"].value

                result[name] = worker_health
            except Exception as e:
                result[name] = {"error": str(e)}
        return result

    def metrics(self) -> dict:
        return {name: w.metrics.to_dict() for name, w in self.workers.items()}

# Global pool instance
pool = SessionPool()

# ---------------------------------------------------------------------------
# Flask App (routes almost identical to original, now using pool)
# ---------------------------------------------------------------------------
app = Flask(__name__)

def require_api_key(fn):
    @wraps(fn)
    def wrapper(*a, **kw):
        cfg = load_config()
        key = cfg.get("api_key")
        if not key:
            return jsonify({"error": "server has no api_key — restart serve to generate"}), 500
        supplied = request.headers.get("X-API-Key")
        if not supplied or supplied != key:
            return jsonify({"error": "unauthorized — missing or invalid X-API-Key"}), 401
        return fn(*a, **kw)
    return wrapper

@app.errorhandler(Exception)
def _handle_any_error(e):
    if isinstance(e, QueueFullError):
        return jsonify({"success": False, "error": "QUEUE_FULL", "message": str(e)}), 503
    if isinstance(e, TimeoutError):
        return jsonify({"success": False, "error": "TIMEOUT", "message": str(e)}), 504
    if isinstance(e, ValueError):
        return jsonify({"success": False, "error": "BAD_REQUEST", "message": str(e)}), 400
    log.exception("Unhandled API error")
    return jsonify({"success": False, "error": "INTERNAL_SERVER_ERROR", "message": "Unexpected error"}), 500

@app.get("/health")
def health():
    connected = any(w.client and w.client.is_connected() for w in pool.workers.values())
    status = "ok" if connected else "degraded"
    return jsonify({
        "success": True,
        "status": status,
        "telegram_connected": connected,
        "sessions": len(pool.workers),
        "healthy_sessions": sum(1 for w in pool.workers.values() if w.available()),
    })

@app.get("/queue")
@require_api_key
def route_queue():
    try:
        total_pending = 0
        sessions_data = {}

        for name, w in pool.workers.items():
            qsize = w.queue.qsize() if w.queue else 0
            total_pending += qsize

            # Safe state extraction (defensive against Enum serialization issues)
            state = getattr(w.state, "value", str(w.state))

            sessions_data[name] = {
                "pending": qsize,
                "processing": w.current_job,
                "state": state,
            }

        return jsonify({
            "success": True,
            "total_pending": total_pending,
            "sessions": sessions_data
        })

    except Exception:
        import traceback
        traceback.print_exc()
        return jsonify({
            "success": False,
            "error": "INTERNAL_ERROR",
            "message": "Failed to read queue status"
        }), 500

# @app.post("/generate")
# @require_api_key
# def route_generate():
#     body = request.get_json(silent=True) or {}
#     on_taken = body.get("on_taken", "retry")
#     if isinstance(on_taken, int):
#         on_taken = ON_TAKEN_OPTIONS.get(on_taken, "retry")
#     else:
#         on_taken = ON_TAKEN_OPTIONS.get(str(on_taken).lower(), "retry")

#     try:
#         result, queued = pool.submit(
#             "generate",
#             {
#                 "username": body.get("username", ""),
#                 "domain": body.get("domain", "1"),
#                 "on_taken": on_taken,
#                 "max_retry": int(body.get("max_retry", DEFAULT_MAX_RETRY)),
#             },
#             timeout=60,
#         )
#     except Exception as e:
#         return jsonify({"success": False, "error": str(e)}), 503

#     if not result.get("success"):
#         return jsonify(result), 400
#     result["queued_ahead"] = queued
#     return jsonify({"success": True, "data": result})
@app.post("/generate")
@require_api_key
def route_generate():
    body = request.get_json(silent=True) or {}
    on_taken = body.get("on_taken", "retry")
    if isinstance(on_taken, int):
        on_taken = ON_TAKEN_OPTIONS.get(on_taken, "retry")
    else:
        on_taken = ON_TAKEN_OPTIONS.get(str(on_taken).lower(), "retry")

    result, queued = pool.submit(
        "generate",
        {
            "username": body.get("username", ""),
            "domain": body.get("domain", "1"),
            "on_taken": on_taken,
            "max_retry": int(body.get("max_retry", DEFAULT_MAX_RETRY)),
            "format_gmail_if_taken": bool(body.get("format_gmail_if_taken", False)),
        },
        timeout=60,
    )

    if not isinstance(result, dict):
        return jsonify({"success": False, "error": "INVALID_WORKER_RESPONSE"}), 502

    if not result.get("success"):
        status = 429 if result.get("error") == "RATE_LIMIT" else 400
        return jsonify(result), status

    result["queued_ahead"] = queued
    return jsonify({"success": True, "data": result}), 200
@app.get("/otp")
@require_api_key
def route_otp():
    address = request.args.get("address")
    sender = request.args.get("sender")
    if not address or not sender:
        return jsonify({"success": False, "error": ERROR_MISSING_PARAMS}), 400
    method = int(request.args.get("method", 1))
    on_failure = request.args.get("on_failure", "next")

    try:
        result, queued = pool.submit(
            "otp",
            {"address": address, "sender": sender, "method": method, "on_failure": on_failure},
            timeout=90,
        )
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 503

    if not result.get("success"):
        return jsonify(result), 404
    result["queued_ahead"] = queued
    return jsonify({"success": True, "data": result})

@app.get("/mailboxes")
@require_api_key
def route_mailboxes():
    try:
        mailboxes, queued = pool.submit("mailboxes", {}, timeout=45)
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 503
    return jsonify({"success": True, "data": {"mailboxes": mailboxes, "queued_ahead": queued}})

@app.get("/inbox")
@require_api_key
def route_inbox():
    days = request.args.get("days", 7, type=int)
    try:
        mails, queued = pool.submit("inbox", {"days": days}, timeout=90)
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 503
    return jsonify({"success": True, "data": {"days": days, "count": len(mails), "mails": mails, "queued_ahead": queued}})

@app.get("/mailbox")
@require_api_key
def route_mailbox():
    address = request.args.get("address")
    if not address:
        return jsonify({"success": False, "error": ERROR_MISSING_PARAMS}), 400
    days = request.args.get("days", 30, type=int)
    try:
        mails, queued = pool.submit("mailbox", {"days": days, "address": address}, timeout=90)
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 503
    return jsonify({"success": True, "data": {"address": address, "days": days, "count": len(mails), "mails": mails, "queued_ahead": queued}})

@app.get("/poll")
@require_api_key
def route_poll():
    since_raw = request.args.get("since")
    address = request.args.get("address")
    since = None
    if since_raw:
        try:
            since = datetime.fromisoformat(since_raw.replace("Z", "+00:00"))
        except ValueError:
            return jsonify({"success": False, "error": "since must be ISO8601"}), 400

    snapshot = list(RECENT_MAILS)
    if since:
        snapshot = [m for m in snapshot if datetime.fromisoformat(m["received_at"]) > since]
    if address:
        snapshot = [m for m in snapshot if m.get("to") == address.lower()]
    return jsonify({
        "success": True,
        "data": {"count": len(snapshot), "mails": snapshot, "queued_ahead": 0}
    })

@app.get("/sessions")
@require_api_key
def route_sessions():
    return jsonify({"success": True, "data": pool.health()})

@app.get("/metrics")
@require_api_key
def route_metrics():
    return jsonify({"success": True, "data": pool.metrics()})

# ---------------------------------------------------------------------------
# Bootstrap & main()
# ---------------------------------------------------------------------------
def bootstrap(queue_maxsize: int = QUEUE_MAXSIZE):
    """Synchronous bootstrap — starts each worker's own event loop thread,
    then performs login using run_coroutine_threadsafe on that worker's loop.
    This avoids creating an extra event loop in the main thread.
    """
    ensure_dirs()
    cfg = load_config()
    cfg = migrate_legacy_config(cfg)
    if not _require_sessions(cfg):
        sys.exit(1)

    pool.load_from_config(cfg)

    # Start all workers (each creates its own loop + thread)
    for name, w in pool.workers.items():
        w.start()  # synchronous start (spawns thread + queue + worker_loop)

    # Now perform login on each worker's own loop (interactive OTP possible)
    for name, w in pool.workers.items():
        try:
            # run login coroutine on the worker's loop from main thread
            fut = asyncio.run_coroutine_threadsafe(w.login(), w.loop)
            fut.result(timeout=300)  # wait for login (OTP prompt happens inside)
        except Exception as e:
            log.exception(f"[{name}] Login failed during bootstrap: {e}")
            w.state = SessionState.ERROR

    # Generate API key on first run if missing
    if not cfg.get("api_key"):
        cfg["api_key"] = secrets.token_urlsafe(32)
        save_config(cfg)
        console.print(Panel.fit(
            f"Generated new API key (copy to your client):\n\n[bold]{cfg['api_key']}[/bold]",
            title="First-run API Key",
            border_style="yellow"
        ))
    else:
        console.print(f"[dim]Using existing API key ({cfg['api_key'][:6]}...)[/dim]")

    _print_banner()
    console.print(Panel.fit(
        f"MailGen_hostupdated v{__version__} ready\n"
        f"Sessions: {len(pool.workers)}\n"
        f"API key required on all routes except /health\n"
        f"Mail storage: {MAILS_DIR}",
        title="Running",
        border_style="cyan"
    ))

def build_parser():
    parser = argparse.ArgumentParser(prog="hostupdated.py", description="Multi-session MailGen host")
    parser.add_argument("--version", action="version", version=f"hostupdated {__version__}")
    parser.add_argument("-p", "--phone", help="Set phone for default session")
    parser.add_argument("-api", nargs=2, metavar=("API_ID", "API_HASH"), help="Set API credentials for default session")
    parser.add_argument("-proxy", nargs=4, metavar=("HOST", "PORT", "USER", "PASS"), help="Set SOCKS5 proxy")
    parser.add_argument("--show-config", action="store_true")
    parser.add_argument("--rotate-api-key", action="store_true")
    sub = parser.add_subparsers(dest="command")
    serve = sub.add_parser("serve")
    serve.add_argument("--host", default=os.getenv("HOST", "0.0.0.0"))
    serve.add_argument("--port", type=int, default=int(os.getenv("PORT", "8765")))
    serve.add_argument("--queue-maxsize", type=int, default=QUEUE_MAXSIZE)
    return parser

def main():
    setup_logging()
    parser = build_parser()
    args = parser.parse_args()

    if args.phone:
        cmd_set_phone(args.phone)
    if args.api:
        cmd_set_api(*args.api)
    if args.proxy:
        cmd_set_proxy(*args.proxy)
    if args.rotate_api_key:
        cfg = load_config()
        cfg["api_key"] = secrets.token_urlsafe(32)
        save_config(cfg)
        console.print(Panel.fit(f"New API key:\n[bold]{cfg['api_key']}[/bold]", border_style="yellow"))
        return
    if args.show_config:
        show_config()
        return

    if args.command is None:
        args = parser.parse_args(["serve"])

    cfg = load_config()
    if not _require_sessions(cfg):
        sys.exit(1)

    try:
        bootstrap(queue_maxsize=getattr(args, "queue_maxsize", QUEUE_MAXSIZE))
    except KeyboardInterrupt:
        console.print("[yellow]Interrupted during bootstrap[/yellow]")
        sys.exit(0)

    atexit.register(pool.stop_all_sync)

    host = getattr(args, "host", "0.0.0.0")
    port = getattr(args, "port", 8765)

    try:
        # Flask dev server with threaded=True is fine for development and personal use.
        # For production/long-running on Windows, consider:
        #   pip install waitress
        #   waitress-serve --listen=0.0.0.0:8765 hostupdated:app
        app.run(host=host, port=port, threaded=True)
    except KeyboardInterrupt:
        console.print("[yellow]Shutting down...[/yellow]")
    finally:
        pool.stop_all_sync()

if __name__ == "__main__":
    main()
