#!/usr/bin/env python3
import hashlib
import hmac
import html
import json
import os
import re
import secrets
import shutil
import subprocess
import time
from datetime import datetime
from http import cookies
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from urllib.parse import parse_qs, quote, urlparse

BASE_DIR = Path.home() / "ingest_vod"
BACKUP_DIR = BASE_DIR / "backups"
JOBS_FILE = BASE_DIR / "jobs.conf"
SETTINGS_FILE = BASE_DIR / "settings.conf"
PAUSES_FILE = BASE_DIR / "job_pauses.json"
PRESETS_FILE = BASE_DIR / "presets.json"
HISTORY_FILE = BASE_DIR / "history.log"
PROGRESS_LOG = BASE_DIR / "progress.log"
OUT_LOG = BASE_DIR / "ingest.log"
ERR_LOG = BASE_DIR / "ingest.err"
LAST_SCAN_FILE = BASE_DIR / "last_scan.ts"
SCAN_INTERVAL_SEC = 300
ERR_OFFSET_FILE = BASE_DIR / ".err_offset"
AUTH_FILE = BASE_DIR / ".panel_auth"
LOCK_DIR = Path("/tmp/ingest_vod.lock")
RCLONE_BIN = os.environ.get("RCLONE_BIN", "/usr/local/bin/rclone")

HOST = os.environ.get("INGEST_DASHBOARD_HOST", "0.0.0.0")
PORT = int(os.environ.get("INGEST_DASHBOARD_PORT", "8088"))

MAX_BODY_BYTES = 65536
SESSION_TTL_SEC = 8 * 3600
MAX_SESSIONS = 32
ALLOWED_MODES = ("flat", "recursive", "flatten")
ALLOWED_REMOTE_TYPES = ("ftp", "sftp", "smb")
REMOTE_NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
PORT_RE = re.compile(r"^[0-9]{1,5}$")
INT_RE = re.compile(r"^[0-9]{1,3}$")
DEFAULT_SETTINGS = {
    "MAX_PARALLEL_JOBS": "2",
    "LIMITER_ENABLED": "1",
    "TPSLIMIT": "1",
    "TPSLIMIT_BURST": "1",
    "TRANSFERS": "1",
    "CHECKERS": "1",
}
JOBS_HEADER = "# Format: zrodlo|dst_remote|katalog_temp|katalog_docelowy|maska|tryb(flat/recursive/flatten)|wyklucz|tytul"

# session_id -> {"csrf": str, "expires": float}
SESSIONS: Dict[str, Dict[str, object]] = {}
# ip -> list of failed login timestamps
LOGIN_FAILS: Dict[str, List[float]] = {}


def backup_file(path: Path) -> None:
    if not path.exists():
        return
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    os.chmod(BACKUP_DIR, 0o700)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    dst = BACKUP_DIR / f"{path.name}.{stamp}.bak"
    shutil.copy2(path, dst)
    os.chmod(dst, 0o600)


def verify_password(password: str) -> bool:
    if not AUTH_FILE.exists() or not password:
        return False
    try:
        raw = AUTH_FILE.read_text(encoding="utf-8").strip()
        algo, iter_s, salt_hex, expected_hex = raw.split(":")
        if algo != "pbkdf2_sha256":
            return False
        iterations = int(iter_s)
        if iterations < 100_000:
            return False
        derived = hashlib.pbkdf2_hmac(
            "sha256",
            password.encode("utf-8"),
            bytes.fromhex(salt_hex),
            iterations,
            dklen=len(bytes.fromhex(expected_hex)),
        )
        return hmac.compare_digest(derived.hex(), expected_hex)
    except Exception:
        return False


def cleanup_sessions() -> None:
    now = time.time()
    expired = [k for k, v in SESSIONS.items() if float(v["expires"]) < now]
    for k in expired:
        SESSIONS.pop(k, None)
    if len(SESSIONS) > MAX_SESSIONS:
        oldest = sorted(SESSIONS.items(), key=lambda kv: float(kv[1]["expires"]))
        for k, _ in oldest[: len(SESSIONS) - MAX_SESSIONS]:
            SESSIONS.pop(k, None)


def create_session() -> Tuple[str, str]:
    cleanup_sessions()
    sid = secrets.token_urlsafe(32)
    csrf = secrets.token_urlsafe(24)
    SESSIONS[sid] = {"csrf": csrf, "expires": time.time() + SESSION_TTL_SEC}
    return sid, csrf


def get_rclone_conf_path() -> Optional[Path]:
    try:
        res = subprocess.run(
            [RCLONE_BIN, "config", "file"],
            capture_output=True,
            text=True,
            timeout=5,
            shell=False,
            check=False,
        )
        lines = [l.strip() for l in res.stdout.splitlines() if l.strip()]
        if lines:
            return Path(lines[-1])
    except Exception:
        return None
    return None


def get_rclone_remotes() -> List[Dict[str, str]]:
    """Zwraca tylko bezpieczne metadane połączeń (bez haseł)."""
    try:
        res = subprocess.run(
            [RCLONE_BIN, "config", "dump"],
            capture_output=True,
            text=True,
            timeout=8,
            shell=False,
            check=False,
        )
        if res.returncode != 0:
            return []
        data = json.loads(res.stdout or "{}")
    except Exception:
        return []

    remotes: List[Dict[str, str]] = []
    for name, cfg in sorted(data.items()):
        if not isinstance(cfg, dict):
            continue
        remotes.append(
            {
                "name": str(name),
                "type": str(cfg.get("type", "")),
                "host": str(cfg.get("host", "")),
                "port": str(cfg.get("port", "")),
                "user": str(cfg.get("user", "")),
                "concurrency": str(cfg.get("concurrency", "")),
                "has_pass": "tak" if cfg.get("pass") else "nie",
            }
        )
    return remotes


def read_tail(path: Path, limit: int = 25) -> List[str]:
    if not path.exists():
        return []
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        return lines[-limit:]
    except Exception:
        return []


def read_new_errors(limit: int = 20) -> List[str]:
    if not ERR_LOG.exists():
        return []
    try:
        size = ERR_LOG.stat().st_size
        offset = 0
        if ERR_OFFSET_FILE.exists():
            try:
                offset = int(ERR_OFFSET_FILE.read_text(encoding="utf-8").strip() or "0")
            except ValueError:
                offset = 0
        if offset > size:
            offset = 0
        if offset == size:
            return []
        with ERR_LOG.open("rb") as f:
            f.seek(offset)
            data = f.read().decode("utf-8", errors="replace")
        lines = [l for l in data.splitlines() if l.strip()]
        return lines[-limit:]
    except Exception:
        return []


def count_lines(path: Path) -> int:
    if not path.exists():
        return 0
    try:
        with path.open("r", encoding="utf-8", errors="replace") as f:
            return sum(1 for l in f if l.strip())
    except Exception:
        return 0


def read_jobs() -> List[List[str]]:
    jobs: List[List[str]] = []
    if not JOBS_FILE.exists():
        return jobs
    for line in JOBS_FILE.read_text(encoding="utf-8", errors="replace").splitlines():
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        parts = s.split("|")
        while len(parts) < 8:
            parts.append("")
        if len(parts) < 9 or parts[8] not in ("0", "1"):
            parts = parts[:8] + ["1"]
        jobs.append(parts[:9])
    return jobs


def clean_field(val: str, max_len: int = 256) -> str:
    if any(ch in val for ch in ("|", "\r", "\n", "\x00")):
        raise ValueError("Pole zawiera niedozwolony znak (|, enter lub NULL).")
    val = val.strip()
    if len(val) > max_len:
        raise ValueError("Pole jest zbyt długie.")
    return val


def clean_title(val: str) -> str:
    cleaned = clean_field(val, 80)
    if "[" in cleaned or "]" in cleaned:
        raise ValueError("Nazwa zadania nie może zawierać znaków [ ani ].")
    return cleaned


def save_jobs(jobs: List[List[str]]) -> None:
    lines = [JOBS_HEADER]
    for j in jobs:
        row = list(j[:9])
        while len(row) < 8:
            row.append("")
        lines.append("|".join(row))
    backup_file(JOBS_FILE)
    tmp = JOBS_FILE.with_suffix(".conf.tmp")
    tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
    os.chmod(tmp, 0o600)
    os.replace(tmp, JOBS_FILE)


def read_settings() -> Dict[str, str]:
    cfg = dict(DEFAULT_SETTINGS)
    if not SETTINGS_FILE.exists():
        return cfg
    try:
        for line in SETTINGS_FILE.read_text(encoding="utf-8", errors="replace").splitlines():
            s = line.strip()
            if not s or s.startswith("#") or "=" not in s:
                continue
            k, v = s.split("=", 1)
            k, v = k.strip(), v.strip()
            if k in cfg and INT_RE.match(v):
                cfg[k] = v
    except Exception:
        pass
    return cfg


def save_settings(cfg: Dict[str, str]) -> None:
    lines = [f"{k}={cfg[k]}" for k in DEFAULT_SETTINGS]
    backup_file(SETTINGS_FILE)
    tmp = SETTINGS_FILE.with_suffix(".conf.tmp")
    tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
    os.chmod(tmp, 0o600)
    os.replace(tmp, SETTINGS_FILE)


def has_active_locks() -> bool:
    if LOCK_DIR.exists():
        return True
    tmp = Path("/tmp")
    return any(tmp.glob("ingest_vod_remote_*.lock")) or any(tmp.glob("ingest_vod_slot_*.lock")) or any(tmp.glob("ingest_vod_job_*.lock"))


def get_active_processes(pattern: str) -> List[str]:
    try:
        res = subprocess.run(
            ["pgrep", "-fl", pattern],
            capture_output=True, text=True, timeout=3, shell=False, check=False,
        )
        return [l for l in res.stdout.strip().splitlines() if l.strip()]
    except Exception:
        return []


def get_active_transfers() -> List[str]:
    try:
        res = subprocess.run(
            ["pgrep", "-fl", "rclone copyto"],
            capture_output=True,
            text=True,
            timeout=3,
            shell=False,
            check=False,
        )
        return [l for l in res.stdout.strip().splitlines() if l.strip()]
    except Exception:
        return []


def read_all_progress() -> List[Dict[str, object]]:
    results: List[Dict[str, object]] = []
    candidates = sorted(BASE_DIR.glob("progress_*.log"))
    if PROGRESS_LOG.exists():
        candidates.append(PROGRESS_LOG)
    for path in candidates:
        label = path.stem.replace("progress_", "", 1) if path != PROGRESS_LOG else "transfer"
        for line in reversed(read_tail(path, 30)):
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                continue
            stats = obj.get("stats") or {}
            transferring = stats.get("transferring") or []
            if transferring:
                t = transferring[0]
                size = int(t.get("size") or 0)
                done = int(t.get("bytes") or 0)
                pct = int((done / size) * 100) if size > 0 else 0
                results.append({
                    "remote": label,
                    "name": str(t.get("name", "")),
                    "pct": min(max(pct, 0), 100),
                    "done_gb": done / (1024 ** 3),
                    "size_gb": size / (1024 ** 3),
                    "speed_mbs": float(t.get("speed") or 0.0) / (1024 ** 2),
                    "eta": t.get("eta"),
                })
                break
    return results


def nav_html(active: str, logged_in: bool, csrf: str) -> str:
    tabs = [
        ("status", "/", "Status"),
        ("jobs", "/jobs", "Zadania (jobs.conf)"),
        ("settings", "/settings", "Limity"),
        ("remotes", "/remotes", "Połączenia (rclone)"),
    ]
    links = "".join(
        f'<a class="tab {"active" if key == active else ""}" href="{href}">{label}</a>'
        for key, href, label in tabs
    )
    if logged_in:
        auth_part = (
            f'<form method="post" action="/logout" style="display:inline;">'
            f'<input type="hidden" name="csrf" value="{html.escape(csrf)}">'
            f'<button class="btn-secondary" type="submit">Wyloguj</button></form>'
        )
    else:
        auth_part = '<a class="btn-secondary" href="/login">Zaloguj się</a>'
    return f'<div class="nav"><div class="tabs">{links}</div><div>{auth_part}</div></div>'


def wrap_page(
    title: str,
    body_html: str,
    active_tab: str,
    logged_in: bool,
    csrf: str,
    msg: str = "",
    err: str = "",
    auto_refresh: bool = False,
) -> bytes:
    refresh_meta = '<meta http-equiv="refresh" content="5">' if auto_refresh else ""
    flash = ""
    if msg:
        flash += f'<div class="flash ok-box">{html.escape(msg)}</div>'
    if err:
        flash += f'<div class="flash err-box">{html.escape(err)}</div>'
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    page = f"""<!DOCTYPE html>
<html lang="pl">
<head>
  <meta charset="utf-8">
  {refresh_meta}
  <title>{html.escape(title)} — Ingest VOD</title>
  <style>
    body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; background:#0f172a; color:#e5e7eb; margin:0; padding:24px; }}
    .wrap {{ width:min(96vw, 1520px); max-width:1520px; margin:0 auto; }}
    h1 {{ margin:0 0 4px 0; font-size:24px; }}
    .sub {{ color:#94a3b8; font-size:13px; margin-bottom:16px; }}
    .nav {{ display:flex; justify-content:space-between; align-items:center; gap:12px; margin-bottom:18px; border-bottom:1px solid #1e293b; padding-bottom:10px; }}
    .tabs {{ display:flex; gap:8px; flex-wrap:wrap; }}
    .tab {{ text-decoration:none; color:#cbd5e1; padding:7px 14px; border-radius:8px; font-size:13px; background:#1e293b; }}
    .tab.active {{ background:#2563eb; color:#fff; }}
    .grid {{ display:grid; grid-template-columns:repeat(3, 1fr); gap:14px; margin-bottom:14px; }}
    .card {{ background:#111827; border:1px solid #1f2937; border-radius:12px; padding:16px; margin-bottom:14px; }}
    .err-card {{ border-color:#ef4444; }}
    .label {{ color:#94a3b8; font-size:11px; text-transform:uppercase; letter-spacing:.06em; margin-bottom:8px; }}
    .kpi {{ font-size:28px; font-weight:700; }}
    .badge {{ display:inline-block; padding:4px 10px; border-radius:999px; font-size:12px; font-weight:600; }}
    .running {{ background:#2563eb; color:#fff; }}
    .idle {{ background:#16a34a; color:#fff; }}
    .paused {{ background:#b45309; color:#fff; font-size:11px; padding:2px 7px; }}
    .row-paused {{ opacity:0.65; }}
    .pause-select {{ width:auto; padding:4px 6px; font-size:12px; margin-right:3px; }}
    .bar {{ background:#1f2937; border-radius:8px; height:12px; overflow:hidden; margin:8px 0; }}
    .fill {{ background:linear-gradient(90deg, #2563eb, #22c55e); height:100%; }}
    .table-wrap {{ width:100%; overflow-x:auto; }}
    table {{ width:100%; border-collapse:collapse; font-size:13px; }}
    th, td {{ text-align:left; padding:8px; border-bottom:1px solid #1f2937; vertical-align:top; }}
    th {{ color:#94a3b8; font-weight:600; white-space:nowrap; }}
    .jobs-table td {{ overflow-wrap:anywhere; word-break:break-word; }}
    .jobs-table td:nth-child(5),
    .jobs-table td:nth-child(6),
    .jobs-table td:nth-child(8) {{ white-space:nowrap; overflow-wrap:normal; word-break:normal; }}
    pre {{ background:#0b1220; border:1px solid #1f2937; border-radius:8px; padding:12px; overflow-x:auto; font-size:12px; margin:0; }}
    input, select {{ background:#0b1220; color:#e5e7eb; border:1px solid #334155; border-radius:6px; padding:7px 9px; font-size:13px; width:100%; box-sizing:border-box; }}
    .form-grid {{ display:grid; grid-template-columns:repeat(2, 1fr); gap:10px; margin-bottom:10px; }}
    .btn {{ background:#2563eb; color:#fff; border:none; border-radius:6px; padding:8px 14px; font-size:13px; cursor:pointer; }}
    .btn-secondary {{ background:#1f2937; color:#e5e7eb; border:1px solid #334155; border-radius:6px; padding:6px 12px; font-size:12px; text-decoration:none; cursor:pointer; }}
    .btn-danger {{ background:#991b1b; color:#fff; border:none; border-radius:6px; padding:6px 10px; font-size:12px; cursor:pointer; }}
    .ok {{ color:#4ade80; margin:0; }}
    .flash {{ padding:10px 14px; border-radius:8px; margin-bottom:14px; font-size:13px; }}
    .ok-box {{ background:#052e16; border:1px solid #16a34a; color:#86efac; }}
    .err-box {{ background:#450a0a; border:1px solid #dc2626; color:#fca5a5; }}
    .muted {{ color:#94a3b8; font-size:12px; }}
    .log-table {{ width:100%; border-collapse:collapse; font-size:12px; }}
    .log-table th, .log-table td {{ padding:6px 8px; border-bottom:1px solid #1e293b; vertical-align:middle; }}
    .log-ts {{ color:#94a3b8; white-space:nowrap; font-family:ui-monospace,SFMono-Regular,Menlo,monospace; font-size:11px; }}
    .log-st {{ display:inline-block; padding:2px 7px; border-radius:999px; font-size:10px; font-weight:700; letter-spacing:.04em; white-space:nowrap; }}
    .log-st-start {{ background:#1e3a8a; color:#93c5fd; }}
    .log-st-ok {{ background:#14532d; color:#86efac; }}
    .log-st-info {{ background:#1e293b; color:#cbd5e1; }}
    .log-conn-title {{ color:#38bdf8; font-weight:600; }}
    .log-conn-route {{ color:#64748b; font-size:11px; font-family:ui-monospace,SFMono-Regular,Menlo,monospace; word-break:break-all; }}
    .log-file {{ color:#fbbf24; font-weight:600; font-family:ui-monospace,SFMono-Regular,Menlo,monospace; word-break:break-word; }}
    .preset-row {{ display:flex; flex-wrap:wrap; gap:5px; margin-top:6px; }}
    .preset-chip {{ display:inline-flex; align-items:center; background:#1e293b; border:1px solid #334155; border-radius:6px; overflow:hidden; }}
    .preset-chip:hover {{ border-color:#60a5fa; }}
    .preset-btn {{ background:transparent; color:#cbd5e1; border:none; padding:2px 6px 2px 7px; font-size:11px; cursor:pointer; font-family:ui-monospace,SFMono-Regular,Menlo,monospace; }}
    .preset-btn:hover {{ background:#334155; color:#fff; }}
    .preset-x {{ background:transparent; color:#94a3b8; border:none; border-left:1px solid #334155; padding:2px 5px; font-size:12px; line-height:1; cursor:pointer; }}
    .preset-x:hover {{ background:#991b1b; color:#fff; }}
    .preset-clear {{ background:#1e293b; border:1px solid #334155; border-radius:6px; padding:2px 7px; }}
    @media (max-width:800px) {{ .grid, .form-grid {{ grid-template-columns:1fr; }} }}
  </style>
</head>
<body>
  <div class="wrap">
    <h1>Transfer Dashboard</h1>
    <div class="sub">Ostatnia aktualizacja: {now_str}</div>
    {nav_html(active_tab, logged_in, csrf)}
    {flash}
    {body_html}
  </div>
</body>
</html>"""
    return page.encode("utf-8")


_LOG_TS_RE = re.compile(r"^\[(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\]\s*(.*)$")
_LOG_TITLE_RE = re.compile(r"^\[([^\]]+)\]\s*(.*)$")
_LOG_ROUTE_RE = re.compile(r"^(.+?)\s+\(([^(\n]*\s->\s.*)\)$")


def _parse_log_entry(line: str) -> Dict[str, str]:
    ts, rest = "", line.strip()
    m = _LOG_TS_RE.match(rest)
    if m:
        ts, rest = m.group(1), m.group(2).strip()
    kind = "info"
    body = rest
    if rest.startswith("Start transferu:"):
        kind = "start"
        body = rest[len("Start transferu:"):].strip()
    elif rest.startswith("Zakończono i przeniesiono:"):
        kind = "ok"
        body = rest[len("Zakończono i przeniesiono:"):].strip()
    else:
        return {"ts": ts, "kind": kind, "title": "", "route": "", "file": rest}

    title = ""
    mt = _LOG_TITLE_RE.match(body)
    if mt:
        title, body = mt.group(1).strip(), mt.group(2).strip()

    fname, route = body, ""
    mr = _LOG_ROUTE_RE.match(body)
    if mr:
        fname = mr.group(1).strip()
        route = mr.group(2).split(", tryb:", 1)[0].strip()
        base_f = fname.rsplit("/", 1)[-1]
        if base_f and route.endswith("/" + base_f):
            route = route[: -(len(base_f) + 1)]
    return {"ts": ts, "kind": kind, "title": title, "route": route, "file": fname}


_STABILITY_SIZE_RE = re.compile(r"Oczekuje na stabilizację rozmiaru:\s+.+?\s+\((\d+)\s*B\b")


def _fmt_human_size(num_bytes: int) -> str:
    if num_bytes < 0:
        return ""
    if num_bytes < 1024:
        return f"{num_bytes} B"
    val = float(num_bytes)
    for unit in ("KB", "MB", "GB", "TB"):
        val /= 1024.0
        if val < 1024.0 or unit == "TB":
            return f"{val:.1f} {unit}" if unit in ("KB", "MB") else f"{val:.2f} {unit}"
    return f"{num_bytes} B"


def _load_history_sizes() -> Dict[str, int]:
    sizes: Dict[str, int] = {}
    if not HISTORY_FILE.exists():
        return sizes
    try:
        with HISTORY_FILE.open("r", encoding="utf-8", errors="replace") as f:
            for raw in f:
                parts = raw.strip().split("|")
                if len(parts) < 4:
                    continue
                fname = parts[2].rsplit("/", 1)[-1].strip()
                sz_str = parts[3].strip()
                if fname and sz_str.isdigit():
                    sizes[fname] = int(sz_str)
    except Exception:
        return sizes
    return sizes


def _extract_log_size_badge(item: Dict[str, str], history_sizes: Dict[str, int]) -> str:
    size_bytes = -1
    if item["kind"] == "info":
        m = _STABILITY_SIZE_RE.search(item["file"])
        if m:
            size_bytes = int(m.group(1))
    else:
        base_f = item["file"].rsplit("/", 1)[-1].strip()
        if base_f in history_sizes:
            size_bytes = history_sizes[base_f]
    if size_bytes < 0:
        return ""
    return (
        f'<span class="muted" style="margin-right:6px;font-variant-numeric:tabular-nums;">'
        f'[{html.escape(_fmt_human_size(size_bytes))}]</span>'
    )


def render_ingest_log_table(log_lines: List[str], jobs: List[List[str]]) -> str:
    if not log_lines:
        return '<p class="muted">(brak wpisów)</p>'

    job_titles: Dict[str, str] = {}
    for j in jobs:
        if len(j) >= 8 and j[7]:
            job_titles[f"{j[0]} -> {j[1]}:{j[3]}"] = j[7]

    parsed = [_parse_log_entry(l) for l in log_lines]
    history_sizes = _load_history_sizes()
    file_meta: Dict[str, Tuple[str, str]] = {}
    for item in parsed:
        if item["route"]:
            title = item["title"] or job_titles.get(item["route"], "")
            base_f = item["file"].rsplit("/", 1)[-1]
            file_meta.setdefault(base_f, (title, item["route"]))

    rows = []
    for item in parsed:
        ts_short = item["ts"][5:] if len(item["ts"]) == 19 else item["ts"]
        route = item["route"]
        title = item["title"] or (job_titles.get(route, "") if route else "")
        if not route and item["kind"] == "ok":
            base_f = item["file"].rsplit("/", 1)[-1]
            if base_f in file_meta:
                fb_title, fb_route = file_meta[base_f]
                title = title or fb_title
                route = fb_route

        if item["kind"] == "start":
            st_html = '<span class="log-st log-st-start">START</span>'
        elif item["kind"] == "ok":
            st_html = '<span class="log-st log-st-ok">OK</span>'
        else:
            st_html = '<span class="log-st log-st-info">INFO</span>'

        if title and route:
            conn_html = (
                f'<div class="log-conn-title">{html.escape(title)}</div>'
                f'<div class="log-conn-route">{html.escape(route)}</div>'
            )
        elif title:
            conn_html = f'<div class="log-conn-title">{html.escape(title)}</div>'
        elif route:
            conn_html = f'<div class="log-conn-title">{html.escape(route)}</div>'
        else:
            conn_html = '<span class="muted">—</span>'

        file_html = _extract_log_size_badge(item, history_sizes) + f'<span class="log-file">{html.escape(item["file"])}</span>'
        rows.append(
            f'<tr><td class="log-ts">{html.escape(ts_short)}</td>'
            f'<td>{st_html}</td><td>{conn_html}</td><td>{file_html}</td></tr>'
        )

    return (
        '<div class="table-wrap"><table class="log-table">'
        '<thead><tr><th>Czas</th><th>Status</th><th>Zadanie / połączenie</th><th>Plik</th></tr></thead>'
        f'<tbody>{"".join(rows)}</tbody></table></div>'
    )


def render_ingest_log_table_filtered(
    log_lines: List[str],
    jobs: List[List[str]],
    log_q: str = "",
    log_job: str = "",
    log_page: int = 1,
    per_page: int = 25,
) -> str:
    from urllib.parse import urlencode

    job_titles: Dict[str, str] = {}
    job_options: List[str] = []
    seen_opts = set()
    for j in jobs:
        title = j[7].strip() if len(j) >= 8 and j[7] else ""
        route = f"{j[0]} -> {j[1]}:{j[3]}" if len(j) >= 4 else ""
        if title and route:
            job_titles[route] = title
        opt_label = title or route
        if opt_label and opt_label not in seen_opts:
            seen_opts.add(opt_label)
            job_options.append(opt_label)

    parsed = [_parse_log_entry(l) for l in log_lines]
    history_sizes = _load_history_sizes()
    file_meta: Dict[str, Tuple[str, str]] = {}
    for item in parsed:
        if item["route"]:
            title = item["title"] or job_titles.get(item["route"], "")
            base_f = item["file"].rsplit("/", 1)[-1]
            file_meta.setdefault(base_f, (title, item["route"]))

    enriched = []
    q_low = log_q.strip().lower()
    job_filter = log_job.strip()
    for item in parsed:
        route = item["route"]
        title = item["title"] or (job_titles.get(route, "") if route else "")
        if not route and item["kind"] == "ok":
            base_f = item["file"].rsplit("/", 1)[-1]
            if base_f in file_meta:
                fb_title, fb_route = file_meta[base_f]
                title = title or fb_title
                route = fb_route
        opt_label = title or route
        if opt_label and opt_label not in seen_opts:
            seen_opts.add(opt_label)
            job_options.append(opt_label)

        if q_low and q_low not in item["file"].lower() and q_low not in title.lower():
            continue
        if job_filter and job_filter != title and job_filter != route:
            continue

        enriched.append((item, title, route))

    total = len(enriched)
    total_pages = max(1, (total + per_page - 1) // per_page)
    page = min(max(1, int(log_page)), total_pages)
    start_i = (page - 1) * per_page
    page_items = enriched[start_i:start_i + per_page]

    # Pasek filtrów
    opts_html = ['<option value="">Wszystkie zadania</option>']
    for opt in sorted(job_options, key=lambda x: x.lower()):
        sel = " selected" if opt == job_filter else ""
        opt_esc = html.escape(opt, quote=True)
        opts_html.append(f'<option value="{opt_esc}"{sel}>{html.escape(opt)}</option>')

    q_esc = html.escape(log_q, quote=True)
    clear_link = ' <a class="btn-secondary" href="/" style="padding:5px 10px;font-size:12px;text-decoration:none;">Wyczyść</a>' if (log_q or log_job) else ""
    filter_bar = (
        '<form method="get" action="/" style="display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:10px;">'
        f'<input name="q" value="{q_esc}" placeholder="Szukaj nazwy pliku…" style="flex:1;min-width:190px;max-width:340px;padding:6px 9px;font-size:13px;">'
        f'<select name="job" style="min-width:180px;max-width:300px;padding:6px 9px;font-size:13px;">{"".join(opts_html)}</select>'
        '<button class="btn" type="submit" style="padding:6px 12px;font-size:13px;">Filtruj</button>'
        f'{clear_link}'
        f'<span class="muted" style="margin-left:auto;font-size:12px;">Znaleziono: {total}</span>'
        '</form>'
    )

    if not page_items:
        return filter_bar + '<p class="muted">(brak pasujących wpisów)</p>'

    rows = []
    for item, title, route in page_items:
        ts_short = item["ts"][5:] if len(item["ts"]) == 19 else item["ts"]
        if item["kind"] == "start":
            st_html = '<span class="log-st log-st-start">START</span>'
        elif item["kind"] == "ok":
            st_html = '<span class="log-st log-st-ok">OK</span>'
        else:
            st_html = '<span class="log-st log-st-info">INFO</span>'

        if title and route:
            conn_html = (
                f'<div class="log-conn-title">{html.escape(title)}</div>'
                f'<div class="log-conn-route">{html.escape(route)}</div>'
            )
        elif title:
            conn_html = f'<div class="log-conn-title">{html.escape(title)}</div>'
        elif route:
            conn_html = f'<div class="log-conn-title">{html.escape(route)}</div>'
        else:
            conn_html = '<span class="muted">—</span>'

        file_html = _extract_log_size_badge(item, history_sizes) + f'<span class="log-file">{html.escape(item["file"])}</span>'
        rows.append(
            f'<tr><td class="log-ts">{html.escape(ts_short)}</td>'
            f'<td>{st_html}</td><td>{conn_html}</td><td>{file_html}</td></tr>'
        )

    def _page_url(target_p: int) -> str:
        params = {}
        if log_q:
            params["q"] = log_q
        if log_job:
            params["job"] = log_job
        if target_p > 1:
            params["page"] = str(target_p)
        return "/?" + urlencode(params) if params else "/"

    pager_html = ""
    if total_pages > 1:
        prev_btn = (
            f'<a class="btn-secondary" href="{html.escape(_page_url(page - 1), quote=True)}" style="padding:4px 10px;font-size:12px;text-decoration:none;">← Poprzednia</a>'
            if page > 1
            else '<span class="muted" style="font-size:12px;padding:4px 10px;">← Poprzednia</span>'
        )
        next_btn = (
            f'<a class="btn-secondary" href="{html.escape(_page_url(page + 1), quote=True)}" style="padding:4px 10px;font-size:12px;text-decoration:none;">Następna →</a>'
            if page < total_pages
            else '<span class="muted" style="font-size:12px;padding:4px 10px;">Następna →</span>'
        )
        pager_html = (
            '<div style="display:flex;justify-content:space-between;align-items:center;margin-top:10px;">'
            f'{prev_btn}'
            f'<span class="muted" style="font-size:12px;">Strona {page} z {total_pages}</span>'
            f'{next_btn}'
            '</div>'
        )

    return (
        filter_bar
        + '<div class="table-wrap"><table class="log-table">'
        '<thead><tr><th>Czas</th><th>Status</th><th>Zadanie / połączenie</th><th>Plik</th></tr></thead>'
        f'<tbody>{"".join(rows)}</tbody></table></div>'
        + pager_html
    )


STATUS_JS_PAYLOAD = """(function(){
  var el = document.getElementById('next-scan-countdown');
  if (!el) return;
  var rem = parseInt(el.getAttribute('data-remaining') || '', 10);
  if (isNaN(rem) || rem < 0) return;
  var targetMs = Date.now() + rem * 1000;

  function render() {
    var left = Math.max(0, Math.ceil((targetMs - Date.now()) / 1000));
    if (left <= 0) {
      el.textContent = 'Kolejne sprawdzenie: uruchamianie…';
      return false;
    }
    var m = Math.floor(left / 60);
    var s = left % 60;
    var mm = (m < 10 ? '0' : '') + m;
    var ss = (s < 10 ? '0' : '') + s;
    el.textContent = 'Kolejne sprawdzenie za: ' + mm + ':' + ss;
    return true;
  }

  if (render()) {
    var timer = setInterval(function() {
      if (!render()) clearInterval(timer);
    }, 1000);
  }
})();
""".encode("utf-8")


def read_next_scan_remaining(
    path: Path = LAST_SCAN_FILE,
    interval_sec: int = SCAN_INTERVAL_SEC,
    now_ts: Optional[int] = None,
) -> Optional[int]:
    if not path.exists():
        return None
    try:
        raw = path.read_text(encoding="utf-8").strip()
        if not raw.isdigit():
            return None
        last_ts = int(raw)
        if last_ts <= 0:
            return None
        cur = int(time.time()) if now_ts is None else int(now_ts)
        elapsed = max(0, cur - last_ts)
        return max(0, interval_sec - elapsed)
    except Exception:
        return None


def render_next_scan_html() -> str:
    rem = read_next_scan_remaining()
    if rem is None:
        return '<span class="muted" style="margin-left:10px;">Kolejne sprawdzenie: oczekiwanie na zapis cyklu…</span>'
    if rem <= 0:
        return (
            '<span id="next-scan-countdown" class="muted" data-remaining="0" '
            'style="margin-left:10px;font-variant-numeric:tabular-nums;">'
            'Kolejne sprawdzenie: uruchamianie…</span>'
            '<script src="/status.js" defer></script>'
        )
    mm, ss = divmod(rem, 60)
    return (
        f'<span id="next-scan-countdown" class="muted" data-remaining="{rem}" '
        f'style="margin-left:10px;font-variant-numeric:tabular-nums;">'
        f'Kolejne sprawdzenie za: {mm:02d}:{ss:02d}</span>'
        f'<script src="/status.js" defer></script>'
    )


def build_status_page(logged_in: bool, csrf: str, msg: str, err: str, log_q: str = "", log_job: str = "", log_page: int = 1) -> bytes:
    locked = has_active_locks()
    active_cmds = get_active_transfers()
    progresses = read_all_progress() if active_cmds else []
    cfg = read_settings()
    jobs = read_jobs()
    history_count = count_lines(HISTORY_FILE)
    log_lines = list(reversed(read_tail(OUT_LOG, 2000)))
    err_lines = list(reversed(read_new_errors(20)))
    lim_state = "WŁ" if cfg["LIMITER_ENABLED"] == "1" else "WYŁ"

    if active_cmds:
        status_badge = f'<span class="badge running">TRANSFER ({len(active_cmds)}/{cfg["MAX_PARALLEL_JOBS"]})</span>'
        parts = []
        for pr in progresses:
            fname = html.escape(str(pr["name"]) or "Plik w trakcie transferu")
            rlabel = html.escape(str(pr["remote"]))
            pct = int(pr["pct"])
            eta = f'{pr["eta"]} s' if pr["eta"] is not None else "—"
            parts.append(
                f'<div style="margin-bottom:10px;"><div><strong>[{rlabel}] {fname}</strong></div>'
                f'<div class="bar"><div class="fill" style="width:{pct}%"></div></div>'
                f'<div class="muted">{pct}% ({pr["done_gb"]:.2f} GB / {pr["size_gb"]:.2f} GB) · '
                f'{pr["speed_mbs"]:.2f} MB/s · ETA: {html.escape(eta)}</div></div>'
            )
        cmd_text = html.escape("\n".join(active_cmds))
        status_detail = "".join(parts) + f'<pre style="margin-top:8px;">{cmd_text}</pre>'
    elif locked:
        moveto_cmds = get_active_processes("rclone moveto")
        lsf_cmds = get_active_processes("rclone lsf")
        if moveto_cmds:
            status_badge = '<span class="badge running">PRZENOSZENIE</span>'
            cmd_text = html.escape("\n".join(moveto_cmds))
            status_detail = "Przenoszenie pliku z katalogu temp do katalogu docelowego (moveto)." + f'<pre style="margin-top:8px;">{cmd_text}</pre>'
        elif lsf_cmds:
            status_badge = '<span class="badge running">SKANOWANIE</span>'
            cmd_text = html.escape("\n".join(lsf_cmds))
            status_detail = "Skrypt sprawdza źródło w poszukiwaniu nowych plików (rclone lsf)." + f'<pre style="margin-top:8px;">{cmd_text}</pre>'
        else:
            status_badge = '<span class="badge running">OCZEKIWANIE (SETTLE)</span>'
            status_detail = "Blokada aktywna — trwa pauza SETTLE_DELAY lub przygotowanie kolejnego zadania."
    else:
        status_badge = '<span class="badge idle">OCZEKUJE (CYKL CO 5 MIN)</span>' + render_next_scan_html()
        status_detail = (
            f'Brak aktywnego transferu. Limit równoległy: {html.escape(cfg["MAX_PARALLEL_JOBS"])} · '
            f'Limity per serwer: {lim_state}'
        )

    _pauses = read_pauses()
    _jobs_tr = []
    for j in jobs:
        _plabel = get_pause_label(j, _pauses)
        _badge = f' <span class="badge paused">PAUZA ({html.escape(_plabel)})</span>' if _plabel else ""
        _cls = ' class="row-paused"' if _plabel else ""
        _tcell = f'<strong>{html.escape(j[7])}</strong>' if j[7] else '<span class="muted">—</span>'
        _stab_lbl = '<span class="badge" style="background:#14532d;color:#86efac;">2 skany</span>' if j[8] != "0" else '<span class="badge" style="background:#1e3a8a;color:#bfdbfe;">Od razu</span>'
        _jobs_tr.append(
            f"<tr{_cls}><td>{_tcell}{_badge}</td><td>{html.escape(j[0])}</td><td>{html.escape(j[1] + ':' + j[3])}</td>"
            f"<td>{html.escape(j[4])}</td><td>{html.escape(j[5])}</td><td>{_stab_lbl}</td></tr>"
        )
    jobs_rows = "".join(_jobs_tr) or '<tr><td colspan="6">Brak aktywnych zadań w jobs.conf</td></tr>'

    log_lines_display = [l for l in log_lines if "Oczekuje na stabilizację rozmiaru:" not in l]
    log_table_html = render_ingest_log_table_filtered(log_lines_display, jobs, log_q=log_q, log_job=log_job, log_page=log_page, per_page=25)
    unresolved_err_lines = _filter_unresolved_err_lines(err_lines)
    err_table_html = render_errors_table_html(unresolved_err_lines, logged_in=logged_in, csrf=csrf) if unresolved_err_lines else ""
    clear_btn = ""
    if unresolved_err_lines and logged_in:
        clear_btn = (
            f'<form method="post" action="/clear-errors" style="display:inline;">'
            f'<input type="hidden" name="csrf" value="{html.escape(csrf)}">'
            f'<button class="btn-secondary" type="submit">Wyczyść błędy</button></form>'
        )
    elif unresolved_err_lines:
        clear_btn = '<a class="btn-secondary" href="/login">Zaloguj, aby wyczyścić</a>'

    err_content = (
        f'<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">'
        f'<span style="color:#f87171;font-size:12px;">Nowe wpisy błędów</span>{clear_btn}</div>'
        f"{err_table_html}"
        if unresolved_err_lines
        else ""
    )

    pending_stab_html = render_pending_stability_html() if logged_in else ""
    retry_table_html, _retry_cnt = render_retry_table_html(csrf) if logged_in else ("", 0)
    err_card_html = (
        f'<div class="card err-card"><div class="label">Kolejka ponowień i błędy</div>{retry_table_html}{err_content}</div>'
        if (unresolved_err_lines or _retry_cnt > 0)
        else ""
    )
    body = f"""
    <div class="grid">
      <div class="card"><div class="label">Status</div>{status_badge}</div>
      <div class="card"><div class="label">Aktywne zadania</div><div class="kpi">{len(jobs)}</div></div>
      <div class="card"><div class="label">Plików w rejestrze (history.log)</div><div class="kpi">{history_count}</div></div>
    </div>
    <div class="card"><div class="label">Bieżąca operacja</div>{status_detail}</div>
    <div class="card">
      <div class="label">Kolejka zadań (jobs.conf)</div>
      <table><thead><tr><th>Nazwa</th><th>Źródło</th><th>Katalog docelowy</th><th>Maska</th><th>Tryb</th><th>Stabilność</th></tr></thead>
      <tbody>{jobs_rows}</tbody></table>
    </div>
    <div class="card"><div class="label">Oczekujące na stabilizację (pending_stability)</div>{pending_stab_html}</div>
    <div class="card"><div class="label">Ostatnie zdarzenia (ingest.log)</div>{log_table_html}</div>
    {err_card_html}
    """
    return wrap_page("Status", body, "status", logged_in, csrf, msg, err, auto_refresh=(not (log_q or log_job or log_page > 1)))


def build_login_page(err: str = "") -> bytes:
    body = """
    <div class="card" style="max-width:420px;margin:40px auto;">
      <div class="label">Logowanie do panelu edycji</div>
      <form method="post" action="/login">
        <div style="margin-bottom:12px;">
          <label class="muted">Hasło administratora</label>
          <input type="password" name="password" required autocomplete="current-password">
        </div>
        <button class="btn" type="submit">Zaloguj</button>
      </form>
    </div>
    """
    return wrap_page("Logowanie", body, "status", False, "", "", err, auto_refresh=False)


_SAFE_REMOTE_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_-]{0,31}$")


def _split_src_remote(raw: str) -> Tuple[str, str]:
    s = (raw or "").strip()
    if ":" in s:
        base, sub = s.split(":", 1)
        return base.strip(), sub.strip().strip("/")
    return s, ""


def _build_src_remote(
    src_base_raw: str,
    src_sub_raw: str,
    known_remotes: set,
    allowed_existing: str = "",
) -> str:
    src_base = clean_field(src_base_raw, 32)
    src_sub = clean_field(src_sub_raw, 220).strip("/")
    if not src_base or not _SAFE_REMOTE_RE.match(src_base):
        raise ValueError("Wybierz prawidłowy remote źródłowy z listy rclone.")
    if src_base not in known_remotes and src_base != allowed_existing:
        raise ValueError("Wybrany remote źródłowy nie istnieje w konfiguracji rclone.")
    if src_sub:
        if (
            src_sub.startswith("-")
            or ":" in src_sub
            or "\\" in src_sub
            or ".." in src_sub.split("/")
        ):
            raise ValueError("Podkatalog źródła zawiera niedozwoloną ścieżkę (.., :, \\ lub wiodący -).")
    return f"{src_base}:{src_sub}"


def _validate_dst_remote(
    dst_raw: str,
    known_remotes: set,
    allowed_existing: str = "",
) -> str:
    dst = clean_field(dst_raw, 32)
    if not dst or not _SAFE_REMOTE_RE.match(dst):
        raise ValueError("Wybierz prawidłowy dst_remote z listy rclone.")
    if dst not in known_remotes and dst != allowed_existing:
        raise ValueError("Wybrany dst_remote nie istnieje w konfiguracji rclone.")
    return dst


def _build_remote_select(
    field_name: str,
    remotes: List[Dict[str, str]],
    current_val: str,
    include_empty: bool = False,
) -> str:
    names = [str(r["name"]) for r in remotes if isinstance(r, dict) and r.get("name")]
    opts = []
    if include_empty:
        opts.append('<option value="">-- wybierz remote --</option>')
    matched = False
    for name in names:
        sel = " selected" if name == current_val else ""
        if sel:
            matched = True
        opts.append(f'<option value="{html.escape(name)}"{sel}>{html.escape(name)}</option>')
    if current_val and not matched:
        opts.append(
            f'<option value="{html.escape(current_val)}" selected>{html.escape(current_val)} (spoza listy)</option>'
        )
    return f'<select name="{html.escape(field_name)}" required>{"".join(opts)}</select>'


def build_jobs_page(csrf: str, msg: str = "", err: str = "") -> bytes:
    jobs = read_jobs()
    remotes = get_rclone_remotes()
    _pauses = read_pauses()
    rows = ""
    for idx, j in enumerate(jobs):
        _plabel = get_pause_label(j, _pauses)
        _row_cls = ' class="row-paused"' if _plabel else ""
        _pause_badge = f' <span class="badge paused">PAUZA {html.escape(_plabel)}</span>' if _plabel else ""
        if _plabel:
            _pause_ctrl = (
                f'<form method="post" action="/jobs/resume" style="display:inline;margin-right:4px;">'
                f'<input type="hidden" name="csrf" value="{html.escape(csrf)}">'
                f'<input type="hidden" name="index" value="{idx}">'
                f'<button class="btn-secondary" type="submit" style="border-color:#16a34a;color:#86efac;">Wznów</button></form>'
            )
        else:
            _pause_ctrl = (
                f'<form method="post" action="/jobs/pause" style="display:inline;margin-right:4px;">'
                f'<input type="hidden" name="csrf" value="{html.escape(csrf)}">'
                f'<input type="hidden" name="index" value="{idx}">'
                f'<select name="minutes" class="pause-select" title="Czas pauzy">'
                f'<option value="30">30m</option><option value="60" selected>1h</option>'
                f'<option value="180">3h</option><option value="720">12h</option>'
                f'<option value="1440">24h</option><option value="0">&infin;</option></select>'
                f'<button class="btn-secondary" type="submit">Pauza</button></form>'
            )
        _tcell = f'<strong>{html.escape(j[7])}</strong>' if j[7] else '<span class="muted">—</span>'
        rows += f"""
        <tr{_row_cls}>
          <td>{_tcell}{_pause_badge}</td>
          <td>{html.escape(j[0])}</td>
          <td>{html.escape(j[1])}</td>
          <td>{html.escape(j[2])}</td>
          <td>{html.escape(j[3])}</td>
          <td>{html.escape(j[4])}</td>
          <td>{html.escape(j[5])}</td>
          <td>{html.escape(j[6])}</td>
          <td>{'<span class="badge" style="background:#14532d;color:#86efac;">2 skany</span>' if (len(j) < 9 or j[8] != "0") else '<span class="badge" style="background:#1e3a8a;color:#bfdbfe;">Od razu</span>'}</td>
        <td style="white-space:nowrap;">
            {_pause_ctrl}<a class="btn-secondary" href="/jobs/edit?index={idx}" style="margin-right:4px;">Edytuj</a>
            <form method="post" action="/jobs/delete" style="display:inline;">
              <input type="hidden" name="csrf" value="{html.escape(csrf)}">
              <input type="hidden" name="index" value="{idx}">
              <button class="btn-danger" type="submit">Usuń</button>
            </form>
          </td>
        </tr>"""
    if not rows:
        rows = '<tr><td colspan="9">Brak zadań.</td></tr>'

    mode_opts = "".join(f'<option value="{m}">{m}</option>' for m in ALLOWED_MODES)
    _presets = read_presets()
    mask_presets_html = render_preset_row("mask", _presets["mask"], csrf, include_clear=False)
    excl_presets_html = render_preset_row("exclude", _presets["exclude"], csrf, include_clear=True)
    body = f"""
    <div class="card">
      <div class="label">Istniejące zadania (jobs.conf)</div>
      <p class="muted">Uwaga: zmiana katalogu docelowego w jobs.conf wymaga zaktualizowania wpisów w history.log, inaczej starsze pliki zostaną pobrane ponownie.</p>
      <div class="table-wrap"><table class="jobs-table">
        <thead><tr><th>Nazwa</th><th>Źródło</th><th>dst_remote</th><th>Katalog temp</th><th>Katalog docelowy</th><th>Maska</th><th>Tryb</th><th>Wyklucz</th><th>Stabilność</th><th>Akcja</th></tr></thead>
        <tbody>{rows}</tbody>
      </table></div>
    </div>
    <div class="card">
      <div class="label">Dodaj nowe zadanie</div>
      <form method="post" action="/jobs/add">
        <input type="hidden" name="csrf" value="{html.escape(csrf)}">
        <div class="form-grid">
          <div style="grid-column:1 / -1;"><label class="muted">Nazwa / tytuł zadania (opcjonalnie)</label><input name="title" maxlength="80" placeholder="np. Provider A — pliki TS"></div>
          <div><label class="muted">Źródło (remote rclone)</label>{_build_remote_select("src_remote_base", remotes, "", include_empty=True)}</div>
          <div><label class="muted">Podkatalog źródła (opcjonalnie)</label><input id="src_subpath_input" name="src_subpath" list="src_subpath_list" placeholder="np. incoming" autocomplete="off"><datalist id="src_subpath_list"></datalist><div id="src_subpath_status" class="muted" style="font-size:11px;margin-top:4px;"></div></div>
          <div><label class="muted">dst_remote</label>{_build_remote_select("dst_remote", remotes, "", include_empty=True)}</div>
          <div><label class="muted">Katalog temp</label><input id="dest_temp_input" name="dest_temp" list="dest_temp_list" placeholder="np. D/Provider/temp" autocomplete="off" required><datalist id="dest_temp_list"></datalist><div id="dest_temp_status" class="muted" style="font-size:11px;margin-top:4px;"></div></div>
          <div><label class="muted">Katalog docelowy</label><input id="dest_final_input" name="dest_final" list="dest_final_list" placeholder="np. D/Provider/archive" autocomplete="off" required><datalist id="dest_final_list"></datalist><div id="dest_final_status" class="muted" style="font-size:11px;margin-top:4px;"></div></div>
          <div><label class="muted">Maska (np. *.{{tar,TAR}})</label><input name="mask" required>{mask_presets_html}</div>
          <div><label class="muted">Tryb</label><select name="mode">{mode_opts}</select></div>
          <div><label class="muted">Wyklucz (opcjonalnie, np. t_4k/**)</label><input name="exclude">{excl_presets_html}</div>
        </div>
        <div style="margin:12px 0;"><label class="muted">Zakres pobierania</label><select name="sync_scope"><option value="all">Pobieraj wszystkie</option><option value="from_now">Pobieraj od teraz (pomiń obecne pliki)</option></select></div>
        <div style="margin:12px 0;"><label style="display:flex;align-items:center;gap:8px;cursor:pointer;font-size:13px;"><input type="checkbox" name="require_stability" value="1" checked style="width:auto;"><span>Wymagaj stabilności rozmiaru (2 kolejne skany przed pobraniem; wyłącz dla małych XML/XLSX/JPG)</span></label></div>
      <button class="btn" type="submit">Dodaj zadanie</button>
      </form>
    </div>
    """
    body += '<script src="/jobs.js" defer></script>'
    return wrap_page("Zadania", body, "jobs", True, csrf, msg, err, auto_refresh=False)


def build_job_edit_page(index: int, csrf: str, msg: str = "", err: str = "") -> bytes:
    jobs = read_jobs()
    if index < 0 or index >= len(jobs):
        return wrap_page("Błąd", '<div class="card"><p>Nieprawidłowy indeks zadania.</p><a class="btn-secondary" href="/jobs">Wróć</a></div>', "jobs", True, csrf)
    j = jobs[index]
    _stab_checked = " checked" if (len(j) < 9 or j[8] != "0") else ""
    remotes = get_rclone_remotes()
    src_base, src_sub = _split_src_remote(j[0])
    mode_opts = "".join(
        f'<option value="{m}" {"selected" if j[5] == m else ""}>{m}</option>'
        for m in ALLOWED_MODES
    )
    _presets = read_presets()
    mask_presets_html = render_preset_row("mask", _presets["mask"], csrf, include_clear=False)
    excl_presets_html = render_preset_row("exclude", _presets["exclude"], csrf, include_clear=True)
    body = f"""
    <div class="card">
      <div class="label">Edycja zadania #{index + 1}</div>
      <form method="post" action="/jobs/update">
        <input type="hidden" name="csrf" value="{html.escape(csrf)}">
        <input type="hidden" name="index" value="{index}">
        <div class="form-grid">
          <div style="grid-column:1 / -1;"><label class="muted">Nazwa / tytuł zadania (opcjonalnie)</label><input name="title" maxlength="80" value="{html.escape(j[7])}" placeholder="np. Provider A — pliki TS"></div>
          <div><label class="muted">Źródło (remote rclone)</label>{_build_remote_select("src_remote_base", remotes, src_base, include_empty=False)}</div>
          <div><label class="muted">Podkatalog źródła (opcjonalnie)</label><input id="src_subpath_input" name="src_subpath" list="src_subpath_list" value="{html.escape(src_sub)}" placeholder="np. incoming" autocomplete="off"><datalist id="src_subpath_list"></datalist><div id="src_subpath_status" class="muted" style="font-size:11px;margin-top:4px;"></div></div>
          <div><label class="muted">dst_remote</label>{_build_remote_select("dst_remote", remotes, j[1], include_empty=False)}</div>
          <div><label class="muted">Katalog temp</label><input id="dest_temp_input" name="dest_temp" list="dest_temp_list" value="{html.escape(j[2])}" placeholder="np. D/Provider/temp" autocomplete="off" required><datalist id="dest_temp_list"></datalist><div id="dest_temp_status" class="muted" style="font-size:11px;margin-top:4px;"></div></div>
          <div><label class="muted">Katalog docelowy</label><input id="dest_final_input" name="dest_final" list="dest_final_list" value="{html.escape(j[3])}" placeholder="np. D/Provider/archive" autocomplete="off" required><datalist id="dest_final_list"></datalist><div id="dest_final_status" class="muted" style="font-size:11px;margin-top:4px;"></div></div>
          <div><label class="muted">Maska</label><input name="mask" value="{html.escape(j[4])}" required>{mask_presets_html}</div>
          <div><label class="muted">Tryb</label><select name="mode">{mode_opts}</select></div>
          <div><label class="muted">Wyklucz (opcjonalnie)</label><input name="exclude" value="{html.escape(j[6])}">{excl_presets_html}</div>
        </div>
        <div style="margin:12px 0;">
          <label style="display:flex;align-items:center;gap:8px;cursor:pointer;font-size:13px;">
            <input type="checkbox" name="update_history" value="1" checked style="width:auto;">
            <span>Zaktualizuj też wpisy w <code>history.log</code> (jeśli zmienił się katalog docelowy — zapobiega ponownemu pobraniu starych plików)</span>
          </label>
        </div>
        <div style="margin:12px 0;"><label class="muted">Zakres pobierania</label><select name="sync_scope"><option value="all">Pobieraj wszystkie (bez zmian w historii)</option><option value="from_now">Pobieraj od teraz (dopisz obecne pliki do pominięcia)</option></select></div>
        <div style="margin:12px 0;"><label style="display:flex;align-items:center;gap:8px;cursor:pointer;font-size:13px;"><input type="checkbox" name="require_stability" value="1"{_stab_checked} style="width:auto;"><span>Wymagaj stabilności rozmiaru (2 kolejne skany przed pobraniem; wyłącz dla małych XML/XLSX/JPG)</span></label></div>
        <button class="btn" type="submit">Zapisz zmiany</button>
        <a class="btn-secondary" href="/jobs" style="margin-left:8px;">Anuluj</a>
      </form>
    </div>
    """
    body += '<script src="/jobs.js" defer></script>'
    return wrap_page("Edycja zadania", body, "jobs", True, csrf, msg, err, auto_refresh=False)


def build_remotes_page(csrf: str, msg: str = "", err: str = "") -> bytes:
    remotes = get_rclone_remotes()
    rows = ""
    for r in remotes:
        rname = html.escape(r["name"])
        rows += f"""
        <tr>
          <td><strong>{rname}</strong></td>
          <td>{html.escape(r["type"])}</td>
          <td>{html.escape(r["host"])}</td>
          <td>{html.escape(r["port"])}</td>
          <td>{html.escape(r["user"])}</td>
          <td>{html.escape(r.get("concurrency") or "domyślne")}</td>
          <td>{html.escape(r["has_pass"])}</td>
          <td style="white-space:nowrap;">
            <a class="btn-secondary" href="/remotes/edit?name={quote(r['name'])}" style="margin-right:4px;">Edytuj</a>
            <form method="post" action="/remotes/test" style="display:inline;">
              <input type="hidden" name="csrf" value="{html.escape(csrf)}">
              <input type="hidden" name="name" value="{rname}">
              <button class="btn-secondary" type="submit">Testuj</button>
            </form>
            <a class="btn-danger" href="/remotes/confirm-delete?name={quote(r['name'])}" style="text-decoration:none;display:inline-block;">Usuń</a>
          </td>
        </tr>"""
    if not rows:
        rows = '<tr><td colspan="8">Brak skonfigurowanych połączeń w rclone.</td></tr>'

    type_opts = "".join(f'<option value="{t}">{t.upper()}</option>' for t in ALLOWED_REMOTE_TYPES)
    body = f"""
    <div class="card">
      <div class="label">Połączenia rclone</div>
      <p class="muted">Hasła nigdy nie są odczytywane ani wysyłane do przeglądarki. Przed każdą zmianą tworzony jest backup w ~/ingest_vod/backups/.</p>
      <table>
        <thead><tr><th>Nazwa</th><th>Typ</th><th>Host</th><th>Port</th><th>Użytkownik</th><th>Concurrency</th><th>Hasło zapisane</th><th>Akcje</th></tr></thead>
        <tbody>{rows}</tbody>
      </table>
    </div>
    <div class="card">
      <div class="label">Dodaj lub zaktualizuj połączenie</div>
      <form method="post" action="/remotes/save">
        <input type="hidden" name="csrf" value="{html.escape(csrf)}">
        <div class="form-grid">
          <div><label class="muted">Nazwa (litery, cyfry, _, -)</label><input name="name" required pattern="[A-Za-z0-9_-]{{1,32}}"></div>
          <div><label class="muted">Typ</label><select name="type">{type_opts}</select></div>
          <div><label class="muted">Host / IP</label><input name="host" required></div>
          <div><label class="muted">Port (opcjonalnie)</label><input name="port" pattern="[0-9]{{1,5}}"></div>
          <div><label class="muted">Użytkownik</label><input name="user" autocomplete="off"></div>
          <div><label class="muted">Hasło (zostaw puste, aby nie zmieniać)</label><input type="password" name="pass" autocomplete="new-password"></div>
        </div>
        <button class="btn" type="submit">Zapisz połączenie</button>
      </form>
    </div>
    """
    return wrap_page("Połączenia", body, "remotes", True, csrf, msg, err, auto_refresh=False)


def build_remote_edit_page(name: str, csrf: str, msg: str = "", err: str = "") -> bytes:
    remotes = {r["name"]: r for r in get_rclone_remotes()}
    r = remotes.get(name)
    if not r:
        return wrap_page(
            "Błąd",
            '<div class="card"><p>Nie znaleziono takiego połączenia.</p><a class="btn-secondary" href="/remotes">Wróć</a></div>',
            "remotes",
            True,
            csrf,
        )
    rname = html.escape(r["name"])
    rtype = html.escape(r["type"])
    rhost = html.escape(r["host"])
    rport = html.escape(r["port"])
    ruser = html.escape(r["user"])
    rconc = html.escape(r.get("concurrency", ""))
    body = f"""
    <div class="card">
      <div class="label">Edycja połączenia rclone: {rname}</div>
      <p class="muted">Hasło nie jest odczytywane ani wyświetlane. Zostaw pole hasła puste, aby zachować obecne.</p>
      <form method="post" action="/remotes/save">
        <input type="hidden" name="csrf" value="{html.escape(csrf)}">
        <input type="hidden" name="name" value="{rname}">
        <input type="hidden" name="type" value="{rtype}">
        <div class="form-grid">
          <div><label class="muted">Nazwa</label><input value="{rname}" disabled></div>
          <div><label class="muted">Typ</label><input value="{rtype.upper()}" disabled></div>
          <div><label class="muted">Host / IP</label><input name="host" value="{rhost}" required></div>
          <div><label class="muted">Port (opcjonalnie)</label><input name="port" value="{rport}" pattern="[0-9]{{1,5}}"></div>
          <div><label class="muted">Użytkownik</label><input name="user" value="{ruser}" autocomplete="off"></div>
          <div><label class="muted">Nowe hasło (zostaw puste, aby nie zmieniać)</label><input type="password" name="pass" autocomplete="new-password"></div>
          <div><label class="muted">Concurrency (opcjonalnie, np. 1 dla FTP)</label><input name="concurrency" value="{rconc}" pattern="[0-9]{{1,2}}"></div>
        </div>
        <button class="btn" type="submit">Zapisz zmiany</button>
        <a class="btn-secondary" href="/remotes" style="margin-left:8px;">Anuluj</a>
      </form>
    </div>
    """
    return wrap_page("Edycja połączenia", body, "remotes", True, csrf, msg, err, auto_refresh=False)



REMOTE_LIMITS_FILE = BASE_DIR / "remote_limits.json"
REMOTE_KEY_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")


def sanitize_remote_key(src_remote: str) -> str:
    rname = src_remote.split(":", 1)[0].strip()
    return re.sub(r"[^A-Za-z0-9_-]", "_", rname)[:32]


def read_remote_limits() -> Dict[str, int]:
    if not REMOTE_LIMITS_FILE.exists():
        return {}
    try:
        data = json.loads(REMOTE_LIMITS_FILE.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return {}
        out: Dict[str, int] = {}
        for k, v in data.items():
            ks = str(k).strip()
            if not REMOTE_KEY_RE.match(ks):
                continue
            try:
                iv = int(v)
            except Exception:
                continue
            if 1 <= iv <= 8:
                out[ks] = iv
        return out
    except Exception:
        return {}


def save_remote_limits(data: Dict[str, int]) -> None:
    clean: Dict[str, int] = {}
    for k, v in data.items():
        ks = str(k).strip()
        if not REMOTE_KEY_RE.match(ks):
            raise ValueError(f"Nieprawidłowa nazwa serwera: {ks}")
        iv = int(v)
        if not (1 <= iv <= 8):
            raise ValueError(f"Limit dla {ks} musi być w zakresie 1–8.")
        clean[ks] = iv
    if REMOTE_LIMITS_FILE.exists():
        backup_file(REMOTE_LIMITS_FILE)
    tmp = REMOTE_LIMITS_FILE.with_suffix(".json.tmp")
    try:
        tmp.write_text(json.dumps(clean, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.chmod(tmp, 0o600)
        os.replace(tmp, REMOTE_LIMITS_FILE)
    except Exception:
        if tmp.exists():
            tmp.unlink()
        raise


def build_settings_page(csrf: str, msg: str = "", err: str = "") -> bytes:
    cfg = read_settings()
    rlimits = read_remote_limits()
    jobs = read_jobs()

    src_counts: Dict[str, int] = {}
    src_order = []
    for j in jobs:
        rk = sanitize_remote_key(j[0])
        if rk:
            if rk not in src_counts:
                src_order.append(rk)
                src_counts[rk] = 0
            src_counts[rk] += 1

    rlimit_rows = ""
    for rk in src_order:
        cnt = src_counts[rk]
        cur_val = rlimits.get(rk, 1)
        word = "zadanie" if cnt == 1 else ("zadania" if 2 <= cnt <= 4 else "zadań")
        rlimit_rows += (
            f'<tr>'
            f'<td><strong>{html.escape(rk)}</strong></td>'
            f'<td class="muted">{cnt} {word} w jobs.conf</td>'
            f'<td style="width:140px;"><input type="number" name="rlimit_{html.escape(rk)}" '
            f'min="1" max="8" value="{cur_val}" required></td>'
            f'</tr>'
        )
    if not rlimit_rows:
        rlimit_rows = '<tr><td colspan="3" class="muted">Brak aktywnych zadań źródłowych w jobs.conf.</td></tr>'

    body = f"""
    <div class="card">
      <div class="label">Limit globalny (settings.conf)</div>
      <p class="muted">Określa łączną maksymalną liczbę równoległych pobrań na serwerze ze wszystkich źródeł razem.</p>
      <form method="post" action="/settings/save">
        <input type="hidden" name="csrf" value="{html.escape(csrf)}">
        <div class="form-grid">
          <div><label class="muted">Maks. równoległych pobrań łącznie (1–8)</label><input type="number" name="MAX_PARALLEL_JOBS" min="1" max="8" value="{html.escape(cfg["MAX_PARALLEL_JOBS"])}" required></div>
        </div>
        <button class="btn" type="submit">Zapisz limit globalny</button>
      </form>
    </div>
    <div class="card">
      <div class="label">Limity per serwer źródłowy (remote_limits.json)</div>
      <p class="muted">Domyślnie dla każdego serwera źródłowego idzie <strong>1</strong> zadanie naraz (bezpieczne dla zewnętrznych FTP). Dla własnego serwera FTP (np. <code>internal_ftp</code>) możesz zwiększyć limit, aby duże pliki nie blokowały mniejszych zadań.</p>
      <form method="post" action="/settings/remote-limits">
        <input type="hidden" name="csrf" value="{html.escape(csrf)}">
        <div class="table-wrap"><table>
          <thead><tr><th>Serwer źródłowy (remote)</th><th>Zadania</th><th>Maks. równolegle (1–8)</th></tr></thead>
          <tbody>{rlimit_rows}</tbody>
        </table></div>
        <div style="margin-top:12px;"><button class="btn" type="submit">Zapisz limity serwerów</button></div>
      </form>
    </div>
    """
    return wrap_page("Limity", body, "settings", True, csrf, msg, err, auto_refresh=False)


JOBS_JS_PAYLOAD = """(function(){
  function bindRemoteDirAutocomplete(selName, inpId, listId, statusId) {
    var sel = document.querySelector('select[name="' + selName + '"]');
    var inp = document.getElementById(inpId);
    var list = document.getElementById(listId);
    var status = document.getElementById(statusId);
    if (!sel || !inp || !list) return;
    var reqSeq = 0;

    function setStatus(text) {
      if (status) status.textContent = text;
    }

    function clearList() {
      while (list.firstChild) list.removeChild(list.firstChild);
    }

    function loadDirs(subpath) {
      var remote = (sel.value || '').trim();
      clearList();
      if (!remote) {
        setStatus('');
        return;
      }
      var seq = ++reqSeq;
      var prefix = subpath ? subpath.replace(/\/+$/, '').replace(/^\/+/, '') : '';
      var url = '/api/remote-dirs?remote=' + encodeURIComponent(remote);
      if (prefix) url += '&path=' + encodeURIComponent(prefix);
      setStatus('Ładowanie katalogów…');
      fetch(url, { credentials: 'same-origin' })
        .then(function(r) {
          return r.json().then(function(data) { return { ok: r.ok, data: data }; });
        })
        .then(function(res) {
          if (seq !== reqSeq) return;
          if (!res.ok) {
            setStatus((res.data && res.data.error) || 'Nie udało się pobrać listy katalogów.');
            return;
          }
          var dirs = (res.data && res.data.dirs) || [];
          dirs.forEach(function(d) {
            var opt = document.createElement('option');
            opt.value = prefix ? (prefix + '/' + d) : d;
            list.appendChild(opt);
          });
          setStatus(dirs.length ? ('Podpowiedzi katalogów: ' + dirs.length) : 'Brak podkatalogów.');
        })
        .catch(function() {
          if (seq !== reqSeq) return;
          setStatus('Błąd pobierania listy katalogów.');
        });
    }

    var lastPrefix = '';
    sel.addEventListener('change', function() {
      inp.value = '';
      lastPrefix = '';
      loadDirs('');
    });

    inp.addEventListener('input', function() {
      var val = inp.value || '';
      var slash = val.lastIndexOf('/');
      var prefix = slash >= 0 ? val.slice(0, slash) : '';
      if (prefix !== lastPrefix) {
        lastPrefix = prefix;
        loadDirs(prefix);
      }
    });

    var initVal = inp.value || '';
    var initSlash = initVal.lastIndexOf('/');
    lastPrefix = initSlash >= 0 ? initVal.slice(0, initSlash) : '';
    if (sel.value) loadDirs(lastPrefix);
  }

  bindRemoteDirAutocomplete('src_remote_base', 'src_subpath_input', 'src_subpath_list', 'src_subpath_status');
  bindRemoteDirAutocomplete('dst_remote', 'dest_temp_input', 'dest_temp_list', 'dest_temp_status');
  bindRemoteDirAutocomplete('dst_remote', 'dest_final_input', 'dest_final_list', 'dest_final_status');

  document.querySelectorAll('[data-fill-target]').forEach(function(btn) {
    btn.addEventListener('click', function() {
      var target = btn.getAttribute('data-fill-target');
      var val = btn.getAttribute('data-fill-value') || '';
      var inp = document.querySelector('input[name="' + target + '"]');
      if (inp) {
        inp.value = val;
        inp.focus();
      }
    });
  });

  document.querySelectorAll('[data-del-preset]').forEach(function(btn) {
    btn.addEventListener('click', function(ev) {
      ev.stopPropagation();
      var row = btn.closest('.preset-row');
      var csrf = row ? (row.getAttribute('data-csrf') || '') : '';
      var kind = btn.getAttribute('data-del-preset') || '';
      var val = btn.getAttribute('data-del-value') || '';
      if (!csrf || !kind || !val) return;
      btn.disabled = true;
      var params = new URLSearchParams();
      params.set('csrf', csrf);
      params.set('kind', kind);
      params.set('value', val);
      fetch('/api/presets/delete', {
        method: 'POST',
        credentials: 'same-origin',
        headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
        body: params.toString(),
      })
        .then(function(r) {
          if (r.ok) {
            var chip = btn.closest('.preset-chip');
            if (chip) chip.remove();
          } else {
            btn.disabled = false;
          }
        })
        .catch(function() {
          btn.disabled = false;
        });
    });
  });
})();
""".encode("utf-8")

def seed_history_for_job(src_remote: str, dest_final: str, mask: str, mode: str, exclude: str) -> int:
    """Dopisuje obecne pliki ze źródła do history.log, aby nie były pobierane."""
    remote, subpath = _split_src_remote(src_remote)
    if not REMOTE_NAME_RE.match(remote):
        raise ValueError("Nieprawidłowa nazwa remote źródłowego.")
    if mode not in ALLOWED_MODES:
        raise ValueError("Niedozwolony tryb.")
    cmd = [
        "/usr/bin/sudo", "-n", "/usr/local/libexec/ingest_rclone_lsf",
        remote, subpath, mask, mode, exclude,
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=60, shell=False, check=False)
    if res.returncode != 0:
        raise ValueError(f"Nie udało się pobrać listy plików do pominięcia (rc={res.returncode}).")

    existing_lines = (
        HISTORY_FILE.read_text(encoding="utf-8", errors="replace").splitlines()
        if HISTORY_FILE.exists()
        else []
    )
    existing_set = set(existing_lines)
    added = 0
    for line in res.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        entry = f"{src_remote}|{dest_final}|{line}"
        if entry not in existing_set:
            existing_lines.append(entry)
            existing_set.add(entry)
            added += 1

    if added > 0:
        backup_file(HISTORY_FILE)
        tmp_h = HISTORY_FILE.with_suffix(".log.tmp_seed")
        try:
            tmp_h.write_text("\n".join(existing_lines) + "\n", encoding="utf-8")
            os.chmod(tmp_h, 0o600)
            os.replace(tmp_h, HISTORY_FILE)
        except Exception:
            if tmp_h.exists():
                tmp_h.unlink()
            raise
    return added


def build_remote_delete_confirm_page(name: str, csrf: str) -> bytes:
    remotes = {r["name"]: r for r in get_rclone_remotes()}
    r = remotes.get(name)
    if not r:
        return wrap_page(
            "Błąd",
            '<div class="card"><p>Nie znaleziono takiego połączenia.</p><a class="btn-secondary" href="/remotes">Wróć</a></div>',
            "remotes",
            True,
            csrf,
        )
    rname = html.escape(r["name"])
    used_in = []
    for idx, j in enumerate(read_jobs(), start=1):
        src_base = j[0].split(":", 1)[0].strip()
        if src_base == name or j[1].strip() == name:
            used_in.append(f"<li>Zadanie #{idx}: <code>{html.escape(j[0])}</code> &rarr; <code>{html.escape(j[1])}:{html.escape(j[3])}</code></li>")
    warn_html = ""
    if used_in:
        warn_html = (
            '<div class="flash err-box" style="margin:14px 0;">'
            '<strong>Uwaga: to połączenie jest używane w jobs.conf:</strong>'
            '<ul style="margin:8px 0 0 18px;">' + "".join(used_in) + '</ul>'
            '</div>'
        )
    body = f"""
    <div class="card" style="max-width:560px;margin:32px auto;">
      <div class="label" style="color:#f87171;">Potwierdzenie usunięcia połączenia</div>
      <p>Czy na pewno chcesz usunąć połączenie rclone <strong>{rname}</strong> ({html.escape(r["type"].upper())}, {html.escape(r["host"])})?</p>
      {warn_html}
      <form method="post" action="/remotes/delete" style="margin-top:16px;">
        <input type="hidden" name="csrf" value="{html.escape(csrf)}">
        <input type="hidden" name="name" value="{rname}">
        <label style="display:flex;align-items:center;gap:8px;cursor:pointer;margin-bottom:14px;font-size:13px;">
          <input type="checkbox" name="confirm_delete" value="1" required style="width:auto;">
          <span>Potwierdzam, że chcę usunąć połączenie <strong>{rname}</strong> (przed zmianą zostanie zapisany backup rclone.conf).</span>
        </label>
        <button class="btn-danger" type="submit">Tak, usuń połączenie</button>
        <a class="btn-secondary" href="/remotes" style="margin-left:8px;">Anuluj</a>
      </form>
    </div>
    """
    return wrap_page("Potwierdzenie usunięcia", body, "remotes", True, csrf, auto_refresh=False)


DEFAULT_PRESETS = {
    "mask": [
        "*.{mxf,MXF}",
        "*.{tar,TAR}",
        "*.{ts,TS}",
        "*.{jpg,JPG}",
        "*.{jpg,JPG,xml,XML}",
        "*.{jpg,JPG,xlsx,XLSX}",
    ],
    "exclude": ["t_4k/**", "temp/**", "*.tmp"],
}


def read_presets() -> Dict[str, List[str]]:
    if not PRESETS_FILE.exists():
        return {"mask": list(DEFAULT_PRESETS["mask"]), "exclude": list(DEFAULT_PRESETS["exclude"])}
    try:
        data = json.loads(PRESETS_FILE.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("Invalid presets format")
        out: Dict[str, List[str]] = {}
        for k in ("mask", "exclude"):
            raw = data.get(k, DEFAULT_PRESETS[k])
            if isinstance(raw, list):
                out[k] = [str(x).strip() for x in raw if str(x).strip()][:50]
            else:
                out[k] = list(DEFAULT_PRESETS[k])
        return out
    except Exception:
        return {"mask": list(DEFAULT_PRESETS["mask"]), "exclude": list(DEFAULT_PRESETS["exclude"])}


def save_presets(data: Dict[str, List[str]]) -> None:
    tmp = PRESETS_FILE.with_suffix(".json.tmp")
    try:
        tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.chmod(tmp, 0o600)
        os.replace(tmp, PRESETS_FILE)
    except Exception:
        if tmp.exists():
            tmp.unlink()
        raise


def add_preset(kind: str, value: str) -> None:
    if kind not in ("mask", "exclude"):
        return
    val = value.strip()
    if not val or len(val) > 128 or any(ch in val for ch in ("|", "\r", "\n", "\x00")):
        return
    data = read_presets()
    items = data.setdefault(kind, [])
    if val not in items:
        items.append(val)
        if len(items) > 50:
            del items[:-50]
        save_presets(data)


def remove_preset(kind: str, value: str) -> bool:
    if kind not in ("mask", "exclude"):
        return False
    val = value.strip()
    data = read_presets()
    items = data.get(kind, [])
    new_items = [x for x in items if x != val]
    if len(new_items) == len(items):
        return False
    data[kind] = new_items
    save_presets(data)
    return True


def render_preset_row(kind: str, items: List[str], csrf: str, include_clear: bool = False) -> str:
    csrf_esc = html.escape(csrf)
    chips = []
    for item in items:
        v = html.escape(item, quote=True)
        chips.append(
            f'<span class="preset-chip">'
            f'<button type="button" class="preset-btn" data-fill-target="{kind}" data-fill-value="{v}">{html.escape(item)}</button>'
            f'<button type="button" class="preset-x" data-del-preset="{kind}" data-del-value="{v}" title="Usuń z listy" aria-label="Usuń {v}">&times;</button>'
            f'</span>'
        )
    if include_clear:
        chips.append(
            f'<button type="button" class="preset-btn preset-clear" data-fill-target="{kind}" data-fill-value="">Wyczyść</button>'
        )
    return f'<div class="preset-row" data-csrf="{csrf_esc}">' + "".join(chips) + '</div>'


ALLOWED_PAUSE_MINUTES = (0, 15, 30, 60, 180, 720, 1440)


def make_job_key(j: List[str]) -> str:
    return "|".join(j[:5])


def read_pauses() -> Dict[str, Dict[str, object]]:
    if not PAUSES_FILE.exists():
        return {}
    try:
        data = json.loads(PAUSES_FILE.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save_pauses(data: Dict[str, Dict[str, object]]) -> None:
    tmp = PAUSES_FILE.with_suffix(".json.tmp")
    try:
        tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.chmod(tmp, 0o600)
        os.replace(tmp, PAUSES_FILE)
    except Exception:
        if tmp.exists():
            tmp.unlink()
        raise


def get_pause_label(j: List[str], pauses: Optional[Dict[str, Dict[str, object]]] = None) -> str:
    data = pauses if pauses is not None else read_pauses()
    entry = data.get(make_job_key(j))
    if not isinstance(entry, dict):
        return ""
    try:
        until = int(entry.get("until", -1))
    except Exception:
        return ""
    now = int(time.time())
    if until == 0:
        return "do wznowienia"
    if until > now:
        return "do " + datetime.fromtimestamp(until).strftime("%d.%m %H:%M")
    return ""


def set_job_pause(j: List[str], minutes: int) -> None:
    data = read_pauses()
    key = make_job_key(j)
    until = 0 if minutes == 0 else int(time.time()) + minutes * 60
    data[key] = {"until": until}
    save_pauses(data)


def clear_job_pause(j: List[str]) -> None:
    data = read_pauses()
    key = make_job_key(j)
    if key in data:
        data.pop(key, None)
        save_pauses(data)


RETRY_QUEUE_FILE = BASE_DIR / "retry_queue.json"
RETRY_STATE_LOCK = "/tmp/ingest_vod_state.lock"


def read_retry_queue() -> dict:
    if not RETRY_QUEUE_FILE.exists():
        return {}
    try:
        data = json.loads(RETRY_QUEUE_FILE.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def reset_retry_item(item_key: str) -> bool:
    import fcntl
    import time

    with open(RETRY_STATE_LOCK, "a+") as lf:
        fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
        data = read_retry_queue()
        if item_key not in data or not isinstance(data[item_key], dict):
            return False
        data[item_key]["next_retry_ts"] = 0
        data[item_key]["status"] = "retrying"
        data[item_key]["attempts"] = 0
        tmp = RETRY_QUEUE_FILE.with_suffix(".json.tmp_ui")
        try:
            tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            os.chmod(tmp, 0o600)
            os.replace(tmp, RETRY_QUEUE_FILE)
        except Exception:
            if tmp.exists():
                tmp.unlink()
            raise
    return True


def dismiss_retry_item(item_key: str) -> bool:
    import fcntl

    with open(RETRY_STATE_LOCK, "a+") as lf:
        fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
        data = read_retry_queue()
        if item_key not in data:
            return False
        del data[item_key]
        tmp = RETRY_QUEUE_FILE.with_suffix(".json.tmp_ui")
        try:
            tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            os.chmod(tmp, 0o600)
            os.replace(tmp, RETRY_QUEUE_FILE)
        except Exception:
            if tmp.exists():
                tmp.unlink()
            raise
    return True


def render_retry_table_html(csrf: str) -> tuple:
    import time
    from datetime import datetime as _dt

    rq = read_retry_queue()
    if not rq:
        return '<p class="muted" style="font-size:12px;margin:0 0 10px 0;">Kolejka ponowień jest pusta.</p>', 0

    now = int(time.time())
    items = sorted(
        rq.items(),
        key=lambda kv: int(kv[1].get("last_error_ts", 0)) if isinstance(kv[1], dict) else 0,
        reverse=True,
    )
    rows = []
    csrf_esc = html.escape(csrf, quote=True)
    for key, info in items:
        if not isinstance(info, dict):
            continue
        last_ts = int(info.get("last_error_ts", 0))
        ts_str = _dt.fromtimestamp(last_ts).strftime("%Y-%m-%d %H:%M:%S") if last_ts > 0 else "—"
        title = str(info.get("title") or "").strip()
        src_r = str(info.get("src_remote") or "").strip()
        dst_r = str(info.get("dst_remote") or "").strip()
        dest_f = str(info.get("dest_final") or "").strip()
        fname = str(info.get("file") or "").strip()
        reason = str(info.get("reason") or "Nieznany błąd").strip()
        if reason.startswith("{") and '"msg":' in reason:
            try:
                parsed_r = json.loads(reason)
                reason = str(parsed_r.get("msg") or reason)
            except Exception:
                pass
        if len(reason) > 160:
            reason = reason[:157] + "…"

        attempts = int(info.get("attempts", 0))
        max_att = int(info.get("max_attempts", 6))
        status = str(info.get("status") or "retrying")
        next_ts = int(info.get("next_retry_ts", 0))

        if status == "requires_attention":
            attempt_html = f'<span class="badge" style="background:#991b1b;color:#fff;">WYMAGA UWAGI ({attempts}/{max_att})</span>'
        elif next_ts > now:
            mins = max(1, (next_ts - now + 59) // 60)
            attempt_html = f'<span class="badge" style="background:#92400e;color:#fde68a;">Próba {attempts}/{max_att}</span><div class="muted" style="font-size:11px;margin-top:2px;">za ~{mins} min</div>'
        else:
            attempt_html = f'<span class="badge" style="background:#1e3a8a;color:#bfdbfe;">Gotowe ({attempts}/{max_att})</span>'

        route = f"{src_r} → {dst_r}:{dest_f}"
        if title:
            job_html = f'<strong>{html.escape(title)}</strong><div class="muted" style="font-size:11px;">{html.escape(route)}</div>'
        else:
            job_html = html.escape(route)
        key_esc = html.escape(key, quote=True)

        rows.append(
            '<tr>'
            f'<td style="white-space:nowrap;font-size:12px;">{html.escape(ts_str)}</td>'
            f'<td>{job_html}</td>'
            f'<td style="word-break:break-all;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12px;">{html.escape(fname)}</td>'
            f'<td style="font-size:12px;color:#fca5a5;">{html.escape(reason)}</td>'
            f'<td style="white-space:nowrap;">{attempt_html}</td>'
            '<td style="white-space:nowrap;">'
            '<form method="post" action="/errors/retry" style="display:inline;margin-right:4px;">'
            f'<input type="hidden" name="csrf" value="{csrf_esc}">'
            f'<input type="hidden" name="item_key" value="{key_esc}">'
            '<button class="btn" type="submit" style="padding:4px 9px;font-size:12px;">Ponów</button>'
            '</form>'
            '<form method="post" action="/errors/dismiss" style="display:inline;">'
            f'<input type="hidden" name="csrf" value="{csrf_esc}">'
            f'<input type="hidden" name="item_key" value="{key_esc}">'
            '<button class="btn-secondary" type="submit" style="padding:4px 8px;font-size:12px;" title="Usuń z kolejki ponowień">&times;</button>'
            '</form>'
            '</td>'
            '</tr>'
        )

    table = (
        '<div style="overflow-x:auto;margin-bottom:12px;">'
        '<table>'
        '<thead><tr><th>Czas</th><th>Zadanie / połączenie</th><th>Plik</th><th>Powód</th><th>Próba / następna</th><th>Akcja</th></tr></thead>'
        f'<tbody>{"".join(rows)}</tbody>'
        '</table>'
        '</div>'
    )
    return table, len(rows)


PENDING_STABILITY_FILE = BASE_DIR / "pending_stability.json"


def render_pending_stability_html() -> str:
    from datetime import datetime as _dt

    if not PENDING_STABILITY_FILE.exists():
        return '<p class="muted" style="font-size:12px;margin:0 0 10px 0;">Brak plików oczekujących na stabilizację rozmiaru.</p>'
    try:
        data = json.loads(PENDING_STABILITY_FILE.read_text(encoding="utf-8"))
        if not isinstance(data, dict) or not data:
            return '<p class="muted" style="font-size:12px;margin:0 0 10px 0;">Brak plików oczekujących na stabilizację rozmiaru.</p>'
    except Exception:
        return '<p class="muted" style="font-size:12px;margin:0 0 10px 0;">Nie udało się odczytać pending_stability.json.</p>'

    rows = []
    for key, info in sorted(data.items()):
        if not isinstance(info, dict):
            continue
        parts = key.split("|", 2)
        src_r = parts[0] if len(parts) > 0 else ""
        dest_f = parts[1] if len(parts) > 1 else ""
        fname = parts[2] if len(parts) > 2 else key
        size_raw = str(info.get("size") or "")
        if size_raw.isdigit():
            sz_val = int(size_raw)
            if sz_val >= 1024 * 1024:
                size_str = f"{sz_val / (1024 * 1024):.1f} MB"
            elif sz_val >= 1024:
                size_str = f"{sz_val / 1024:.1f} KB"
            else:
                size_str = f"{sz_val} B"
        else:
            size_str = size_raw or "—"
        seen_ts = int(info.get("seen_ts", 0))
        seen_str = _dt.fromtimestamp(seen_ts).strftime("%Y-%m-%d %H:%M:%S") if seen_ts > 0 else "—"
        rows.append(
            f'<tr>'
            f'<td style="white-space:nowrap;font-size:12px;">{html.escape(seen_str)}</td>'
            f'<td style="font-size:12px;">{html.escape(src_r)} → {html.escape(dest_f)}</td>'
            f'<td style="word-break:break-all;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12px;">{html.escape(fname)}</td>'
            f'<td style="white-space:nowrap;font-size:12px;">{html.escape(size_str)}</td>'
            f'</tr>'
        )
    return (
        '<div style="overflow-x:auto;margin-bottom:12px;">'
        '<table>'
        '<thead><tr><th>Wykryto</th><th>Źródło → cel</th><th>Plik</th><th>Rozmiar (1. skan)</th></tr></thead>'
        f'<tbody>{"".join(rows)}</tbody>'
        '</table>'
        '</div>'
    )


def _humanize_err_msg(msg: str) -> str:
    low = msg.lower()
    if "sizes differ" in low:
        return "Plik zmieniał się w trakcie transferu (niezgodny rozmiar źródło/cel)."
    if "no route to host" in low:
        return "Brak trasy do hosta lub blokada sieci lokalnej."
    if "connection refused" in low:
        return "Serwer odrzucił połączenie."
    if "i/o timeout" in low or "timed out" in low:
        return "Przekroczono czas oczekiwania na odpowiedź serwera."
    if "permission denied" in low or "access is denied" in low:
        return "Brak uprawnień dostępu do pliku lub katalogu."
    if "file not found" in low or "object not found" in low or "no such file" in low:
        return "Nie znaleziono pliku lub katalogu po stronie źródłowej."
    return msg


def _load_history_basenames() -> set:
    names = set()
    if not HISTORY_FILE.exists():
        return names
    try:
        for line in HISTORY_FILE.read_text(encoding="utf-8", errors="replace").splitlines():
            parts = line.split("|")
            if len(parts) >= 3 and parts[2]:
                names.add(parts[2].rsplit("/", 1)[-1].strip())
    except Exception:
        pass
    return names


_ERR_TRANSFER_FILE_RE = re.compile(r"Błąd transferu[^:]*:\s*([^\s]+)")
_OK_LOG_LINE_RE = re.compile(
    r"^\[([0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2})\]\s*"
    r"Zakończono i przeniesiono:\s*(?:\[[^\]]+\]\s*)?([^\s(]+)"
)


def _clean_partial_basename(target: str) -> str:
    base = target.rsplit("/", 1)[-1].strip()
    base = re.sub(r"\.[0-9a-fA-F]{6,12}\.partial$", "", base)
    base = re.sub(r"\.part$", "", base)
    return base


def _load_latest_ok_ts_by_basename(log_path: Path = OUT_LOG) -> Dict[str, str]:
    latest: Dict[str, str] = {}
    if not log_path.exists():
        return latest
    try:
        for raw in log_path.read_text(encoding="utf-8", errors="replace").splitlines():
            m = _OK_LOG_LINE_RE.match(raw.strip())
            if not m:
                continue
            ts_val, fname = m.group(1), m.group(2).rsplit("/", 1)[-1].strip()
            if fname and (fname not in latest or ts_val > latest[fname]):
                latest[fname] = ts_val
    except Exception:
        return latest
    return latest


def _load_retry_status_by_basename() -> Dict[str, str]:
    status_map: Dict[str, str] = {}
    try:
        rq = read_retry_queue()
    except Exception:
        return status_map
    for item in rq.values():
        if not isinstance(item, dict):
            continue
        fname = str(item.get("file") or "").rsplit("/", 1)[-1].strip()
        if not fname:
            continue
        st = str(item.get("status") or "retrying")
        if status_map.get(fname) != "requires_attention":
            status_map[fname] = st
    return status_map


def _extract_err_meta(raw_line: str) -> Tuple[str, str]:
    line = raw_line.strip()
    if not line:
        return ("", "")
    ts_str = ""
    target = ""
    if line.startswith("{") and line.endswith("}"):
        try:
            obj = json.loads(line)
            t_raw = str(obj.get("time") or "")
            ts_str = t_raw[:19].replace("T", " ") if len(t_raw) >= 19 else ""
            target = str(obj.get("object") or "")
        except Exception:
            return ("", "")
    else:
        m = re.match(r"^\[([0-9\-:\s]{16,19})\]\s*[A-ZĄĆĘŁŃÓŚŹŻa-ząćęłńóśźż_]+:\s*(.*)$", line)
        body = m.group(2).strip() if m else line
        if m:
            ts_str = m.group(1).strip()
        m_file = re.search(r"pliku\s+(\S+)", body)
        if m_file:
            target = m_file.group(1)
        else:
            m_tr = _ERR_TRANSFER_FILE_RE.search(body)
            if m_tr:
                target = m_tr.group(1)
    if not target:
        return (ts_str, "")
    return (ts_str, _clean_partial_basename(target))


def _is_error_resolved_after(base_clean: str, err_ts: str, retry_map: Dict[str, str], ok_ts_map: Dict[str, str]) -> bool:
    if not base_clean or base_clean in retry_map:
        return False
    ok_ts = ok_ts_map.get(base_clean, "")
    if not ok_ts:
        return False
    if err_ts and len(err_ts) == 19:
        return ok_ts >= err_ts
    return True


def _filter_unresolved_err_lines(err_lines: List[str]) -> List[str]:
    if not err_lines:
        return []
    retry_map = _load_retry_status_by_basename()
    ok_ts_map = _load_latest_ok_ts_by_basename()
    unresolved: List[str] = []
    for raw in err_lines:
        s = raw.strip()
        if not s:
            continue
        if s.startswith("{") and s.endswith("}"):
            try:
                obj = json.loads(s)
                if "Attempt 1/1 failed with" in str(obj.get("msg") or ""):
                    continue
            except Exception:
                pass
        err_ts, base = _extract_err_meta(s)
        if _is_error_resolved_after(base, err_ts, retry_map, ok_ts_map):
            continue
        unresolved.append(raw)
    return unresolved


def render_errors_table_html(err_lines: List[str], logged_in: bool = False, csrf: str = "") -> str:
    if not err_lines:
        return ""
    retry_map = _load_retry_status_by_basename()
    ok_ts_map = _load_latest_ok_ts_by_basename()
    rows = []
    seen = set()
    for raw in err_lines:
        line = raw.strip()
        if not line or line in seen:
            continue
        seen.add(line)

        ts_str = "—"
        level = "BŁĄD"
        target = "—"
        detail = line

        if line.startswith("{") and line.endswith("}"):
            try:
                obj = json.loads(line)
                t_raw = str(obj.get("time") or "")
                ts_str = t_raw[:19].replace("T", " ") if len(t_raw) >= 19 else (t_raw or "—")
                lvl_raw = str(obj.get("level") or "error").lower()
                level = "OSTRZ." if lvl_raw in ("warn", "warning") else "RCLONE"
                msg_raw = str(obj.get("msg") or line)
                if "Attempt 1/1 failed with" in msg_raw:
                    continue
                detail = _humanize_err_msg(msg_raw)
                obj_name = str(obj.get("object") or "")
                if obj_name:
                    target = obj_name
            except Exception:
                detail = _humanize_err_msg(line)
        else:
            m = re.match(r"^\[([0-9\-:\s]{16,19})\]\s*([A-ZĄĆĘŁŃÓŚŹŻa-ząćęłńóśźż_]+):\s*(.*)$", line)
            if m:
                ts_str = m.group(1).strip()
                level = m.group(2).strip().upper()
                body = m.group(3).strip()
                m_file = re.search(r"pliku\s+(\S+)", body)
                if m_file:
                    target = m_file.group(1)
                else:
                    m_tr = _ERR_TRANSFER_FILE_RE.search(body)
                    if m_tr:
                        target = m_tr.group(1)
                detail = _humanize_err_msg(body)

        if level in ("BŁĄD", "ERROR", "RCLONE"):
            lvl_badge = '<span class="badge" style="background:#7f1d1d;color:#fecaca;">' + html.escape(level) + '</span>'
        else:
            lvl_badge = '<span class="badge" style="background:#78350f;color:#fde68a;">' + html.escape(level) + '</span>'

        base_clean = _clean_partial_basename(target) if target != "—" else ""
        retry_btn = ""
        if base_clean and logged_in and csrf:
            retry_btn = (
                ' <form method="post" action="/retry-error" style="display:inline;margin-left:6px;">'
                '<input type="hidden" name="csrf" value="' + html.escape(csrf) + '">'
                '<input type="hidden" name="file" value="' + html.escape(base_clean) + '">'
                '<button class="btn-secondary" type="submit" style="padding:2px 8px;font-size:11px;">Ponów</button>'
                '</form>'
            )

        if not base_clean:
            file_state = '<span class="muted">—</span>'
        elif base_clean in retry_map:
            if retry_map[base_clean] == "requires_attention":
                file_state = '<span class="badge" style="background:#7f1d1d;color:#fecaca;">WYMAGA UWAGI</span>' + retry_btn
            else:
                file_state = '<span class="badge" style="background:#1e3a8a;color:#bfdbfe;">W KOLEJCE PONOWIEŃ</span>' + retry_btn
        elif _is_error_resolved_after(base_clean, ts_str if ts_str != "—" else "", retry_map, ok_ts_map):
            file_state = '<span class="badge" style="background:#14532d;color:#86efac;">POBRANY PÓŹNIEJ</span>'
        else:
            file_state = '<span class="badge" style="background:#78350f;color:#fde68a;">NIEPOBRANY PO BŁĘDZIE</span>' + retry_btn

        ts_short = ts_str[5:] if len(ts_str) == 19 else ts_str
        rows.append(
            "<tr>"
            '<td style="white-space:nowrap;font-size:12px;">' + html.escape(ts_short) + "</td>"
            "<td>" + lvl_badge + "</td>"
            '<td style="word-break:break-all;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12px;color:#fbbf24;">' + html.escape(target) + "</td>"
            '<td style="white-space:nowrap;">' + file_state + "</td>"
            '<td style="font-size:12px;">' + html.escape(detail) + "</td>"
            "</tr>"
        )

    if not rows:
        return '<p class="muted" style="font-size:12px;margin:0;">Brak błędów do wyświetlenia.</p>'

    return (
        '<div style="overflow-x:auto;">'
        '<table>'
        '<thead><tr><th>Czas</th><th>Poziom</th><th>Plik / cel</th><th>Stan pliku</th><th>Opis błędu</th></tr></thead>'
        '<tbody>' + "".join(rows) + '</tbody>'
        '</table>'
        '</div>'
    )


def _extract_err_basename(raw_line: str) -> str:
    return _extract_err_meta(raw_line)[1]


def clean_resolved_errors() -> int:
    if not ERR_LOG.exists():
        return 0
    retry_map = _load_retry_status_by_basename()
    ok_ts_map = _load_latest_ok_ts_by_basename()
    size = ERR_LOG.stat().st_size
    offset = 0
    if ERR_OFFSET_FILE.exists():
        try:
            offset = int(ERR_OFFSET_FILE.read_text(encoding="utf-8").strip() or "0")
        except ValueError:
            offset = 0
    if offset > size:
        offset = 0
    if offset == size:
        return 0

    with ERR_LOG.open("rb") as f:
        f.seek(offset)
        unread_text = f.read().decode("utf-8", errors="replace")

    kept = []
    removed = 0
    for line in unread_text.splitlines():
        s = line.strip()
        if not s:
            continue
        err_ts, base = _extract_err_meta(s)
        if _is_error_resolved_after(base, err_ts, retry_map, ok_ts_map):
            removed += 1
            continue
        kept.append(s)

    if removed > 0:
        tmp_err = ERR_LOG.with_suffix(".err.tmp_clean")
        try:
            payload = ("\n".join(kept) + "\n") if kept else ""
            tmp_err.write_text(payload, encoding="utf-8")
            os.chmod(tmp_err, 0o600)
            os.replace(tmp_err, ERR_LOG)
        except Exception:
            if tmp_err.exists():
                tmp_err.unlink()
            raise
        ERR_OFFSET_FILE.write_text("0", encoding="utf-8")
    return removed


def reset_retry_for_basename(target_name: str) -> int:
    rq_path = BASE_DIR / "retry_queue.json"
    if not rq_path.exists():
        return 0
    clean = target_name.rsplit("/", 1)[-1].strip()
    clean = re.sub(r"\.[0-9a-fA-F]{6,12}\.partial$", "", clean)
    clean = re.sub(r"\.part$", "", clean)
    if not clean:
        return 0
    try:
        data = json.loads(rq_path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return 0
    except Exception:
        return 0

    changed = 0
    for key, info in data.items():
        if not isinstance(info, dict):
            continue
        k_base = key.split("|")[-1].rsplit("/", 1)[-1].strip()
        if k_base == clean:
            info["next_try_ts"] = 0
            changed += 1

    if changed > 0:
        tmp_rq = rq_path.with_suffix(".json.tmp_retry")
        try:
            tmp_rq.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            os.chmod(tmp_rq, 0o600)
            os.replace(tmp_rq, rq_path)
        except Exception:
            if tmp_rq.exists():
                tmp_rq.unlink()
            raise
    return changed


class DashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args) -> None:
        return

    def _is_local(self) -> bool:
        return self.client_address[0] in ("127.0.0.1", "::1", "::ffff:127.0.0.1")

    def _security_headers(self) -> None:
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'self'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'",
        )

    def _send_html(self, body: bytes, status: int = 200, set_cookie: str = "") -> None:
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self._security_headers()
        if set_cookie:
            self.send_header("Set-Cookie", set_cookie)
        self.end_headers()
        self.wfile.write(body)

    def _redirect(self, location: str, set_cookie: str = "") -> None:
        self.send_response(303)
        self.send_header("Location", location)
        self._security_headers()
        if set_cookie:
            self.send_header("Set-Cookie", set_cookie)
        self.end_headers()

    def _session(self) -> Tuple[Optional[str], Optional[Dict[str, object]]]:
        cleanup_sessions()
        raw_cookie = self.headers.get("Cookie", "")
        c = cookies.SimpleCookie()
        try:
            c.load(raw_cookie)
        except Exception:
            return None, None
        morsel = c.get("ingest_sid")
        if not morsel:
            return None, None
        sid = morsel.value
        sess = SESSIONS.get(sid)
        if not sess:
            return None, None
        return sid, sess

    def _read_form(self) -> Optional[Dict[str, str]]:
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            return None
        if length < 0 or length > MAX_BODY_BYTES:
            return None
        raw = self.rfile.read(length).decode("utf-8", errors="replace")
        parsed = parse_qs(raw, keep_blank_values=True)
        return {k: v[0] for k, v in parsed.items()}

    def _check_csrf(self, sess: Dict[str, object], form: Dict[str, str]) -> bool:
        expected = str(sess.get("csrf", ""))
        supplied = form.get("csrf", "")
        return bool(expected) and hmac.compare_digest(expected, supplied)

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        qs = parse_qs(parsed.query)
        msg = qs.get("msg", [""])[0][:200]
        err = qs.get("err", [""])[0][:200]
        _, sess = self._session()
        logged_in = sess is not None
        csrf = str(sess["csrf"]) if sess else ""

        if parsed.path in ("/", "/index.html"):
            self._send_html(build_status_page(logged_in, csrf, msg, err, log_q=(qs.get("q", [""])[0] if "qs" in locals() else parse_qs(parsed.query).get("q", [""])[0]).strip()[:128], log_job=(qs.get("job", [""])[0] if "qs" in locals() else parse_qs(parsed.query).get("job", [""])[0]).strip()[:80], log_page=(int((qs.get("page", ["1"])[0] if "qs" in locals() else parse_qs(parsed.query).get("page", ["1"])[0]) or "1") if (qs.get("page", ["1"])[0] if "qs" in locals() else parse_qs(parsed.query).get("page", ["1"])[0]).isdigit() else 1)))
            return
        if parsed.path == "/login":
            if logged_in:
                self._redirect("/")
                return
            self._send_html(build_login_page(err))
            return
        if parsed.path == "/jobs/edit":
            if not logged_in:
                self._redirect("/login?err=" + quote("Zaloguj się, aby edytować zadania."))
                return
            try:
                idx = int(qs.get("index", ["-1"])[0])
            except ValueError:
                self._redirect("/jobs?err=" + quote("Nieprawidłowy indeks zadania."))
                return
            self._send_html(build_job_edit_page(idx, csrf, msg, err))
            return
        if parsed.path == "/settings":
            if not logged_in:
                self._redirect("/login?err=" + quote("Zaloguj się, aby zmieniać limity."))
                return
            self._send_html(build_settings_page(csrf, msg, err))
            return
        if parsed.path == "/status.js":
            js = STATUS_JS_PAYLOAD
            self.send_response(200)
            self.send_header("Content-Type", "application/javascript; charset=utf-8")
            self.send_header("Content-Length", str(len(js)))
            self.send_header("Cache-Control", "no-store")
            self._security_headers()
            self.end_headers()
            self.wfile.write(js)
            return
        if parsed.path == "/jobs.js":
            if not logged_in:
                self.send_response(401)
                self._security_headers()
                self.end_headers()
                return
            js = JOBS_JS_PAYLOAD
            self.send_response(200)
            self.send_header("Content-Type", "application/javascript; charset=utf-8")
            self.send_header("Content-Length", str(len(js)))
            self._security_headers()
            self.end_headers()
            self.wfile.write(js)
            return
        if parsed.path == "/api/remote-dirs":
            def _send_json(payload, code=200):
                body_b = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body_b)))
                self._security_headers()
                self.end_headers()
                self.wfile.write(body_b)

            if not logged_in:
                _send_json({"error": "Brak autoryzacji."}, 401)
                return
            remote = qs.get("remote", [""])[0].strip()
            subpath = qs.get("path", [""])[0].strip().strip("/")
            if not REMOTE_NAME_RE.match(remote):
                _send_json({"error": "Nieprawidłowa nazwa remote."}, 400)
                return
            known = {r["name"] for r in get_rclone_remotes() if r.get("name")}
            if remote not in known:
                _send_json({"error": "Nieznany remote."}, 404)
                return
            if subpath:
                if len(subpath) > 200 or subpath.startswith("-") or ".." in subpath or "\\" in subpath:
                    _send_json({"error": "Niedozwolona ścieżka."}, 400)
                    return
                if not re.match(r"^[A-Za-z0-9_./ -]+$", subpath):
                    _send_json({"error": "Niedozwolone znaki w ścieżce."}, 400)
                    return
            cmd = ["/usr/bin/sudo", "-n", "/usr/local/libexec/ingest_rclone_test", remote]
            if subpath:
                cmd.append(subpath)
            try:
                res = subprocess.run(cmd, capture_output=True, text=True, timeout=18, shell=False, check=False)
            except Exception:
                _send_json({"error": "Przekroczono czas połączenia."}, 504)
                return
            if res.returncode != 0:
                _send_json({"error": f"Nie udało się wylistować katalogów (rc={res.returncode})."}, 502)
                return
            dirs = []
            for line in res.stdout.splitlines():
                parts = line.strip().split(None, 4)
                if len(parts) == 5:
                    dirs.append(parts[4])
            _send_json({"dirs": sorted(set(dirs))})
            return
        if parsed.path == "/jobs":
            if not logged_in:
                self._redirect("/login?err=" + quote("Zaloguj się, aby edytować zadania."))
                return
            self._send_html(build_jobs_page(csrf, msg, err))
            return
        if parsed.path == "/remotes/confirm-delete":
            if not self._is_local():
                self._send_html(
                    wrap_page(
                        "Dostęp tylko lokalny",
                        '<div class="card"><p>Konfiguracja rclone jest dostępna wyłącznie lokalnie na serwerze.</p><a class="btn-secondary" href="/">Wróć do Statusu</a></div>',
                        "remotes",
                        logged_in,
                        csrf,
                    ),
                    status=403,
                )
                return
            if not logged_in:
                self._redirect("/login?err=" + quote("Zaloguj się, aby zarządzać połączeniami."))
                return
            name = qs.get("name", [""])[0].strip()
            if not REMOTE_NAME_RE.match(name):
                self._redirect("/remotes?err=" + quote("Nieprawidłowa nazwa połączenia."))
                return
            self._send_html(build_remote_delete_confirm_page(name, csrf))
            return
        if parsed.path == "/remotes/edit":
            if not self._is_local():
                self._send_html(
                    wrap_page(
                        "Dostęp tylko lokalny",
                        '<div class="card"><p>Konfiguracja rclone jest dostępna wyłącznie lokalnie na serwerze.</p><a class="btn-secondary" href="/">Wróć do Statusu</a></div>',
                        "remotes",
                        logged_in,
                        csrf,
                    ),
                    status=403,
                )
                return
            if not logged_in:
                self._redirect("/login?err=" + quote("Zaloguj się, aby edytować połączenia."))
                return
            name = qs.get("name", [""])[0].strip()
            if not REMOTE_NAME_RE.match(name):
                self._redirect("/remotes?err=" + quote("Nieprawidłowa nazwa połączenia."))
                return
            self._send_html(build_remote_edit_page(name, csrf, msg, err))
            return
        if parsed.path == "/remotes":
            if not self._is_local():
                info_html = (
                    '<div class="card" style="max-width:540px;margin:48px auto;padding:32px;text-align:center;">'
                    '<svg width="72" height="72" viewBox="0 0 64 64" fill="none" xmlns="http://www.w3.org/2000/svg" '
                    'style="margin-bottom:16px;" aria-hidden="true">'
                    '<rect x="8" y="10" width="48" height="34" rx="5" fill="#1e293b" stroke="#3b82f6" stroke-width="2.5"/>'
                    '<path d="M24 52h16M32 44v8" stroke="#64748b" stroke-width="2.5" stroke-linecap="round"/>'
                    '<rect x="24" y="25" width="16" height="12" rx="2.5" fill="#0f172a" stroke="#60a5fa" stroke-width="2"/>'
                    '<path d="M27.5 25v-3a4.5 4.5 0 0 1 9 0v3" stroke="#60a5fa" stroke-width="2" stroke-linecap="round"/>'
                    '<circle cx="32" cy="31" r="1.5" fill="#60a5fa"/>'
                    '</svg>'
                    '<div class="label" style="margin-bottom:6px;color:#60a5fa;">Ochrona haseł</div>'
                    '<h2 style="margin:0 0 12px 0;font-size:20px;color:#f8fafc;">'
                    'Ta zakładka działa tylko lokalnie</h2>'
                    '<p class="muted" style="line-height:1.6;margin:0 0 14px 0;">'
                    'Ze względów bezpieczeństwa konfiguracja połączeń <strong>rclone</strong> '
                    '(hosty, użytkownicy i hasła) jest zablokowana przy połączeniu przez sieć.</p>'
                    '<p class="muted" style="line-height:1.6;margin:0 0 22px 0;">'
                    'Aby zarządzać połączeniami, otwórz ten adres bezpośrednio na komputerze '
                    '<strong>serwerze lokalnym</strong> (np. przez Udostępnianie ekranu):<br>'
                    '<code style="display:inline-block;margin-top:6px;padding:4px 10px;background:#0b1220;'
                    'border:1px solid #334155;border-radius:6px;color:#e2e8f0;">http://127.0.0.1:8088/remotes</code></p>'
                    '<a class="btn" href="/" style="text-decoration:none;display:inline-block;">Wróć do Statusu</a>'
                    '</div>'
                )
                self._send_html(wrap_page("Dostęp tylko lokalny", info_html, "remotes", logged_in, csrf), status=403)
                return
            if not logged_in:
                self._redirect("/login?err=" + quote("Zaloguj się, aby zarządzać połączeniami."))
                return
            self._send_html(build_remotes_page(csrf, msg, err))
            return
        self.send_response(404)
        self._security_headers()
        self.end_headers()

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        form = self._read_form()
        if form is None:
            self._redirect("/?err=" + quote("Nieprawidłowe żądanie."))
            return

        if parsed.path == "/login":
            ip = self.client_address[0]
            now = time.time()
            fails = [t for t in LOGIN_FAILS.get(ip, []) if now - t < 60]
            LOGIN_FAILS[ip] = fails
            if len(fails) >= 5:
                self._send_html(build_login_page("Zbyt wiele nieudanych prób. Poczekaj minutę."), status=429)
                return
            if not verify_password(form.get("password", "")):
                LOGIN_FAILS.setdefault(ip, []).append(now)
                self._send_html(build_login_page("Nieprawidłowe hasło."), status=401)
                return
            LOGIN_FAILS.pop(ip, None)
            sid, _ = create_session()
            cookie = f"ingest_sid={sid}; HttpOnly; SameSite=Strict; Path=/; Max-Age={SESSION_TTL_SEC}"
            self._redirect("/jobs", set_cookie=cookie)
            return

        sid, sess = self._session()
        if not sess or not self._check_csrf(sess, form):
            self._redirect("/login?err=" + quote("Sesja wygasła lub nieprawidłowy token CSRF."))
            return

        if parsed.path == "/logout":
            if sid:
                SESSIONS.pop(sid, None)
            self._redirect("/", set_cookie="ingest_sid=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0")
            return

        if parsed.path == "/api/presets/delete":
            kind = form.get("kind", "").strip()
            val = form.get("value", "")
            if kind not in ("mask", "exclude") or not val.strip():
                body = json.dumps({"ok": False, "error": "Nieprawidłowe parametry."}).encode("utf-8")
                self.send_response(400)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self._security_headers()
                self.end_headers()
                self.wfile.write(body)
                return
            removed = remove_preset(kind, val)
            body = json.dumps({"ok": True, "removed": removed}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self._security_headers()
            self.end_headers()
            self.wfile.write(body)
            return

        if parsed.path == "/errors/retry":
            item_key = form.get("item_key", "").strip()
            if not item_key or len(item_key) > 512:
                self._redirect("/?err=" + quote("Nieprawidłowy klucz pliku."))
                return
            if reset_retry_item(item_key):
                self._redirect("/?msg=" + quote("Plik ustawiony do ponowienia w najbliższym cyklu."))
            else:
                self._redirect("/?err=" + quote("Nie znaleziono pliku w kolejce ponowień."))
            return

        if parsed.path == "/errors/dismiss":
            item_key = form.get("item_key", "").strip()
            if not item_key or len(item_key) > 512:
                self._redirect("/?err=" + quote("Nieprawidłowy klucz pliku."))
                return
            if dismiss_retry_item(item_key):
                self._redirect("/?msg=" + quote("Usunięto wpis z kolejki ponowień."))
            else:
                self._redirect("/?err=" + quote("Nie znaleziono pliku w kolejce ponowień."))
            return

        if parsed.path == "/retry-error":
            target_file = form.get("file", "").strip()[:255]
            cnt = reset_retry_for_basename(target_file)
            if cnt > 0:
                note = "Zresetowano oczekiwanie w kolejce ponowień dla: " + target_file
            else:
                note = "Plik nie jest w kolejce ponowień — zostanie sprawdzony w następnym cyklu: " + (target_file or "—")
            self._redirect("/?msg=" + quote(note))
            return

        if parsed.path == "/clear-resolved-errors":
            removed = clean_resolved_errors()
            self._redirect("/?msg=" + quote(f"Usunięto rozwiązane błędy: {removed}"))
            return

        if parsed.path == "/clear-errors":
            size = ERR_LOG.stat().st_size if ERR_LOG.exists() else 0
            ERR_OFFSET_FILE.write_text(str(size), encoding="utf-8")
            self._redirect("/?msg=" + quote("Wyczyszczono widok błędów."))
            return

        if parsed.path == "/settings/save":
            try:
                raw = form.get("MAX_PARALLEL_JOBS", "").strip()
                if not INT_RE.match(raw) or not (1 <= int(raw) <= 8):
                    raise ValueError("Nieprawidłowa wartość dla MAX_PARALLEL_JOBS (zakres 1–8).")
                new_cfg = dict(DEFAULT_SETTINGS)
                new_cfg["MAX_PARALLEL_JOBS"] = raw
                save_settings(new_cfg)
                self._redirect("/settings?msg=" + quote("Zapisano limit równoległych pobrań."))
            except Exception as e:
                self._redirect("/settings?err=" + quote(str(e)))
            return

        if parsed.path == "/settings/remote-limits":
            try:
                allowed_remotes = {sanitize_remote_key(j[0]) for j in read_jobs() if sanitize_remote_key(j[0])}
                updated = read_remote_limits()
                changed = 0
                for key, raw_val in form.items():
                    if not key.startswith("rlimit_"):
                        continue
                    rk = key[len("rlimit_"):].strip()
                    if not REMOTE_KEY_RE.match(rk) or rk not in allowed_remotes:
                        raise ValueError(f"Niedozwolony serwer źródłowy: {rk}")
                    vstr = raw_val.strip()
                    if not INT_RE.match(vstr) or not (1 <= int(vstr) <= 8):
                        raise ValueError(f"Nieprawidłowy limit dla {rk} (zakres 1–8).")
                    updated[rk] = int(vstr)
                    changed += 1
                if changed == 0:
                    raise ValueError("Brak danych limitów do zapisania.")
                save_remote_limits(updated)
                self._redirect("/settings?msg=" + quote("Zapisano limity per serwer źródłowy."))
            except Exception as e:
                self._redirect("/settings?err=" + quote(str(e)))
            return

        if parsed.path == "/jobs/add":
            try:
                mode = form.get("mode", "flat")
                if mode not in ALLOWED_MODES:
                    raise ValueError("Niedozwolony tryb.")
                known_remotes = {r["name"] for r in get_rclone_remotes() if r.get("name")}
                src_val = _build_src_remote(form.get("src_remote_base", ""), form.get("src_subpath", ""), known_remotes)
                dst_val = _validate_dst_remote(form.get("dst_remote", ""), known_remotes)
                row = [
                    src_val,
                    dst_val,
                    clean_field(form.get("dest_temp", "")),
                    clean_field(form.get("dest_final", "")),
                    clean_field(form.get("mask", "")),
                    mode,
                    clean_field(form.get("exclude", "")),
                    clean_title(form.get("title", "")),
                    "1" if form.get("require_stability") == "1" else "0",
                ]
                if not all(row[:5]):
                    raise ValueError("Pola 1–5 są wymagane.")
                jobs = read_jobs()
                jobs.append(row)
                save_jobs(jobs)
                add_preset("mask", row[4])
                if row[6]:
                    add_preset("exclude", row[6])
                note = "Dodano zadanie do jobs.conf."
                if form.get("sync_scope") == "from_now":
                    seeded = seed_history_for_job(row[0], row[3], row[4], row[5], row[6])
                    note += f" (pominięto {seeded} obecnych plików)"
                self._redirect("/jobs?msg=" + quote(note))
            except Exception as e:
                self._redirect("/jobs?err=" + quote(str(e)))
            return

        if parsed.path == "/jobs/update":
            try:
                idx = int(form.get("index", "-1"))
                jobs = read_jobs()
                if idx < 0 or idx >= len(jobs):
                    raise ValueError("Nieprawidłowy indeks zadania.")
                old_row = jobs[idx]
                mode = form.get("mode", "flat")
                if mode not in ALLOWED_MODES:
                    raise ValueError("Niedozwolony tryb.")
                known_remotes = {r["name"] for r in get_rclone_remotes() if r.get("name")}
                old_src_base, _ = _split_src_remote(old_row[0])
                src_val = _build_src_remote(form.get("src_remote_base", ""), form.get("src_subpath", ""), known_remotes, allowed_existing=old_src_base)
                dst_val = _validate_dst_remote(form.get("dst_remote", ""), known_remotes, allowed_existing=old_row[1])
                new_row = [
                    src_val,
                    dst_val,
                    clean_field(form.get("dest_temp", "")),
                    clean_field(form.get("dest_final", "")),
                    clean_field(form.get("mask", "")),
                    mode,
                    clean_field(form.get("exclude", "")),
                    clean_title(form.get("title", "")),
                    "1" if form.get("require_stability") == "1" else "0",
                ]
                if not all(new_row[:5]):
                    raise ValueError("Pola 1–5 są wymagane.")

                jobs[idx] = new_row
                save_jobs(jobs)
                add_preset("mask", new_row[4])
                if new_row[6]:
                    add_preset("exclude", new_row[6])

                # Opcjonalna aktualizacja history.log przy zmianie katalogu docelowego
                updated_hist = 0
                if form.get("update_history") == "1" and old_row[3] != new_row[3] and HISTORY_FILE.exists():
                    backup_file(HISTORY_FILE)
                    old_prefix = f"{old_row[0]}|{old_row[3]}|"
                    new_prefix = f"{new_row[0]}|{new_row[3]}|"
                    hist_lines = HISTORY_FILE.read_text(encoding="utf-8", errors="replace").splitlines()
                    new_lines = []
                    for line in hist_lines:
                        if line.startswith(old_prefix):
                            new_lines.append(new_prefix + line[len(old_prefix):])
                            updated_hist += 1
                        elif old_row[3] in line and old_row[0] in line:
                            new_lines.append(line.replace(old_row[3], new_row[3], 1))
                            updated_hist += 1
                        else:
                            new_lines.append(line)
                    tmp_h = HISTORY_FILE.with_suffix(".log.tmp")
                    tmp_h.write_text("\n".join(new_lines) + "\n", encoding="utf-8")
                    os.chmod(tmp_h, 0o600)
                    os.replace(tmp_h, HISTORY_FILE)

                label = new_row[7] if len(new_row) > 7 and new_row[7] else new_row[0]
                note = f"Zapisano zmiany dla: {label}"
                if updated_hist:
                    note += f" (zaktualizowano {updated_hist} wpisów w history.log)"
                if form.get("sync_scope") == "from_now":
                    seeded = seed_history_for_job(new_row[0], new_row[3], new_row[4], new_row[5], new_row[6])
                    note += f" (pominięto {seeded} obecnych plików)"
                self._redirect("/jobs?msg=" + quote(note))
            except Exception as e:
                self._redirect("/jobs?err=" + quote(str(e)))
            return

        if parsed.path == "/jobs/pause":
            try:
                idx = int(form.get("index", "-1"))
                minutes = int(form.get("minutes", "60"))
                if minutes not in ALLOWED_PAUSE_MINUTES:
                    raise ValueError("Niedozwolony czas pauzy.")
                jobs = read_jobs()
                if idx < 0 or idx >= len(jobs):
                    raise ValueError("Nieprawidłowy indeks zadania.")
                set_job_pause(jobs[idx], minutes)
                note = f"Wstrzymano zadanie: {jobs[idx][0]} (do ręcznego wznowienia)" if minutes == 0 else f"Wstrzymano zadanie: {jobs[idx][0]} na {minutes} min."
                self._redirect("/jobs?msg=" + quote(note))
            except Exception as e:
                self._redirect("/jobs?err=" + quote(str(e)))
            return

        if parsed.path == "/jobs/resume":
            try:
                idx = int(form.get("index", "-1"))
                jobs = read_jobs()
                if idx < 0 or idx >= len(jobs):
                    raise ValueError("Nieprawidłowy indeks zadania.")
                clear_job_pause(jobs[idx])
                self._redirect("/jobs?msg=" + quote(f"Wznowiono zadanie: {jobs[idx][0]}"))
            except Exception as e:
                self._redirect("/jobs?err=" + quote(str(e)))
            return

        if parsed.path == "/jobs/delete":
            try:
                idx = int(form.get("index", "-1"))
                jobs = read_jobs()
                if idx < 0 or idx >= len(jobs):
                    raise ValueError("Nieprawidłowy indeks zadania.")
                removed = jobs.pop(idx)
                save_jobs(jobs)
                self._redirect("/jobs?msg=" + quote(f"Usunięto zadanie: {removed[0]}"))
            except Exception as e:
                self._redirect("/jobs?err=" + quote(str(e)))
            return

        if parsed.path == "/remotes/save":
            try:
                name = form.get("name", "").strip()
                rtype = form.get("type", "").strip().lower()
                host = clean_field(form.get("host", ""), 128)
                port = form.get("port", "").strip()
                user = clean_field(form.get("user", ""), 128)
                password = form.get("pass", "")
                concurrency = form.get("concurrency", "").strip()
                if not REMOTE_NAME_RE.match(name):
                    raise ValueError("Nazwa może zawierać tylko litery, cyfry, _ i - (1–32 znaki).")
                if rtype not in ALLOWED_REMOTE_TYPES:
                    raise ValueError("Niedozwolony typ połączenia.")
                if not host:
                    raise ValueError("Host jest wymagany.")
                if port and (not PORT_RE.match(port) or not (1 <= int(port) <= 65535)):
                    raise ValueError("Nieprawidłowy port (1–65535).")
                if concurrency and (not INT_RE.match(concurrency) or not (1 <= int(concurrency) <= 32)):
                    raise ValueError("Nieprawidłowe concurrency (1–32).")

                conf = get_rclone_conf_path()
                if conf and conf.exists():
                    backup_file(conf)

                existing = {r["name"] for r in get_rclone_remotes()}
                cmd_type = "update" if name in existing else "create"
                args = [RCLONE_BIN, "config", cmd_type, name]
                if cmd_type == "create":
                    args.append(rtype)
                args.extend(["host", host])
                if port:
                    args.extend(["port", port])
                if user:
                    args.extend(["user", user])
                if password:
                    args.extend(["pass", password])
                if concurrency:
                    args.extend(["concurrency", concurrency])

                res = subprocess.run(args, capture_output=True, text=True, timeout=15, shell=False, check=False)
                if res.returncode != 0:
                    raise ValueError("Nie udało się zapisać połączenia w rclone.")
                self._redirect("/remotes?msg=" + quote(f"Zapisano połączenie: {name}"))
            except Exception as e:
                self._redirect("/remotes?err=" + quote(str(e)))
            return

        if parsed.path == "/remotes/delete":
            name = form.get("name", "").strip()
            if form.get("confirm_delete") != "1":
                self._redirect("/remotes/confirm-delete?name=" + quote(name))
                return
            if not REMOTE_NAME_RE.match(name):
                self._redirect("/remotes?err=" + quote("Nieprawidłowa nazwa połączenia."))
                return
            conf = get_rclone_conf_path()
            if conf and conf.exists():
                backup_file(conf)
            res = subprocess.run(
                [RCLONE_BIN, "config", "delete", name],
                capture_output=True,
                text=True,
                timeout=10,
                shell=False,
                check=False,
            )
            if res.returncode != 0:
                self._redirect("/remotes?err=" + quote("Nie udało się usunąć połączenia."))
                return
            self._redirect("/remotes?msg=" + quote(f"Usunięto połączenie: {name}"))
            return

        if parsed.path == "/remotes/test":
            name = form.get("name", "").strip()
            if not REMOTE_NAME_RE.match(name):
                self._redirect("/remotes?err=" + quote("Nieprawidłowa nazwa połączenia."))
                return
            res = subprocess.run(
                ["/usr/bin/sudo", "-n", "/usr/local/libexec/ingest_rclone_test", name],
                capture_output=True,
                text=True,
                timeout=20,
                shell=False,
                check=False,
            )
            if res.returncode == 0:
                self._redirect("/remotes?msg=" + quote(f"Połączenie OK: {name}"))
            else:
                detail = " ".join((res.stderr or res.stdout or "").split())[:160]
                print(f"[remotes/test] name={name} rc={res.returncode} detail={detail}", flush=True)
                msg_err = f"Błąd połączenia z {name} (rc={res.returncode}): {detail}" if detail else f"Błąd połączenia z {name} (rc={res.returncode}, brak komunikatu)."
                self._redirect("/remotes?err=" + quote(msg_err))
            return

        self.send_response(404)
        self._security_headers()
        self.end_headers()


def main() -> None:
    server = ThreadingHTTPServer((HOST, PORT), DashboardHandler)
    print(f"Ingest VOD Dashboard listening on http://{HOST}:{PORT}")
    server.serve_forever()


if __name__ == "__main__":
    main()
