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
HISTORY_FILE = BASE_DIR / "history.log"
PROGRESS_LOG = BASE_DIR / "progress.log"
OUT_LOG = BASE_DIR / "ingest.log"
ERR_LOG = BASE_DIR / "ingest.err"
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
JOBS_HEADER = "# Format: zrodlo|dst_remote|katalog_temp|katalog_docelowy|maska|tryb(flat/recursive/flatten)|wyklucz"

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
        while len(parts) < 7:
            parts.append("")
        jobs.append(parts[:7])
    return jobs


def clean_field(val: str, max_len: int = 256) -> str:
    if any(ch in val for ch in ("|", "\r", "\n", "\x00")):
        raise ValueError("Pole zawiera niedozwolony znak (|, enter lub NULL).")
    val = val.strip()
    if len(val) > max_len:
        raise ValueError("Pole jest zbyt długie.")
    return val


def save_jobs(jobs: List[List[str]]) -> None:
    lines = [JOBS_HEADER]
    for j in jobs:
        lines.append("|".join(j[:7]))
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
    return any(tmp.glob("ingest_vod_remote_*.lock")) or any(tmp.glob("ingest_vod_slot_*.lock"))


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
    .wrap {{ max-width:1120px; margin:0 auto; }}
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
    .bar {{ background:#1f2937; border-radius:8px; height:12px; overflow:hidden; margin:8px 0; }}
    .fill {{ background:linear-gradient(90deg, #2563eb, #22c55e); height:100%; }}
    table {{ width:100%; border-collapse:collapse; font-size:13px; }}
    th, td {{ text-align:left; padding:8px; border-bottom:1px solid #1f2937; vertical-align:top; }}
    th {{ color:#94a3b8; font-weight:600; }}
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
    @media (max-width:800px) {{ .grid, .form-grid {{ grid-template-columns:1fr; }} }}
  </style>
</head>
<body>
  <div class="wrap">
    <h1>Ingest VOD — Dashboard</h1>
    <div class="sub">Ostatnia aktualizacja: {now_str}</div>
    {nav_html(active_tab, logged_in, csrf)}
    {flash}
    {body_html}
  </div>
</body>
</html>"""
    return page.encode("utf-8")


def build_status_page(logged_in: bool, csrf: str, msg: str, err: str) -> bytes:
    locked = has_active_locks()
    active_cmds = get_active_transfers()
    progresses = read_all_progress() if active_cmds else []
    cfg = read_settings()
    jobs = read_jobs()
    history_count = count_lines(HISTORY_FILE)
    log_lines = list(reversed(read_tail(OUT_LOG, 25)))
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
        status_badge = '<span class="badge running">SKANOWANIE / PRZENOSZENIE</span>'
        status_detail = "Skrypt sprawdza FTP lub wykonuje moveto."
    else:
        status_badge = '<span class="badge idle">OCZEKUJE (CYKL CO 5 MIN)</span>'
        status_detail = (
            f'Brak aktywnego transferu. Limit równoległy: {html.escape(cfg["MAX_PARALLEL_JOBS"])} · '
            f'Limiter TPS: {lim_state} ({html.escape(cfg["TPSLIMIT"])}/{html.escape(cfg["TPSLIMIT_BURST"])})'
        )

    jobs_rows = "".join(
        f"<tr><td>{html.escape(j[0])}</td><td>{html.escape(j[1] + ':' + j[3])}</td>"
        f"<td>{html.escape(j[4])}</td><td>{html.escape(j[5])}</td></tr>"
        for j in jobs
    ) or '<tr><td colspan="4">Brak aktywnych zadań w jobs.conf</td></tr>'

    log_html = "\n".join(html.escape(l) for l in log_lines) or "(brak wpisów)"
    err_html = "\n".join(html.escape(l) for l in err_lines)
    err_box_class = "card err-card" if err_lines else "card"
    clear_btn = ""
    if err_lines and logged_in:
        clear_btn = (
            f'<form method="post" action="/clear-errors" style="display:inline;">'
            f'<input type="hidden" name="csrf" value="{html.escape(csrf)}">'
            f'<button class="btn-secondary" type="submit">Wyczyść błędy</button></form>'
        )
    elif err_lines:
        clear_btn = '<a class="btn-secondary" href="/login">Zaloguj, aby wyczyścić</a>'

    err_content = (
        f'<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">'
        f'<span style="color:#f87171;font-size:12px;">Nowe wpisy błędów</span>{clear_btn}</div>'
        f"<pre>{err_html}</pre>"
        if err_lines
        else '<p class="ok">Brak nowych błędów w ingest.err</p>'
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
      <table><thead><tr><th>Źródło</th><th>Katalog docelowy</th><th>Maska</th><th>Tryb</th></tr></thead>
      <tbody>{jobs_rows}</tbody></table>
    </div>
    <div class="card"><div class="label">Ostatnie zdarzenia (ingest.log)</div><pre>{log_html}</pre></div>
    <div class="{err_box_class}"><div class="label">Błędy (ingest.err)</div>{err_content}</div>
    """
    return wrap_page("Status", body, "status", logged_in, csrf, msg, err, auto_refresh=True)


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


def build_jobs_page(csrf: str, msg: str = "", err: str = "") -> bytes:
    jobs = read_jobs()
    rows = ""
    for idx, j in enumerate(jobs):
        rows += f"""
        <tr>
          <td>{html.escape(j[0])}</td>
          <td>{html.escape(j[1])}</td>
          <td>{html.escape(j[2])}</td>
          <td>{html.escape(j[3])}</td>
          <td>{html.escape(j[4])}</td>
          <td>{html.escape(j[5])}</td>
          <td>{html.escape(j[6])}</td>
          <td style="white-space:nowrap;">
            <a class="btn-secondary" href="/jobs/edit?index={idx}" style="margin-right:4px;">Edytuj</a>
            <form method="post" action="/jobs/delete" style="display:inline;">
              <input type="hidden" name="csrf" value="{html.escape(csrf)}">
              <input type="hidden" name="index" value="{idx}">
              <button class="btn-danger" type="submit">Usuń</button>
            </form>
          </td>
        </tr>"""
    if not rows:
        rows = '<tr><td colspan="8">Brak zadań.</td></tr>'

    mode_opts = "".join(f'<option value="{m}">{m}</option>' for m in ALLOWED_MODES)
    body = f"""
    <div class="card">
      <div class="label">Istniejące zadania (jobs.conf)</div>
      <p class="muted">Uwaga: zmiana katalogu docelowego w jobs.conf wymaga zaktualizowania wpisów w history.log, inaczej starsze pliki zostaną pobrane ponownie.</p>
      <table>
        <thead><tr><th>Źródło</th><th>dst_remote</th><th>Katalog temp</th><th>Katalog docelowy</th><th>Maska</th><th>Tryb</th><th>Wyklucz</th><th>Akcja</th></tr></thead>
        <tbody>{rows}</tbody>
      </table>
    </div>
    <div class="card">
      <div class="label">Dodaj nowe zadanie</div>
      <form method="post" action="/jobs/add">
        <input type="hidden" name="csrf" value="{html.escape(csrf)}">
        <div class="form-grid">
          <div><label class="muted">Źródło (np. src_ftp:)</label><input name="src_remote" required></div>
          <div><label class="muted">dst_remote (np. dst_remote)</label><input name="dst_remote" required></div>
          <div><label class="muted">Katalog temp</label><input name="dest_temp" required></div>
          <div><label class="muted">Katalog docelowy</label><input name="dest_final" required></div>
          <div><label class="muted">Maska (np. *.{{tar,TAR}})</label><input name="mask" required></div>
          <div><label class="muted">Tryb</label><select name="mode">{mode_opts}</select></div>
          <div><label class="muted">Wyklucz (opcjonalnie, np. t_4k/**)</label><input name="exclude"></div>
        </div>
        <button class="btn" type="submit">Dodaj zadanie</button>
      </form>
    </div>
    """
    return wrap_page("Zadania", body, "jobs", True, csrf, msg, err, auto_refresh=False)


def build_job_edit_page(index: int, csrf: str, msg: str = "", err: str = "") -> bytes:
    jobs = read_jobs()
    if index < 0 or index >= len(jobs):
        return wrap_page("Błąd", '<div class="card"><p>Nieprawidłowy indeks zadania.</p><a class="btn-secondary" href="/jobs">Wróć</a></div>', "jobs", True, csrf)
    j = jobs[index]
    mode_opts = "".join(
        f'<option value="{m}" {"selected" if j[5] == m else ""}>{m}</option>'
        for m in ALLOWED_MODES
    )
    body = f"""
    <div class="card">
      <div class="label">Edycja zadania #{index + 1}</div>
      <form method="post" action="/jobs/update">
        <input type="hidden" name="csrf" value="{html.escape(csrf)}">
        <input type="hidden" name="index" value="{index}">
        <div class="form-grid">
          <div><label class="muted">Źródło (np. src_ftp:)</label><input name="src_remote" value="{html.escape(j[0])}" required></div>
          <div><label class="muted">dst_remote (np. dst_remote)</label><input name="dst_remote" value="{html.escape(j[1])}" required></div>
          <div><label class="muted">Katalog temp</label><input name="dest_temp" value="{html.escape(j[2])}" required></div>
          <div><label class="muted">Katalog docelowy</label><input name="dest_final" value="{html.escape(j[3])}" required></div>
          <div><label class="muted">Maska</label><input name="mask" value="{html.escape(j[4])}" required></div>
          <div><label class="muted">Tryb</label><select name="mode">{mode_opts}</select></div>
          <div><label class="muted">Wyklucz (opcjonalnie)</label><input name="exclude" value="{html.escape(j[6])}"></div>
        </div>
        <div style="margin:12px 0;">
          <label style="display:flex;align-items:center;gap:8px;cursor:pointer;font-size:13px;">
            <input type="checkbox" name="update_history" value="1" checked style="width:auto;">
            <span>Zaktualizuj też wpisy w <code>history.log</code> (jeśli zmienił się katalog docelowy — zapobiega ponownemu pobraniu starych plików)</span>
          </label>
        </div>
        <button class="btn" type="submit">Zapisz zmiany</button>
        <a class="btn-secondary" href="/jobs" style="margin-left:8px;">Anuluj</a>
      </form>
    </div>
    """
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
            <form method="post" action="/remotes/delete" style="display:inline;">
              <input type="hidden" name="csrf" value="{html.escape(csrf)}">
              <input type="hidden" name="name" value="{rname}">
              <button class="btn-danger" type="submit">Usuń</button>
            </form>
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



def build_settings_page(csrf: str, msg: str = "", err: str = "") -> bytes:
    cfg = read_settings()
    body = f"""
    <div class="card">
      <div class="label">Limity równoległości (settings.conf)</div>
      <p class="muted">Z jednego serwera źródłowego (remote) idzie zawsze maksymalnie 1 zadanie. Poniższy limit określa, ile zadań z <strong>różnych</strong> serwerów źródłowych może działać jednocześnie.</p>
      <form method="post" action="/settings/save">
        <input type="hidden" name="csrf" value="{html.escape(csrf)}">
        <div class="form-grid">
          <div><label class="muted">Maks. równoległych pobrań z różnych serwerów (1–8)</label><input type="number" name="MAX_PARALLEL_JOBS" min="1" max="8" value="{html.escape(cfg["MAX_PARALLEL_JOBS"])}" required></div>
        </div>
        <button class="btn" type="submit">Zapisz limit</button>
      </form>
    </div>
    """
    return wrap_page("Limity", body, "settings", True, csrf, msg, err, auto_refresh=False)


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
            self._send_html(build_status_page(logged_in, csrf, msg, err))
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
        if parsed.path == "/jobs":
            if not logged_in:
                self._redirect("/login?err=" + quote("Zaloguj się, aby edytować zadania."))
                return
            self._send_html(build_jobs_page(csrf, msg, err))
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

        if parsed.path == "/jobs/add":
            try:
                mode = form.get("mode", "flat")
                if mode not in ALLOWED_MODES:
                    raise ValueError("Niedozwolony tryb.")
                row = [
                    clean_field(form.get("src_remote", "")),
                    clean_field(form.get("dst_remote", "")),
                    clean_field(form.get("dest_temp", "")),
                    clean_field(form.get("dest_final", "")),
                    clean_field(form.get("mask", "")),
                    mode,
                    clean_field(form.get("exclude", "")),
                ]
                if not all(row[:5]):
                    raise ValueError("Pola 1–5 są wymagane.")
                jobs = read_jobs()
                jobs.append(row)
                save_jobs(jobs)
                self._redirect("/jobs?msg=" + quote("Dodano zadanie do jobs.conf."))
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
                new_row = [
                    clean_field(form.get("src_remote", "")),
                    clean_field(form.get("dst_remote", "")),
                    clean_field(form.get("dest_temp", "")),
                    clean_field(form.get("dest_final", "")),
                    clean_field(form.get("mask", "")),
                    mode,
                    clean_field(form.get("exclude", "")),
                ]
                if not all(new_row[:5]):
                    raise ValueError("Pola 1–5 są wymagane.")

                jobs[idx] = new_row
                save_jobs(jobs)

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

                note = f"Zapisano zmiany dla: {new_row[0]}"
                if updated_hist:
                    note += f" (zaktualizowano {updated_hist} wpisów w history.log)"
                self._redirect("/jobs?msg=" + quote(note))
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
                [RCLONE_BIN, "lsd", f"{name}:", "--contimeout", "10s", "--timeout", "15s"],
                capture_output=True,
                text=True,
                timeout=20,
                shell=False,
                check=False,
            )
            if res.returncode == 0:
                self._redirect("/remotes?msg=" + quote(f"Połączenie OK: {name}"))
            else:
                self._redirect("/remotes?err=" + quote(f"Błąd połączenia z {name} (sprawdź host/port/poświadczenia)."))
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
