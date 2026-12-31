#!/bin/zsh
set -u

export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"
RCLONE_BIN="/usr/local/bin/rclone"

BASE_DIR="$HOME/ingest_vod"
JOBS_FILE="$BASE_DIR/jobs.conf"
SETTINGS_FILE="$BASE_DIR/settings.conf"
REMOTE_LIMITS_FILE="$BASE_DIR/remote_limits.json"
PAUSES_FILE="$BASE_DIR/job_pauses.json"
HISTORY_FILE="$BASE_DIR/history.log"
ERR_LOG="$BASE_DIR/ingest.err"
OUT_LOG="$BASE_DIR/ingest.log"
STABILITY_FILE="$BASE_DIR/pending_stability.json"
RETRY_FILE="$BASE_DIR/retry_queue.json"
STATE_LOCK="/tmp/ingest_vod_state.lock"
SETTLE_DELAY=10
SETTLE_DELAY_SMALL=3
SMALL_FILE_BYTES=104857600  # 100 MB

# Domyślne ustawienia (nadpisywane przez settings.conf)
MAX_PARALLEL_JOBS=2
LIMITER_ENABLED=1
TPSLIMIT=1
TPSLIMIT_BURST=1
TRANSFERS=1
CHECKERS=1

is_job_paused() {
  [[ -f "$PAUSES_FILE" ]] || return 1
  local key="$1"
  python3 - "$PAUSES_FILE" "$key" <<'PYEOF'
import json, sys, time
path, key = sys.argv[1], sys.argv[2]
try:
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, dict):
        sys.exit(1)
    entry = data.get(key)
    if not isinstance(entry, dict):
        sys.exit(1)
    until = int(entry.get("until", -1))
    if until == 0 or until > int(time.time()):
        sys.exit(0)
    sys.exit(1)
except Exception:
    sys.exit(1)
PYEOF
}

load_settings() {
  [[ -f "$SETTINGS_FILE" ]] || return 0
  local key val
  while IFS='=' read -r key val; do
    key="${key// /}"
    val="${val// /}"
    [[ -z "$key" || "$key" == \#* ]] && continue
    [[ "$val" =~ '^[0-9]+$' ]] || continue
    case "$key" in
      MAX_PARALLEL_JOBS) (( val >= 1 )) && MAX_PARALLEL_JOBS="$val" ;;
      LIMITER_ENABLED)   (( val == 0 || val == 1 )) && LIMITER_ENABLED="$val" ;;
      TPSLIMIT)          (( val >= 1 )) && TPSLIMIT="$val" ;;
      TPSLIMIT_BURST)    (( val >= 1 )) && TPSLIMIT_BURST="$val" ;;
      TRANSFERS)         (( val >= 1 )) && TRANSFERS="$val" ;;
      CHECKERS)          (( val >= 1 )) && CHECKERS="$val" ;;
    esac
  done < "$SETTINGS_FILE"
}

alert_fail() {
  local msg="$1"
  local ts
  ts="$(date '+%Y-%m-%d %H:%M:%S')"
  printf '[%s] BŁĄD: %s\n' "$ts" "$msg" | tee -a "$ERR_LOG" >&2
  logger -t "ingest_vod" "BŁĄD: $msg" 2>/dev/null || true
  osascript -e "display notification \"${msg//\"/\\\"}\" with title \"Ingest VOD — BŁĄD\"" 2>/dev/null || true
}

log_info() {
  printf '[%s] %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$1" >> "$OUT_LOG"
}

get_remote_key() {
  local src="$1"
  local rname="${src%%:*}"
  printf '%s' "${rname//[^a-zA-Z0-9_-]/_}"
}

get_remote_limit() {
  local rkey="$1"
  [[ -f "$REMOTE_LIMITS_FILE" ]] || { printf '1'; return 0; }
  /usr/bin/python3 - "$REMOTE_LIMITS_FILE" "$rkey" <<'PYEOF' 2>/dev/null || printf '1'
import json, sys
try:
    with open(sys.argv[1], "r", encoding="utf-8") as f:
        data = json.load(f)
    val = int(data.get(sys.argv[2], 1)) if isinstance(data, dict) else 1
    print(val if 1 <= val <= 8 else 1, end="")
except Exception:
    print(1, end="")
PYEOF
}

state_cmd() {
  local py_src
  IFS= read -r -d '' py_src <<'PYEOF' || true
import fcntl
import json
import os
import sys
import time
from pathlib import Path

stab_path = Path(sys.argv[1])
retry_path = Path(sys.argv[2])
lock_path = Path(sys.argv[3])
cmd = sys.argv[4]

BACKOFF_MIN = [5, 10, 15, 30, 45, 60]

def load_json(path: Path) -> dict:
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}

def save_json(path: Path, data: dict) -> None:
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.chmod(tmp, 0o600)
    if os.geteuid() == 0:
        try:
            pst = path.parent.stat(); os.chown(tmp, pst.st_uid, pst.st_gid)
        except Exception:
            pass
    os.replace(tmp, path)

lock_path.parent.mkdir(parents=True, exist_ok=True)
with open(lock_path, "a+") as lf:
    fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
    now = int(time.time())

    if cmd == "check_retry":
        key = sys.argv[5]
        rq = load_json(retry_path)
        item = rq.get(key)
        if not isinstance(item, dict):
            print("READY")
        elif item.get("status") == "requires_attention":
            print("HOLD")
        elif int(item.get("next_retry_ts", 0)) > now:
            print("WAIT")
        else:
            print("READY")

    elif cmd == "check_stability":
        key, fsize, fmtime = sys.argv[5], sys.argv[6], sys.argv[7]
        st = load_json(stab_path)
        prev = st.get(key)
        if isinstance(prev, dict) and str(prev.get("size")) == fsize and str(prev.get("mtime")) == fmtime:
            print("STABLE")
        else:
            st[key] = {"size": fsize, "mtime": fmtime, "seen_ts": now}
            save_json(stab_path, st)
            print("PENDING")

    elif cmd == "clear_item":
        key = sys.argv[5]
        st = load_json(stab_path)
        if key in st:
            del st[key]
            save_json(stab_path, st)
        rq = load_json(retry_path)
        if key in rq:
            del rq[key]
            save_json(retry_path, rq)

    elif cmd == "record_fail":
        key, src_remote, dst_remote, dest_final, fname, title, reason = sys.argv[5:12]
        rq = load_json(retry_path)
        prev = rq.get(key, {}) if isinstance(rq.get(key), dict) else {}
        attempts = int(prev.get("attempts", 0)) + 1
        if attempts <= len(BACKOFF_MIN):
            delay_min = BACKOFF_MIN[attempts - 1]
            status = "retrying"
            next_ts = now + delay_min * 60
        else:
            delay_min = 0
            status = "requires_attention"
            next_ts = 0
        rq[key] = {
            "src_remote": src_remote,
            "dst_remote": dst_remote,
            "dest_final": dest_final,
            "file": fname,
            "title": title,
            "reason": reason[:300],
            "attempts": attempts,
            "max_attempts": len(BACKOFF_MIN),
            "delay_min": delay_min,
            "status": status,
            "last_error_ts": now,
            "next_retry_ts": next_ts,
        }
        save_json(retry_path, rq)
        # Usuń ze stability, żeby przy ponowieniu znów zweryfikować stabilność pliku
        st = load_json(stab_path)
        if key in st:
            del st[key]
            save_json(stab_path, st)
        print(f"{attempts}|{delay_min}|{status}")

    elif cmd == "prune_job":
        prefix = sys.argv[5]
        seen = set(line.strip() for line in sys.stdin if line.strip())
        st = load_json(stab_path)
        changed = False
        for k in list(st.keys()):
            if k.startswith(prefix) and k not in seen:
                del st[k]
                changed = True
        if changed:
            save_json(stab_path, st)
PYEOF
  /usr/bin/python3 -c "$py_src" "$STABILITY_FILE" "$RETRY_FILE" "$STATE_LOCK" "$@"
}

process_job() {
  local src_remote="$1"
  local dst_remote="$2"
  local dest_temp="$3"
  local dest_final="$4"
  local mask="$5"
  local mode="${6:-flat}"
  local exclude="${7:-}"
  local progress_log="$8"
  local title="${9:-}"
  local req_stability="${10:-1}"
  [[ "$req_stability" == "0" ]] || req_stability="1"
  title="$(printf '%s' "$title" | tr -d '\r\n[]')"

  local -a limit_opts
  limit_opts=(--transfers "$TRANSFERS" --checkers "$CHECKERS")
  if (( LIMITER_ENABLED == 1 )); then
    limit_opts+=(--tpslimit "$TPSLIMIT" --tpslimit-burst "$TPSLIMIT_BURST")
  fi

  local -a lsf_opts
  lsf_opts=(--files-only --min-age 5m --format "pst" --separator "|" "${limit_opts[@]}")
  if [[ "$mode" == "recursive" || "$mode" == "flatten" ]]; then
    lsf_opts+=(-R)
  fi
  if [[ -n "$exclude" ]]; then
    lsf_opts+=(--filter "- $exclude")
  fi
  lsf_opts+=(--filter "+ $mask" --filter "- *")

  local fname fsize fmtime dst_name src_path entry item_key part_name
  local retry_state stab_state part_size fail_info f_attempts f_delay f_status
  local job_prefix="${src_remote}|${dest_final}|"
  local -a seen_keys
  seen_keys=()

  while IFS='|' read -r fname fsize fmtime; do
    [[ -z "$fname" ]] && continue

    if [[ "$mode" == "flatten" ]]; then
      dst_name="$(basename "$fname")"
    else
      dst_name="$fname"
    fi

    if [[ "$src_remote" == *: ]]; then
      src_path="${src_remote}${fname}"
    else
      src_path="${src_remote}/${fname}"
    fi

    entry="${src_remote}|${dest_final}|${fname}|${fsize}|${fmtime}"
    item_key="${src_remote}|${dest_final}|${fname}"
    seen_keys+=("$item_key")

    if grep -Fqx "$entry" "$HISTORY_FILE"; then
      state_cmd clear_item "$item_key" >/dev/null 2>&1 || true
      continue
    fi

    # 1. Sprawdź kolejkę ponowień (backoff 5, 10, 15, 30, 45, 60 min)
    retry_state="$(state_cmd check_retry "$item_key" 2>/dev/null || echo READY)"
    if [[ "$retry_state" != "READY" ]]; then
      continue
    fi

    # 2. Sprawdź stabilność (tylko jeśli zadanie ma włączone req_stability=1)
    if [[ "$req_stability" == "1" ]]; then
      stab_state="$(state_cmd check_stability "$item_key" "$fsize" "$fmtime" 2>/dev/null || echo STABLE)"
      if [[ "$stab_state" != "STABLE" ]]; then
        continue
      fi
    fi

    part_name="${dst_name}.part"
    local title_prefix=""
    [[ -n "$title" ]] && title_prefix="[${title}] "
    log_info "Start transferu: ${title_prefix}$fname (${src_remote} -> ${dst_remote}:${dest_final}/${dst_name}, tryb: ${mode}, limiter: ${LIMITER_ENABLED})"
    : > "$progress_log"
    if ! "$RCLONE_BIN" copyto "$src_path" "${dst_remote}:${dest_temp}/${part_name}" \
      "${limit_opts[@]}" --multi-thread-streams 0 --timeout 45s --contimeout 20s --retries 1 --low-level-retries 1 \
      --stats 2s --stats-log-level NOTICE --use-json-log --log-file "$progress_log" 2>>"$ERR_LOG"; then
      local err_reason
      err_reason="$(grep '"level":"error"' "$progress_log" | tail -n 1 | tr -d '\r\n' || true)"
      grep '"level":"error"' "$progress_log" >> "$ERR_LOG" 2>/dev/null || true
      : > "$progress_log"
      "$RCLONE_BIN" deletefile "${dst_remote}:${dest_temp}/${part_name}" 2>/dev/null || true
      [[ -z "$err_reason" ]] && err_reason="Przerwano transfer copyto (plik .part usunięty)."
      fail_info="$(state_cmd record_fail "$item_key" "$src_remote" "$dst_remote" "$dest_final" "$fname" "$title" "$err_reason" 2>/dev/null || echo "1|5|retrying")"
      IFS='|' read -r f_attempts f_delay f_status <<< "$fail_info"
      if [[ "$f_status" == "requires_attention" ]]; then
        alert_fail "Wymaga uwagi (próba ${f_attempts}): $fname -> ${dst_remote}:${dest_final}"
      else
        alert_fail "Błąd transferu (próba ${f_attempts}/6, kolejna za ${f_delay} min): $fname -> ${dst_remote}:${dest_temp}"
      fi
      continue
    fi
    : > "$progress_log"

    # 3. Weryfikacja rozmiaru pobranego pliku .part przed moveto
    part_size="$("$RCLONE_BIN" lsf "${dst_remote}:${dest_temp}/${part_name}" --format "s" 2>/dev/null | head -n 1 | tr -d '[:space:]')"
    if [[ "$fsize" =~ ^[0-9]+$ ]] && [[ -n "$part_size" ]] && [[ "$part_size" != "$fsize" ]]; then
      "$RCLONE_BIN" deletefile "${dst_remote}:${dest_temp}/${part_name}" 2>/dev/null || true
      fail_info="$(state_cmd record_fail "$item_key" "$src_remote" "$dst_remote" "$dest_final" "$fname" "$title" "Niezgodny rozmiar po pobraniu: źródło=${fsize} B, .part=${part_size} B" 2>/dev/null || echo "1|5|retrying")"
      IFS='|' read -r f_attempts f_delay f_status <<< "$fail_info"
      alert_fail "Niezgodny rozmiar .part (próba ${f_attempts}, kolejna za ${f_delay} min): $fname (${part_size} vs ${fsize} B)"
      continue
    fi

    local active_settle="$SETTLE_DELAY"
    if [[ "$fsize" =~ ^[0-9]+$ ]] && (( fsize < SMALL_FILE_BYTES )); then
      active_settle="$SETTLE_DELAY_SMALL"
    fi
    if (( active_settle > 0 )); then
      sleep "$active_settle"
    fi

    if ! "$RCLONE_BIN" moveto "${dst_remote}:${dest_temp}/${part_name}" "${dst_remote}:${dest_final}/${dst_name}" 2>>"$ERR_LOG"; then
      fail_info="$(state_cmd record_fail "$item_key" "$src_remote" "$dst_remote" "$dest_final" "$fname" "$title" "Błąd moveto z ${dest_temp}/${part_name} do ${dest_final}/${dst_name}" 2>/dev/null || echo "1|5|retrying")"
      IFS='|' read -r f_attempts f_delay f_status <<< "$fail_info"
      alert_fail "Błąd moveto (próba ${f_attempts}, kolejna za ${f_delay} min): $dst_name z ${dest_temp} do ${dest_final}"
      continue
    fi

    state_cmd clear_item "$item_key" >/dev/null 2>&1 || true
    printf '%s\n' "$entry" >> "$HISTORY_FILE"
    log_info "Zakończono i przeniesiono: ${title_prefix}$dst_name (${src_remote} -> ${dst_remote}:${dest_final})"
  done < <("$RCLONE_BIN" lsf "$src_remote" "${lsf_opts[@]}" 2>>"$ERR_LOG")

  if (( ${#seen_keys[@]} > 0 )); then
    printf '%s\n' "${seen_keys[@]}" | state_cmd prune_job "$job_prefix" >/dev/null 2>&1 || true
  fi
}

mkdir -p "$BASE_DIR"
(
  umask 077
  ts_tmp="${BASE_DIR}/last_scan.ts.tmp.$$"
  date +%s > "$ts_tmp"
  if (( EUID == 0 )); then
    /usr/bin/python3 -c 'import os,sys; s=os.stat(sys.argv[1]); os.chown(sys.argv[2], s.st_uid, s.st_gid)' "$BASE_DIR" "$ts_tmp" 2>/dev/null || true
  fi
  mv -f "$ts_tmp" "${BASE_DIR}/last_scan.ts"
)
touch "$HISTORY_FILE"
load_settings

if [[ ! -f "$JOBS_FILE" ]]; then
  alert_fail "Brak pliku konfiguracyjnego: ${JOBS_FILE}"
  exit 1
fi

typeset -a PIDS PENDING_JOBS NEXT_PENDING
typeset -A REMOTE_LIMIT_MAP
PIDS=()
PENDING_JOBS=()
REMOTE_LIMIT_MAP=()

while IFS='|' read -r src_remote dst_remote dest_temp dest_final mask mode exclude title req_stability; do
  [[ -z "$src_remote" || "$src_remote" == \#* ]] && continue
  job_key="${src_remote}|${dst_remote}|${dest_temp}|${dest_final}|${mask}"
  if is_job_paused "$job_key"; then
    continue
  fi
  remote_key="$(get_remote_key "$src_remote")"
  if [[ -z "${REMOTE_LIMIT_MAP[$remote_key]:-}" ]]; then
    REMOTE_LIMIT_MAP[$remote_key]="$(get_remote_limit "$remote_key")"
  fi
  PENDING_JOBS+=("${src_remote}|${dst_remote}|${dest_temp}|${dest_final}|${mask}|${mode:-flat}|${exclude:-}|${title:-}|${req_stability:-1}")
done < "$JOBS_FILE"

while (( ${#PENDING_JOBS[@]} > 0 )); do
  launched=0
  NEXT_PENDING=()

  for job_line in "${PENDING_JOBS[@]}"; do
    IFS='|' read -r src_remote dst_remote dest_temp dest_final mask mode exclude title req_stability <<< "$job_line"
    [[ -z "$src_remote" ]] && continue
    job_key="${src_remote}|${dst_remote}|${dest_temp}|${dest_final}|${mask}"
    if is_job_paused "$job_key"; then
      continue
    fi

    job_hash="$(printf '%s' "$job_key" | /usr/bin/shasum -a 256 | awk '{print substr($1,1,16)}')"
    job_lock="/tmp/ingest_vod_job_${job_hash}.lock"
    if [[ -d "$job_lock" ]]; then
      continue
    fi

    remote_key="$(get_remote_key "$src_remote")"
    r_limit="${REMOTE_LIMIT_MAP[$remote_key]:-1}"

    # Slot per serwer źródłowy (1..r_limit)
    r_lock=""
    r_slot_idx=""
    for (( r=1; r<=r_limit; r++ )); do
      rcand="/tmp/ingest_vod_remote_${remote_key}_${r}.lock"
      if mkdir "$rcand" 2>/dev/null; then
        r_lock="$rcand"
        r_slot_idx="$r"
        break
      fi
    done

    if [[ -z "$r_lock" ]]; then
      NEXT_PENDING+=("$job_line")
      continue
    fi

    # Slot globalny (1..MAX_PARALLEL_JOBS) — brak wolnego = natychmiast zwolnij r_lock (bez deadlocka)
    slot_lock=""
    for (( i=1; i<=MAX_PARALLEL_JOBS; i++ )); do
      candidate="/tmp/ingest_vod_slot_${i}.lock"
      if mkdir "$candidate" 2>/dev/null; then
        slot_lock="$candidate"
        break
      fi
    done

    if [[ -z "$slot_lock" ]]; then
      rmdir "$r_lock" 2>/dev/null || true
      NEXT_PENDING+=("$job_line")
      continue
    fi

    # Atomowa blokada pojedynczego zadania
    if ! mkdir "$job_lock" 2>/dev/null; then
      rmdir "$r_lock" "$slot_lock" 2>/dev/null || true
      continue
    fi

    progress_log="$BASE_DIR/progress_${remote_key}_${r_slot_idx}.log"
    (
      trap 'rmdir "$job_lock" "$r_lock" "$slot_lock" 2>/dev/null; : > "$progress_log" 2>/dev/null' EXIT
      process_job "$src_remote" "$dst_remote" "$dest_temp" "$dest_final" "$mask" "${mode:-flat}" "${exclude:-}" "$progress_log" "${title:-}" "${req_stability:-1}" || true
    ) &
    PIDS+=($!)
    launched=1
  done

  PENDING_JOBS=("${NEXT_PENDING[@]}")
  if (( ${#PENDING_JOBS[@]} > 0 && launched == 0 )); then
    sleep 2
  fi
done

if (( ${#PIDS[@]} > 0 )); then
  wait "${PIDS[@]}"
fi

tail -n 5000 "$HISTORY_FILE" > "${HISTORY_FILE}.tmp" && mv "${HISTORY_FILE}.tmp" "$HISTORY_FILE"
