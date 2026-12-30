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

  local fname fsize fmtime dst_name src_path entry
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
    if grep -Fqx "$entry" "$HISTORY_FILE"; then
      continue
    fi

    local title_prefix=""
    [[ -n "$title" ]] && title_prefix="[${title}] "
    log_info "Start transferu: ${title_prefix}$fname (${src_remote} -> ${dst_remote}:${dest_final}/${dst_name}, tryb: ${mode}, limiter: ${LIMITER_ENABLED})"
    : > "$progress_log"
    if ! "$RCLONE_BIN" copyto "$src_path" "${dst_remote}:${dest_temp}/${dst_name}" \
      "${limit_opts[@]}" --multi-thread-streams 0 --timeout 45s --contimeout 20s --retries 1 --low-level-retries 1 \
      --stats 2s --stats-log-level NOTICE --use-json-log --log-file "$progress_log" 2>>"$ERR_LOG"; then
      grep '"level":"error"' "$progress_log" >> "$ERR_LOG" 2>/dev/null || true
      : > "$progress_log"
      "$RCLONE_BIN" deletefile "${dst_remote}:${dest_temp}/${dst_name}" 2>/dev/null || true
      alert_fail "Przerwano transfer pliku $fname do ${dst_remote}:${dest_temp} (usunięto niekompletny plik)."
      return 1
    fi
    : > "$progress_log"

  local active_settle="$SETTLE_DELAY"
  if [[ "$fsize" =~ ^[0-9]+$ ]] && (( fsize < SMALL_FILE_BYTES )); then
    active_settle="$SETTLE_DELAY_SMALL"
  fi
  if (( active_settle > 0 )); then
    sleep "$active_settle"
  fi

    if ! "$RCLONE_BIN" moveto "${dst_remote}:${dest_temp}/${dst_name}" "${dst_remote}:${dest_final}/${dst_name}" 2>>"$ERR_LOG"; then
      alert_fail "Błąd przenoszenia (moveto) pliku $dst_name z ${dest_temp} do ${dest_final} na ${dst_remote}."
      return 1
    fi

    printf '%s\n' "$entry" >> "$HISTORY_FILE"
    log_info "Zakończono i przeniesiono: ${title_prefix}$dst_name (${src_remote} -> ${dst_remote}:${dest_final})"
  done < <("$RCLONE_BIN" lsf "$src_remote" "${lsf_opts[@]}" 2>>"$ERR_LOG")
}

mkdir -p "$BASE_DIR"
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

while IFS='|' read -r src_remote dst_remote dest_temp dest_final mask mode exclude title; do
  [[ -z "$src_remote" || "$src_remote" == \#* ]] && continue
  job_key="${src_remote}|${dst_remote}|${dest_temp}|${dest_final}|${mask}"
  if is_job_paused "$job_key"; then
    continue
  fi
  remote_key="$(get_remote_key "$src_remote")"
  if [[ -z "${REMOTE_LIMIT_MAP[$remote_key]:-}" ]]; then
    REMOTE_LIMIT_MAP[$remote_key]="$(get_remote_limit "$remote_key")"
  fi
  PENDING_JOBS+=("${src_remote}|${dst_remote}|${dest_temp}|${dest_final}|${mask}|${mode:-flat}|${exclude:-}|${title:-}")
done < "$JOBS_FILE"

while (( ${#PENDING_JOBS[@]} > 0 )); do
  launched=0
  NEXT_PENDING=()

  for job_line in "${PENDING_JOBS[@]}"; do
    IFS='|' read -r src_remote dst_remote dest_temp dest_final mask mode exclude title <<< "$job_line"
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
      process_job "$src_remote" "$dst_remote" "$dest_temp" "$dest_final" "$mask" "${mode:-flat}" "${exclude:-}" "$progress_log" "${title:-}" || true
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
