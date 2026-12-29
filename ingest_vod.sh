#!/bin/zsh
set -u

export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"
RCLONE_BIN="/usr/local/bin/rclone"

BASE_DIR="$HOME/ingest_vod"
JOBS_FILE="$BASE_DIR/jobs.conf"
SETTINGS_FILE="$BASE_DIR/settings.conf"
PAUSES_FILE="$BASE_DIR/job_pauses.json"
HISTORY_FILE="$BASE_DIR/history.log"
ERR_LOG="$BASE_DIR/ingest.err"
OUT_LOG="$BASE_DIR/ingest.log"
SETTLE_DELAY=30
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

process_job() {
  local src_remote="$1"
  local dst_remote="$2"
  local dest_temp="$3"
  local dest_final="$4"
  local mask="$5"
  local mode="${6:-flat}"
  local exclude="${7:-}"
  local progress_log="$8"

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

    log_info "Start transferu: $fname (${src_remote} -> ${dst_remote}:${dest_final}/${dst_name}, tryb: ${mode}, limiter: ${LIMITER_ENABLED})"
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
    log_info "Zakończono i przeniesiono: $dst_name"
  done < <("$RCLONE_BIN" lsf "$src_remote" "${lsf_opts[@]}" 2>>"$ERR_LOG")
}

mkdir -p "$BASE_DIR"
touch "$HISTORY_FILE"
load_settings

if [[ ! -f "$JOBS_FILE" ]]; then
  alert_fail "Brak pliku konfiguracyjnego: ${JOBS_FILE}"
  exit 1
fi

typeset -a PIDS REMOTE_KEYS
typeset -A REMOTE_JOBS
PIDS=()
REMOTE_KEYS=()
REMOTE_JOBS=()

while IFS='|' read -r src_remote dst_remote dest_temp dest_final mask mode exclude; do
  [[ -z "$src_remote" || "$src_remote" == \#* ]] && continue
  job_key="${src_remote}|${dst_remote}|${dest_temp}|${dest_final}|${mask}"
  if is_job_paused "$job_key"; then
    continue
  fi
  remote_key="$(get_remote_key "$src_remote")"
  if [[ -z "${REMOTE_JOBS[$remote_key]:-}" ]]; then
    REMOTE_KEYS+=("$remote_key")
    REMOTE_JOBS[$remote_key]="${src_remote}|${dst_remote}|${dest_temp}|${dest_final}|${mask}|${mode:-flat}|${exclude:-}"
  else
    REMOTE_JOBS[$remote_key]+=$'\n'"${src_remote}|${dst_remote}|${dest_temp}|${dest_final}|${mask}|${mode:-flat}|${exclude:-}"
  fi
done < "$JOBS_FILE"

for remote_key in "${REMOTE_KEYS[@]}"; do
  remote_lock="/tmp/ingest_vod_remote_${remote_key}.lock"

  # Blokada per serwer źródłowy: maks. 1 worker na dany remote
  if ! mkdir "$remote_lock" 2>/dev/null; then
    continue
  fi

  # Blokada globalna: maks. MAX_PARALLEL_JOBS jednocześnie
  slot_lock=""
  for i in {1..$MAX_PARALLEL_JOBS}; do
    candidate="/tmp/ingest_vod_slot_${i}.lock"
    if mkdir "$candidate" 2>/dev/null; then
      slot_lock="$candidate"
      break
    fi
  done

  if [[ -z "$slot_lock" ]]; then
    rmdir "$remote_lock" 2>/dev/null || true
    continue
  fi

  progress_log="$BASE_DIR/progress_${remote_key}.log"
  job_batch="${REMOTE_JOBS[$remote_key]}"
  (
    trap 'rmdir "$remote_lock" "$slot_lock" 2>/dev/null; : > "$progress_log" 2>/dev/null' EXIT
    while IFS='|' read -r src_remote dst_remote dest_temp dest_final mask mode exclude; do
      [[ -z "$src_remote" ]] && continue
      job_key="${src_remote}|${dst_remote}|${dest_temp}|${dest_final}|${mask}"
      if is_job_paused "$job_key"; then
        continue
      fi
      process_job "$src_remote" "$dst_remote" "$dest_temp" "$dest_final" "$mask" "${mode:-flat}" "${exclude:-}" "$progress_log" || true
    done <<< "$job_batch"
  ) &
  PIDS+=($!)
done

if (( ${#PIDS[@]} > 0 )); then
  wait "${PIDS[@]}"
fi

tail -n 5000 "$HISTORY_FILE" > "${HISTORY_FILE}.tmp" && mv "${HISTORY_FILE}.tmp" "$HISTORY_FILE"
