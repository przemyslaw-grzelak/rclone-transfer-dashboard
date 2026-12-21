#!/bin/zsh
set -u

export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"
RCLONE_BIN="/usr/local/bin/rclone"

JOBS_FILE="$HOME/ingest_vod/jobs.conf"
HISTORY_FILE="$HOME/ingest_vod/history.log"
PROGRESS_LOG="$HOME/ingest_vod/progress.log"
LOCK_DIR="/tmp/ingest_vod.lock"
ERR_LOG="$HOME/ingest_vod/ingest.err"
OUT_LOG="$HOME/ingest_vod/ingest.log"
SETTLE_DELAY=30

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

process_job() {
  local src_remote="$1"
  local dst_remote="$2"
  local dest_temp="$3"
  local dest_final="$4"
  local mask="$5"
  local mode="${6:-flat}"
  local exclude="${7:-}"

  local -a lsf_opts
  lsf_opts=(--files-only --min-age 5m --format "pst" --separator "|" --transfers 1 --checkers 1)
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

    log_info "Start transferu: $fname (${src_remote} -> ${dst_remote}:${dest_final}/${dst_name}, tryb: ${mode})"
    : > "$PROGRESS_LOG"
    if ! "$RCLONE_BIN" copyto "$src_path" "${dst_remote}:${dest_temp}/${dst_name}" \
      --transfers 1 --checkers 1 --multi-thread-streams 0 --timeout 45s --contimeout 20s --retries 1 --low-level-retries 1 \
      --stats 2s --stats-log-level NOTICE --use-json-log --log-file "$PROGRESS_LOG" 2>>"$ERR_LOG"; then
      grep '"level":"error"' "$PROGRESS_LOG" >> "$ERR_LOG" 2>/dev/null || true
      : > "$PROGRESS_LOG"
      "$RCLONE_BIN" deletefile "${dst_remote}:${dest_temp}/${dst_name}" 2>/dev/null || true
      alert_fail "Przerwano transfer pliku $fname do ${dst_remote}:${dest_temp} (usunięto niekompletny plik)."
      return 1
    fi
    : > "$PROGRESS_LOG"

    if (( SETTLE_DELAY > 0 )); then
      sleep "$SETTLE_DELAY"
    fi

    if ! "$RCLONE_BIN" moveto "${dst_remote}:${dest_temp}/${dst_name}" "${dst_remote}:${dest_final}/${dst_name}" 2>>"$ERR_LOG"; then
      alert_fail "Błąd przenoszenia (moveto) pliku $dst_name z ${dest_temp} do ${dest_final} na ${dst_remote}."
      return 1
    fi

    printf '%s\n' "$entry" >> "$HISTORY_FILE"
    log_info "Zakończono i przeniesiono: $dst_name"
  done < <("$RCLONE_BIN" lsf "$src_remote" "${lsf_opts[@]}" 2>>"$ERR_LOG")
}

mkdir -p "$(dirname "$ERR_LOG")"
touch "$HISTORY_FILE"

if [[ ! -f "$JOBS_FILE" ]]; then
  alert_fail "Brak pliku konfiguracyjnego: ${JOBS_FILE}"
  exit 1
fi

if ! mkdir "$LOCK_DIR" 2>/dev/null; then
  exit 0
fi
trap 'rmdir "$LOCK_DIR" 2>/dev/null; : > "$PROGRESS_LOG" 2>/dev/null' EXIT

while IFS='|' read -r src_remote dst_remote dest_temp dest_final mask mode exclude; do
  [[ -z "$src_remote" || "$src_remote" == \#* ]] && continue
  process_job "$src_remote" "$dst_remote" "$dest_temp" "$dest_final" "$mask" "${mode:-flat}" "${exclude:-}" || true
done < "$JOBS_FILE"

tail -n 5000 "$HISTORY_FILE" > "${HISTORY_FILE}.tmp" && mv "${HISTORY_FILE}.tmp" "$HISTORY_FILE"
