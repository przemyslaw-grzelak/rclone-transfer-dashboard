#!/bin/bash
set -u

URL="http://127.0.0.1:8088"
CHECK_URL="${URL}/login"
LABEL="${INGEST_LAUNCHD_LABEL:-system/com.example.ingest_dashboard}"

is_up() {
  /usr/bin/curl -fsS --max-time 3 "$CHECK_URL" >/dev/null 2>&1
}

if ! is_up; then
  /usr/bin/osascript -e "do shell script \"/bin/launchctl kickstart -k ${LABEL}\" with administrator privileges" >/dev/null 2>&1 || true

  for _ in 1 2 3 4 5; do
    sleep 1
    if is_up; then
      break
    fi
  done
fi

if is_up; then
  /usr/bin/open "$URL"
else
  /usr/bin/osascript -e 'display alert "Ingest VOD" message "Panel nie odpowiada na http://127.0.0.1:8088.\nSprawdź log: ~/ingest_vod/dashboard.err" as critical'
  exit 1
fi
