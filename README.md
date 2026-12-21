# Ingest VOD Dashboard

Lekki panel WWW w Pythonie 3 (bez zewnętrznych zależności) oraz skrypt roboczy oparty na `rclone` do cyklicznego pobierania plików.

## Pliki
- `ingest_vod.sh` — skrypt wykonujący transfery (`rclone`) na podstawie `jobs.conf`.
- `dashboard.py` — panel WWW do podglądu statusu, logów, edycji `jobs.conf` oraz lokalnego zarządzania połączeniami `rclone`.
- `jobs.conf.example` — szablon pliku konfiguracyjnego zadań.

## Uruchomienie (macOS / Linux)
1. Skopiuj `jobs.conf.example` do `jobs.conf` i uzupełnij własne ścieżki/remote'y.
2. Skonfiguruj zdalne połączenia w `rclone` (lub lokalnie przez zakładkę `/remotes` w panelu).
3. Uruchom `ingest_vod.sh` cyklicznie (np. przez `launchd` na macOS lub `cron`/`systemd` na Linuksie).
4. Uruchom `python3 dashboard.py` jako usługę w tle.
