# rclone-transfer-dashboard

Lekki panel WWW w Pythonie 3 (bez zewnętrznych zależności) wraz ze skryptem roboczym opartym na `rclone`. Narzędzie służy do cyklicznego, zautomatyzowanego pobierania i przenoszenia plików z serwerów zdalnych (np. FTP/SFTP) do wskazanych lokalizacji docelowych, z wygodnym podglądem postępu i zarządzaniem zadaniami z poziomu przeglądarki.

## Możliwości

- **Panel statusu** — podgląd bieżącego stanu pracy, paska postępu aktywnego transferu, historii zdarzeń (`ingest.log`) oraz błędów (`ingest.err`).
- **Zarządzanie zadaniami (`jobs.conf`)** — dodawanie, edycja i usuwanie zadań transferowych bezpośrednio z interfejsu WWW (wspierane tryby: `flat`, `recursive`, `flatten` oraz wykluczanie wzorców).
- **Integracja z `rclone`** — lokalny podgląd i konfiguracja połączeń zdalnych z poziomu panelu.
- **Minimalne wymagania** — czysty Python 3 (biblioteka standardowa), Bash oraz `rclone`.

## Struktura plików

- `dashboard.py` — lekki serwer i panel WWW do monitorowania oraz konfiguracji zadań.
- `ingest_vod.sh` — skrypt roboczy uruchamiający transfery przez `rclone` na podstawie `jobs.conf` (z zabezpieczeniem przed równoległym uruchomieniem przez locka).
- `jobs.conf.example` — szablon pliku konfiguracyjnego z przykładami zadań.

## Szybki start (macOS / Linux)

1. Skopiuj szablon konfiguracji i uzupełnij własne połączenia oraz ścieżki:
   ```bash
   cp jobs.conf.example jobs.conf
   ```
2. Skonfiguruj zdalne zasoby w `rclone` (np. poleceniem `rclone config` lub lokalnie w panelu).
3. Dodaj cykliczne uruchamianie skryptu roboczego `ingest_vod.sh` (np. przez `launchd` na macOS albo `cron` / `systemd timer` na Linuksie).
4. Uruchom panel WWW:
   ```bash
   python3 dashboard.py
   ```
5. Otwórz panel w przeglądarce i sprawdź status kolejki zadań.
