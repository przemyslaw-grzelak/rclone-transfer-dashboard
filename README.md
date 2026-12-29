# rclone-transfer-dashboard

Lekki panel WWW w Pythonie 3 (bez zewnętrznych zależności) wraz ze skryptem roboczym opartym na `rclone`. Narzędzie służy do cyklicznego, zautomatyzowanego pobierania i przenoszenia plików z serwerów zdalnych (np. FTP/SFTP) do wskazanych lokalizacji docelowych, z wygodnym podglądem postępu i zarządzaniem zadaniami z poziomu przeglądarki.

## Możliwości

- **Panel statusu** — podgląd bieżącego stanu pracy (`PRZENOSZENIE`, `SKANOWANIE`, `OCZEKIWANIE (SETTLE)`), pasków postępu wszystkich aktywnych transferów równoległych, oznaczonych pauz (`PAUZA`), historii zdarzeń (`ingest.log`) oraz błędów (`ingest.err`).
- **Zarządzanie zadaniami (`jobs.conf`)** — dodawanie, edycja i usuwanie zadań bezpośrednio z interfejsu WWW (tryby: `flat`, `recursive`, `flatten` oraz wykluczanie wzorców) w responsywnej tabeli.
- **Wybór połączeń i przeglądanie katalogów zdalnych** — listy połączeń `rclone` oraz podgląd katalogów zdalnych w formularzu zadania (`/api/remote-dirs`, `/jobs.js`).
- **Indeksowanie już obecnych plików (`seed_history_for_job`)** — opcja wstępnego zapisania istniejących plików źródłowych do `history.log`, zapobiegająca ich ponownemu pobraniu.
- **Dynamiczne presety masek i wykluczeń (`presets.json`)** — klikalne chipy pod polami **Maska** i **Wyklucz**, automatyczne dopisywanie nowych wartości po zapisie oraz usuwanie przyciskiem `×` (`POST /api/presets/delete`).
- **Pauzowanie poszczególnych zadań (`job_pauses.json`)** — czasowe (`30m`, `1h`, `3h`, `12h`, `24h`) lub bezterminowe (`∞`, do ręcznego wznowienia) wstrzymywanie wybranych zadań (`POST /jobs/pause`, `POST /jobs/resume`).
- **Zakładka Limity (`settings.conf`)** — bezpieczna regulacja maksymalnej liczby równoległych pobrań z różnych serwerów źródłowych.
- **Integracja z `rclone`** — lokalny podgląd, konfiguracja, testowanie i usuwanie (z ekranem potwierdzenia `/remotes/confirm-delete`) połączeń zdalnych, w tym opcjonalnego parametru `concurrency`.
- **Minimalne wymagania** — czysty Python 3 (biblioteka standardowa), Zsh/Bash oraz `rclone`.

## Limity pobierania i równoległości

W zakładce **Limity** w panelu WWW można bezpiecznie zmieniać wyłącznie jeden parametr:

- **`MAX_PARALLEL_JOBS` (`1–8`, domyślnie `2`)** — maksymalna liczba zadań uruchomionych jednocześnie z **różnych** serwerów źródłowych.

### Ustawienia zablokowane na stałe (ochrona serwerów źródłowych)

- **Blokada per serwer źródłowy (`remote`)** — zadania dla tego samego `remote` są kolejkowane w paczkach (`REMOTE_JOBS`), dzięki czemu z jednego serwera źródłowego realizowane jest maksymalnie **1 zadanie** naraz.
- **`--transfers 1`**, **`--checkers 1`**, **`--tpslimit 1 --tpslimit-burst 1`**, **`--multi-thread-streams 0`** `[span_7](start_span)[span_7](end_span)` oraz opcjonalne **`concurrency = 1`** per połączenie FTP.

### Dynamiczne opóźnienie przed przeniesieniem (`SETTLE_DELAY`)

Aby małe pliki nie spowalniały kolejki, `ingest_vod.sh` dobiera pauzę między `copyto` a `moveto` na podstawie rozmiaru pliku (`fsize`):

- **`SETTLE_DELAY_SMALL=3`** — dla plików mniejszych niż **100 MB** (`SMALL_FILE_BYTES=104857600`).
- **`SETTLE_DELAY=30`** — dla plików **≥ 100 MB** lub gdy rozmiar nie jest znany `[span_8](start_span)[span_8](end_span)`.

## Struktura plików

- `dashboard.py` — lekki serwer i panel WWW do monitorowania oraz konfiguracji zadań, presetów, pauz, połączeń i limitów `[span_9](start_span)[span_9](end_span)`.
- `ingest_vod.sh` — skrypt roboczy uruchamiający transfery przez `rclone` na podstawie `jobs.conf`, `settings.conf` i `job_pauses.json` `[span_10](start_span)[span_10](end_span)`.
- `jobs.conf.example` — szablon pliku konfiguracyjnego z przykładami zadań.
- `presets.json` *(tworzony automatycznie, `0600`)* — dynamiczna lista presetów masek i wykluczeń.
- `job_pauses.json` *(tworzony automatycznie, `0600`)* — mapa wstrzymanych zadań (`klucz_zadania -> {"until": <unix_ts_lub_0>}`).

## Bezpieczeństwo

- Hasła weryfikowane przez `PBKDF2-HMAC-SHA256`, sesje `HttpOnly` + `SameSite=Strict`, token CSRF dla wszystkich akcji zapisu `[span_11](start_span)[span_11](end_span)` (w tym `/jobs/pause`, `/jobs/resume`, `/api/presets/delete`).
- CSP (`default-src 'self'`) bez inline JavaScript — logika interfejsu serwowana z `/jobs.js`.
- Zakładka **Połączenia (`rclone`)** i powiązane endpointy są ograniczone wyłącznie do połączeń lokalnych (`127.0.0.1` / `::1`) `[span_12](start_span)[span_12](end_span)`.
- Atomowy zapis plików konfiguracyjnych i stanu z uprawnieniami `0600` oraz kopiami zapasowymi w `backups/`.

## Szybki start (macOS / Linux)

1. Skopiuj szablon konfiguracji i uzupełnij własne połączenia oraz ścieżki:
   ```bash
   cp jobs.conf.example jobs.conf
