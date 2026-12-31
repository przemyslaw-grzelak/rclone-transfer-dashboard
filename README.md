# rclone-transfer-dashboard

Lekki panel WWW w Pythonie 3 (bez zewnętrznych zależności) wraz ze skryptem roboczym opartym na `rclone`. Narzędzie służy do cyklicznego, zautomatyzowanego pobierania i przenoszenia plików z serwerów zdalnych (np. FTP/SFTP/SMB) do wskazanych lokalizacji docelowych, z podglądem postępu i zarządzaniem zadaniami z poziomu przeglądarki.

## Możliwości

- **Panel statusu (`/`)** — podgląd bieżącego etapu pracy w rozdzielonych stanach (`SKANOWANIE`, `TRANSFER`, `PRZENOSZENIE`, `OCZEKIWANIE (SETTLE)`), pasków postępu aktywnych transferów równoległych, oznaczonych pauz (`PAUZA`), płynnego licznika odliczania do kolejnego sprawdzenia (`/status.js`) oraz karty oczekujących na stabilizację (`pending_stability.json`) wyświetlanej nad historią zdarzeń.
- **Historia zdarzeń (`ingest.log`)** — kolorowa tabela zdarzeń (`render_ingest_log_table`) z podziałem na kolumny czasu, statusu (`START` / `OK` / `INFO`), zadania/połączenia oraz nazwy pliku z czytelnym rozmiarem, a także wyszukiwarka, stronicowanie (`q`, `job`, `page`) i odfiltrowanie historycznych wpisów oczekiwania na stabilizację z głównej tabeli.
- **Czytelna tabela błędów (`ingest.err`)** — automatyczne parsowanie wpisów JSON z `rclone` i tekstowych komunikatów skryptu na kolumny **Czas**, **Poziom**, **Plik / cel**, **Stan pliku** i **Opis błędu**, deduplikacja wpisów oraz filtrowanie linii `Attempt 1/1 failed with`.
- **Korelacja błędów z `history.log` i akcje selektywne** — kolumna **Stan pliku** (`POBRANY PÓŹNIEJ` / `BRAK W HISTORII`, z korelacją timestampów `history.log` i `retry_queue.json` oraz pomijaniem sufiksów tymczasowych `.<hex>.partial` i `.part`), automatyczne ukrywanie rozwiązanych błędów i czerwonej karty przy braku aktywnych problemów, przycisk **Sprzątaj rozwiązane** (`POST /clear-resolved-errors`) oraz przycisk **Ponów** (`POST /retry-error`).
- **Zarządzanie zadaniami (`jobs.conf`, 9 kolumn)** — dodawanie, edycja i usuwanie zadań w responsywnej tabeli (tryby: `flat`, `recursive`, `flatten`, wykluczanie wzorców), z opcjonalnym tytułem zadania (8. kolumna `title`) oraz przełącznikiem stabilności pliku (9. kolumna `require_stability`: `1` = `2 skany`, `0` = `Od razu`).
- **Wybór połączeń i podpowiedzi katalogów zdalnych** — listy połączeń `rclone` oraz podpowiedzi katalogów zdalnych (`<datalist>`) dla pól źródła, `katalog_temp` i `katalog_docelowy` (`/api/remote-dirs`, `/jobs.js`).
- **Indeksowanie już obecnych plików (`seed_history_for_job`)** — opcja wstępnego zapisania istniejących plików źródłowych do `history.log`, zapobiegająca ich ponownemu pobraniu przy starcie nowego zadania.
- **Dynamiczne presety masek i wykluczeń (`presets.json`)** — klikalne chipy pod polami **Maska** i **Wyklucz**, automatyczne dopisywanie nowych wartości po zapisie oraz usuwanie przyciskiem `×` (`POST /api/presets/delete`).
- **Pauzowanie poszczególnych zadań (`job_pauses.json`)** — czasowe (`30m`, `1h`, `3h`, `12h`, `24h`) lub bezterminowe (`∞`, do ręcznego wznowienia) wstrzymywanie wybranych zadań (`POST /jobs/pause`, `POST /jobs/resume`).
- **Zakładka Limity (`settings.conf`, `remote_limits.json`)** — regulacja łącznego limitu równoległych pobrań (`MAX_PARALLEL_JOBS`, 1–8) oraz niezależnych limitów per serwer źródłowy (`remote_limits.json`, domyślnie `1`).
- **Integracja z `rclone`** — lokalny podgląd, konfiguracja, testowanie i usuwanie (z ekranem potwierdzenia `/remotes/confirm-delete`) połączeń zdalnych, w tym opcjonalnego parametru `concurrency`.
- **Minimalne wymagania** — czysty Python 3 (biblioteka standardowa), Zsh/Bash oraz `rclone`.

## Limity pobierania i równoległości

W zakładce **Limity** w panelu WWW dostępne są dwa poziomy konfiguracji:

- **Limit globalny — `MAX_PARALLEL_JOBS` (`settings.conf`, 1–8, domyślnie `2`)** — łączna maksymalna liczba równoległych zadań uruchamianych jednocześnie ze wszystkich serwerów źródłowych.
- **Limity per serwer źródłowy — `remote_limits.json` (1–8, domyślnie `1`)** — liczba równoległych zadań dla pojedynczego `remote`. Dla zewnętrznych serwerów FTP zalecana jest wartość domyślna `1`, a dla własnych serwerów można ją zwiększyć, aby duże pliki nie blokowały mniejszych zadań.

### Ochrona serwerów i kolejki

- **Atomowe blokady slotów** — każde zadanie zakłada blokadę serwera (`ingest_vod_remote_<remote>_<slot>.lock`), slot globalny (`ingest_vod_slot_<i>.lock`) oraz blokadę pojedynczego zadania (`ingest_vod_job_<sha256>.lock`), z bezpiecznym zwalnianiem blokady przy braku wolnego slotu.
- **Osobne logi postępu** — każdy aktywny slot zapisuje postęp do własnego pliku `progress_<remote>_<slot>.log`.
- **Domyślne ograniczenia `rclone`** — `--transfers 1`, `--checkers 1`, `--tpslimit 1 --tpslimit-burst 1`, `--multi-thread-streams 0` oraz opcjonalne `concurrency = 1` per połączenie FTP.

### Dynamiczne opóźnienie przed przeniesieniem (`SETTLE_DELAY`)

Aby małe pliki nie spowalniały kolejki, `ingest_vod.sh` dobiera pauzę między `copyto` a `moveto` na podstawie rozmiaru pliku (`fsize`):

- **`SETTLE_DELAY_SMALL=3`** — dla plików mniejszych niż **100 MB** (`SMALL_FILE_BYTES=104857600`).
- **`SETTLE_DELAY=10`** — dla plików **≥ 100 MB** lub gdy rozmiar nie jest znany.

## Struktura plików

- `dashboard.py` — lekki serwer i panel WWW do monitorowania oraz konfiguracji zadań, presetów, pauz, połączeń, limitów i błędów.
- `ingest_vod.sh` — skrypt roboczy uruchamiający transfery przez `rclone` na podstawie `jobs.conf`, `settings.conf`, `remote_limits.json` i `job_pauses.json`.
- `jobs.conf.example` — szablon 9-kolumnowego pliku konfiguracyjnego zadań.
- `remote_limits.json.example` — szablon konfiguracji limitów równoległości per serwer źródłowy (`1–8`, domyślnie `1`).
- `settings.conf.example` — przykładowa konfiguracja limitu globalnego i parametrów `rclone`.
- `presets.json` *(tworzony automatycznie, `0600`)* — dynamiczna lista presetów masek i wykluczeń.
- `job_pauses.json` *(tworzony automatycznie, `0600`)* — mapa wstrzymanych zadań (`klucz_zadania -> {"until": <unix_ts_lub_0>}`).
- `pending_stability.json` *(tworzony automatycznie, `0600`)* — kolejka plików oczekujących na potwierdzenie stabilnego rozmiaru między kolejnymi skanami.
- `retry_queue.json` *(tworzony automatycznie, `0600`)* — kolejka ponowień dla nieudanych transferów (z czasem `next_try_ts`).
- `macos/` — szablony launchera dla macOS (`launch_ingest_vod.sh`, `Info.plist.example`, `AppIcon.icns`).

### Format `jobs.conf` (9 kolumn)

```text
zrodlo|dst_remote|katalog_temp|katalog_docelowy|maska|tryb|wyklucz|tytul|require_stability
```

- `tryb`: `flat` | `recursive` | `flatten`
- `tytul`: opcjonalna nazwa zadania wyświetlana w tabelach **Status** i **Zadania** oraz w `ingest.log`
- `require_stability`: `1` = wymagane 2 skany o stabilnym rozmiarze, `0` = pobieranie od razu

## Bezpieczeństwo

- Hasła weryfikowane przez `PBKDF2-HMAC-SHA256`, sesje `HttpOnly` + `SameSite=Strict`, token CSRF dla wszystkich akcji zapisu (w tym `/jobs/pause`, `/jobs/resume`, `/api/presets/delete`, `/settings/remote-limits`, `/clear-resolved-errors`, `/retry-error`).
- CSP (`default-src 'self'`) bez inline JavaScript — logika interfejsu serwowana wyłącznie z `/jobs.js` i `/status.js`.
- Zakładka **Połączenia (rclone)** i powiązane endpointy są ograniczone wyłącznie do połączeń lokalnych (`127.0.0.1` / `::1`).
- Atomowy zapis plików konfiguracyjnych i stanu z uprawnieniami `0600` oraz kopiami zapasowymi w `backups/`.

## Szybki start (macOS / Linux)

1. Skopiuj szablony konfiguracji i uzupełnij własne połączenia oraz ścieżki:
   ```bash
   cp jobs.conf.example jobs.conf
   cp settings.conf.example settings.conf
   cp remote_limits.json.example remote_limits.json
   ```
2. Skonfiguruj połączenia zdalne w `rclone` (lub lokalnie w zakładce **Połączenia (rclone)** pod `http://127.0.0.1:8088/remotes`).
3. Uruchom panel `python3 dashboard.py` oraz harmonogram dla `ingest_vod.sh` (np. `launchd` / `cron`).
