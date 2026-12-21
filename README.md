# rclone-transfer-dashboard

Lekki panel WWW w Pythonie 3 (bez zewnętrznych zależności) wraz ze skryptem roboczym opartym na `rclone`. Narzędzie służy do cyklicznego, zautomatyzowanego pobierania i przenoszenia plików z serwerów zdalnych (np. FTP/SFTP) do wskazanych lokalizacji docelowych, z wygodnym podglądem postępu i zarządzaniem zadaniami z poziomu przeglądarki.

## Możliwości

- **Panel statusu** — podgląd bieżącego stanu pracy, pasków postępu wszystkich aktywnych transferów równoległych, historii zdarzeń (`ingest.log`) oraz błędów (`ingest.err`).
- **Zarządzanie zadaniami (`jobs.conf`)** — dodawanie, edycja i usuwanie zadań transferowych bezpośrednio z interfejsu WWW (wspierane tryby: `flat`, `recursive`, `flatten` oraz wykluczanie wzorców).
- **Zakładka Limity (`settings.conf`)** — bezpieczna regulacja maksymalnej liczby równoległych pobrań z różnych serwerów źródłowych.
- **Integracja z `rclone`** — lokalny podgląd i konfiguracja połączeń zdalnych z poziomu panelu (w tym opcjonalnego parametru `concurrency`).
- **Minimalne wymagania** — czysty Python 3 (biblioteka standardowa), Bash oraz `rclone`.

## Limity pobierania i równoległości

W zakładce **Limity** w panelu WWW można bezpiecznie zmieniać wyłącznie jeden parametr:

- **`MAX_PARALLEL_JOBS` (`1–8`, domyślnie `2`)** — maksymalna liczba zadań uruchomionych jednocześnie z **różnych** serwerów źródłowych.

### Ustawienia zablokowane na stałe (ochrona serwerów źródłowych)

Ze względu na restrykcyjne limity połączeń na najbardziej wrażliwych zewnętrznych serwerach FTP poniższe mechanizmy są wymuszane na sztywno i celowo ukryte w panelu:

- **Blokada per serwer źródłowy (`remote`)** — z jednego serwera źródłowego w danej chwili realizowane jest zawsze maksymalnie **1 zadanie**.
- **`--transfers 1`** — pobieranie pojedynczego pliku na zadanie (sekwencyjnie przez `rclone copyto`).
- **`--checkers 1`** — pojedynczy wątek listujący i weryfikujący pliki.
- **`--tpslimit 1 --tpslimit-burst 1`** — maksymalnie 1 zapytanie na sekundę bez nagłych skoków ruchu.
- **`--multi-thread-streams 0`** — wyłączone wielowątkowe pobieranie jednego pliku w wielu połączeniach.
- **`concurrency = 1`** (opcjonalnie per połączenie FTP w zakładce **Połączenia (rclone)**) — ograniczenie liczby jednoczesnych sesji FTP do tego samego hosta.

## Struktura plików

- `dashboard.py` — lekki serwer i panel WWW do monitorowania oraz konfiguracji zadań i limitów.
- `ingest_vod.sh` — skrypt roboczy uruchamiający transfery przez `rclone` na podstawie `jobs.conf` i `settings.conf` (z blokadami per serwer źródłowy oraz limitem slotów globalnych).
- `jobs.conf.example` — szablon pliku konfiguracyjnego z przykładami zadań.

## Szybki start (macOS / Linux)

1. Skopiuj szablon konfiguracji i uzupełnij własne połączenia oraz ścieżki:
   ```bash
   cp jobs.conf.example jobs.conf

## Podgląd panelu

### Status
![Status panelu](docs/images/preview_transfer_files_status.png)

### Zadania (`jobs.conf`)
![Zadania](docs/images/preview_transfer_files_zadania.png)

### Limity (`settings.conf`)
![Limity](docs/images/preview_transfer_files_limity.png)

### Połączenia (`rclone`)
![Połączenia lokalne](docs/images/preview_transfer_files_polaczenia.png)
![Połączenia zablokowane zdalnie](docs/images/preview_transfer_files_polaczenia_restricted.png)
