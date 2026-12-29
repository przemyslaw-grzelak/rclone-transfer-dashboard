## [2026-12-29]

### Added
- **Wybór połączeń i przeglądanie zdalnych katalogów w formularzach zadań (`dashboard.py`)**:
  - listowanie katalogów zdalnych przez endpoint `GET /api/remote-dirs` oraz helpery `_build_remote_select`, `_split_src_remote`, `_build_src_remote`, `_validate_dst_remote`,
  - dedykowany skrypt po stronie klienta serwowany z `GET /jobs.js` (bez inline JS, zgodny z CSP `default-src 'self'`).
- **Indeksowanie już obecnych plików w katalogu źródłowym (`seed_history_for_job`)**:
  - funkcja w `dashboard.py` umożliwiająca wstępne zapisanie istniejących plików źródłowych do `history.log`, aby nie zostały pobrane ponownie przy starcie nowego zadania.
- **Potwierdzenie usuwania połączeń `rclone`**:
  - nowy ekran `GET /remotes/confirm-delete` (`build_remote_delete_confirm_page`) przed wykonaniem `POST /remotes/delete`.
- **Dynamiczne presety masek i wykluczeń (`presets.json`)**:
  - klikalne szablony pod polami **Maska** i **Wyklucz** w formularzach dodawania i edycji zadań (`read_presets`, `save_presets`, `add_preset`, `remove_preset`, `render_preset_row`),
  - automatyczne dopisywanie nowo zapisanych masek/wykluczeń do `presets.json` (zapis atomowy, uprawnienia `0600`),
  - usuwanie pojedynczych presetów przyciskiem `×` przez `POST /api/presets/delete` (sesja + CSRF).
- **Pauzowanie poszczególnych zadań (`job_pauses.json`)**:
  - obsługa pauz w `ingest_vod.sh` (`PAUSES_FILE`, `is_job_paused`) zarówno w pętli głównej budującej kolejkę `REMOTE_JOBS`, jak i w pętli wewnętrznej tuż przed `process_job`,
  - przyciski **Pauza / Wznów** z wyborem czasu (`30m`, `1h`, `3h`, `12h`, `24h`, `∞`) w `dashboard.py` (`make_job_key`, `read_pauses`, `save_pauses`, `get_pause_label`, `set_job_pause`, `clear_job_pause`),
  - endpointy `POST /jobs/pause` i `POST /jobs/resume` (sesja + CSRF, whitelist `ALLOWED_PAUSE_MINUTES`),
  - plakietki `PAUZA` na stronach **Status** (`/`) i **Zadania** (`/jobs`).
- **Rozszerzone wykrywanie aktywnych procesów (`get_active_processes`)** w `dashboard.py` (na bazie wcześniejszego `get_active_transfers` `[span_2](start_span)[span_2](end_span)`).

### Changed
- **Dynamiczny `SETTLE_DELAY` w `ingest_vod.sh`**:
  - dla małych plików (`< 100 MB`, `SMALL_FILE_BYTES=104857600`) pauza przed `moveto` skrócona z `30 s` `[span_3](start_span)[span_3](end_span)` do `3 s` (`SETTLE_DELAY_SMALL=3`),
  - dla plików `≥ 100 MB` lub przy nieznanym rozmiarze zachowano `SETTLE_DELAY=30` `[span_4](start_span)[span_4](end_span)`.
- **Kolejkowanie per serwer (`REMOTE_JOBS`) w `ingest_vod.sh`**:
  - zadania są grupowane według `remote_key` i wykonywane w paczkach pod jedną blokadą serwera (zamiast bezpośredniego uruchamiania w pętli czytającej `jobs.conf` `[span_5](start_span)[span_5](end_span)`).
- **Raportowanie statusu i responsywność tabeli `/jobs`**:
  - rozdzielenie stanów na `PRZENOSZENIE`, `SKANOWANIE` i `OCZEKIWANIE (SETTLE)` (zamiast wspólnego `SKANOWANIE / PRZENOSZENIE` `[span_6](start_span)[span_6](end_span)`),
  - poprawiony układ i zawijanie długich ścieżek w tabeli zadań.
