## [2026-12-29]

### Added
- **Dynamiczne presety masek i wykluczeń (`presets.json`)**:
  - klikalne chipy pod polami **Maska** i **Wyklucz** w formularzach dodawania i edycji zadań (`dashboard.py`)[span_2](start_span)[span_2](end_span),
  - automatyczne dopisywanie nowo zapisanych masek/wykluczeń do `~/ingest_vod/presets.json` (zapis atomowy, uprawnienia `0600`),
  - usuwanie pojedynczych presetów przyciskiem `×` przez endpoint `POST /api/presets/delete` (chroniony sesją i tokenem CSRF)[span_3](start_span)[span_3](end_span).
- **Pauzowanie poszczególnych zadań (`job_pauses.json`)**:
  - sprawdzanie stanu pauzy w `ingest_vod.sh` przed dodaniem zadania do kolejki `REMOTE_JOBS` oraz bezpośrednio przed `process_job`[span_4](start_span)[span_4](end_span),
  - przyciski **Pauza / Wznów** z wyborem czasu (`30m`, `1h`, `3h`, `12h`, `24h`, `∞`) w `dashboard.py`[span_5](start_span)[span_5](end_span) i endpointy `POST /jobs/pause`, `POST /jobs/resume` (sesja + CSRF),
  - oznaczenie wstrzymanych zadań (`PAUZA`) na stronie głównej **Status** oraz w tabeli na `/jobs`.

### Changed
- **Dynamiczny `SETTLE_DELAY` w `ingest_vod.sh`**:
  - dla małych plików (`< 100 MB`, `SMALL_FILE_BYTES=104857600`) pauza przed `moveto` skrócona z `30 s` do `3 s` (`SETTLE_DELAY_SMALL=3`),
  - dla plików `≥ 100 MB` lub przy nieznanym rozmiarze zachowano bezpieczne `SETTLE_DELAY=30`[span_6](start_span)[span_6](end_span).
- **Responsywność tabeli zadań (`/jobs`)**:
  - poprawiono układ kolumn i zawijanie długich ścieżek wewnątrz karty.
- **Raportowanie statusu**:
  - rozróżnienie stanów `PRZENOSZENIE`, `SKANOWANIE` i `OCZEKIWANIE (SETTLE)`.