# Шаг 70 — эксплуатация: `unistorctl s3`, admin API, openapi, метрики, runbook

## Что сделать

- `unistorctl s3 …` поверх HTTP admin API (CONTRACT §9), образец —
  `cmd/unistorctl/export.go` (`exportFlags`/`exportRequest`):
  - `init`, `status`;
  - `account create|ls|show|limits|disable`;
  - `key create [-caveat …]|ls|revoke`;
  - `bucket ls|show`;
  - `range ls|split|move`;
  - `repair run|status`, `gc run|restore`, `scrub run`;
  - `drain <osd>|cancel`;
  - `usage`.
- `api/openapi.yaml`: раздел `/v1/s3/*`, все маршруты CONTRACT §9.
- Метрики CONTRACT §10 в `cmd/unistord/metrics.go`. Дашборд Grafana JSON
  в `deploy/` (если каталог для дашбордов уже есть — туда же).
- Алерты (VictoriaMetrics rules), с порогами:
  - `segments_unhealthy` с `healthy < k + 1`;
  - отставание read-реплик > N с;
  - range в peering > 30 с;
  - GC guard сработал;
  - `scrub_corrupt_total` растёт.
- `todos/runbook.md`, раздел S3:
  - запуск;
  - ключи и `-s3-master-key-file` (резервная копия обязательна — без неё
    секреты не расшифровать);
  - отказ узла;
  - вывод узла;
  - восстановление из trash;
  - потерянный сегмент;
  - профили размещения: раздельный (рекомендуемый) и совмещённый (ADR
    A10), с примерами systemd-юнитов и классов CRUSH `s3meta`;
  - создание S3-пула (`pool create -app s3 -ec 4/2`);
  - подготовка устройств: `osd format` по `/dev/disk/by-id/…`, замена
    диска, что делать при несовпадении суперблока;
  - вход S3-процесса и шлюза как learner (токен без `-voter`);
  - DNS и свой домен — раздел дописывается в шаге 65;
  - TLS.
- systemd: флаги S3 в существующем юните (если он есть в `deploy/`).

## Приёмка

Оператор по runbook на чистом стенде из 3 узлов поднимает S3, выдаёт ключ,
переживает выключение узла и выводит узел, не читая код.
