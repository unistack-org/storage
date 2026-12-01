# Шаг 53 — лимиты проекта, учёт использования (tally/rollup), QoS

## Зачем

Хранилище для нескольких арендаторов должно ограничивать и считать
ресурсы. У Storj для этого есть project limits (storage, egress, segments,
buckets) и учёт: tally (снимок занятости) плюс rollup (агрегаты трафика).
Swift считает квоты account/container. Для биллинга в unistack нужны
байт-часы и egress.

## Что сделать

- Лимиты (`Account.limits`, CONTRACT §3):
  - `storage_bytes`, `segments`: проверяются на PUT/UploadPart/Complete по
    кэшированной сумме `BucketCounters` аккаунта. Сумма обновляется tally,
    плюс локальная дельта шлюза. Допустимое превышение —
    `≤ 1 × segment_size × число шлюзов`, это документировать;
  - `buckets`: проверяются на CreateBucket;
  - `egress_bytes_month`: счётчик rollup;
  - при превышении любого лимита — 403 `QuotaExceeded` (CONTRACT §9).
- QoS: `qos_class` аккаунта → `pkg/qos.Limiter` на шлюзе (ops/с и B/с на
  аккаунт и на бакет). Классы — существующие `pkg/meta` QoS-классы.
- Tally (`pkg/s3usage`, раз в час): сумма `C‖bucket` по range'ям →
  `sys/usage/tally/<account>/<bucket>/<hour>`.
- Rollup: шлюзы копят ingress/egress/запросы по `(account, bucket, action)` в
  памяти и сбрасывают раз в минуту в `sys/usage/rollup/<account>/<hour>/<gw>`
  (идемпотентно, ключ включает id шлюза).
- `GET /v1/s3/usage?account=&from=&to=` (CONTRACT §9): байт-часы, egress,
  ingress, запросы по классам.
- Ключи `sys/usage/*` — CONTRACT §2.

## Тесты

- `TestStorageLimitEnforced` (параллельные PUT с двух шлюзов; превышение в
  документированных пределах), `TestEgressLimit`, `TestBucketLimit`.
- `TestTallyMatchesCounters`, `TestRollupIdempotent` (повторный сброс не
  удваивает).
- `TestAccountQoS`.

## Приёмка

Отчёт usage за сутки на стенде сходится с warp-нагрузкой (±1% по байтам).
