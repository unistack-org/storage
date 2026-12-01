# Шаг 30 — шлюз S3: HTTP, SigV4, базовые операции

## Зачем

Это первая точка, где S3-клиенты (aws cli, SDK, rclone) реально работают с
системой. С этого шага действует правило 11 README: шаг принимается
по белому списку ceph/s3-tests.

## Что читать

- `CONTRACT.md` §8 (флаги `-s3-*`), §9 (формат ошибок), §10 (метрики).
- `cmd/unistord/admin.go` (образец mux и запуска сервера), `pkg/tlsconf` (план `s3`, F14).
- `pkg/metabase` (21), `pkg/segment` (12a).
- Документация AWS: Signature Version 4 (header, query, `aws-chunked`
  `STREAMING-AWS4-HMAC-SHA256-PAYLOAD` и `…-TRAILER`, `UNSIGNED-PAYLOAD`),
  справочник ошибок S3.

## Что сделать

Пакет `pkg/s3gw`. Подключение в `unistord` по флагу `-s3-listen`.

1. **Роутинг:**
   - только path-style `/<bucket>/<key>`. Virtual-hosted и свой домен на
     бакет — шаг 65, в конце плана. Роутер должен разбирать бакет в одной
     функции (`bucketFromRequest`), чтобы шаг 65 менял только её;
   - выбор пула при CreateBucket — по CONTRACT §3a (`x-unistor-pool`,
     `LocationConstraint`, `-s3-default-pool`). Регион по умолчанию
     `us-east-1`; допускаются свои имена;
   - разбор подресурсов (`?uploads`, `?versioning`, `?list-type=2`, `?delete`, …);
   - неизвестный подресурс → `NotImplemented` (501), а не 404.
2. **SigV4** (`pkg/s3gw/sigv4`):
   - заголовок `Authorization`, presigned query (`X-Amz-*`, до 7 дней);
   - поток `aws-chunked` с проверкой подписи каждого чанка и трейлеров
     `x-amz-checksum-*`;
   - `UNSIGNED-PAYLOAD`;
   - допуск часов ±15 мин;
   - канонизация строго по спецификации (двойное кодирование пути не для S3);
   - секрет берётся через локальную read-реплику `sys/keys` (кэш);
   - сравнение подписей — `hmac.Equal`.
3. **Операции M1:**
   - `ListBuckets`, `CreateBucket` (с `LocationConstraint`), `HeadBucket`,
     `DeleteBucket`, `GetBucketLocation`;
   - `PutObject`: потоково, сегмент за сегментом, MD5 → ETag;
     `Content-MD5` и `x-amz-checksum-{crc32,crc32c,crc64nvme,sha1,sha256}`
     проверяются и сохраняются;
   - `GetObject` / `HeadObject`:
     - `Range` (одиночный диапазон; multi-range → весь объект, как AWS);
     - `If-Match`, `If-None-Match`, `If-Modified-Since`, `If-Unmodified-Since`;
     - `response-*` переопределения заголовков;
     - `x-amz-checksum-mode`;
   - `DeleteObject`, `DeleteObjects` (до 1000 штук, `Quiet`);
   - `ListObjects` (V1), `ListObjectsV2` (`fetch-owner`, `encoding-type=url`,
     `start-after`).
   - `PutObject` с `If-None-Match: *` (условная запись).
4. **Потоковость:** тело читается и пишется сегментами через пул буферов. На
   одном PUT держим не больше `2 × segment_size` RAM.
5. **Ошибки:** XML по CONTRACT §9; `RequestId` = uuid, он же в логе;
   заголовки `x-amz-request-id`, `x-amz-id-2`.
6. **Метрики** по CONTRACT §10. Журнал доступа пишется по флагу
   `-s3-access-log` (CONTRACT §8). По умолчанию он выключен.
7. **Временный доступ** до шага 32: один ключ аккаунта из
   `/v1/s3/accounts/{id}/keys` без caveat'ов и policy. Владелец бакета —
   аккаунт ключа, чужие бакеты дают `AccessDenied`.

## Тесты

- `pkg/s3gw`: unit-тесты SigV4 на тестовых векторах AWS (из документации:
  `get-vanilla`, `post-x-www-form-urlencoded`, chunked example) — все
  проходят буква в букву.
- Интеграция: `TestGatewayWithAWSSDK` — `aws-sdk-go-v2` **только в тестах**,
  в отдельном `go.mod` в `tests/s3compat/`, чтобы не тянуть его в основной
  модуль. Сценарий: put/get/range/list/delete.
- ceph/s3-tests: первый белый список (`tests/s3compat/whitelist.txt`) — все
  тесты групп bucket-basic, object-basic, list, sigv4, conditional. Цель M1 —
  ≥ 90% этих групп.

## Приёмка

- `aws s3 cp`/`ls`/`rm` и `rclone sync` работают с кластером из 3 узлов.
- Белый список s3-tests зелёный, процент записан в отчёт вместе с базой MinIO
  из шага 00.

## Не делать

Multipart (31), политики (32), SSE (33), версии (50).
