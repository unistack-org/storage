# Шаг 52 — CORS, website, tagging, CopyObject, уведомления

## Зачем

Эти функции ожидают веб-приложения и SDK: без CORS браузер не загрузит файл,
без Copy не работает `aws s3 mv` и rclone server-side move.

## Что сделать

- **CORS:** `Put/Get/DeleteBucketCors`. `OPTIONS` preflight и заголовки
  `Access-Control-*` на ответах по правилам бакета.
- **Tagging:** `Put/Get/DeleteObjectTagging` (до 10 тегов),
  `Put/Get/DeleteBucketTagging`, `x-amz-tagging` в PUT. Теги участвуют в
  lifecycle-фильтре и policy-условиях (`s3:ExistingObjectTag`).
- **CopyObject:**
  - `x-amz-copy-source` (с `versionId`), `x-amz-metadata-directive`,
    `x-amz-tagging-directive`, условия `x-amz-copy-source-if-*`.
  - **В v1 данные копируются.** Копия одной меты невозможна без счётчика
    ссылок: pieces адресуются `RootID` источника, и GC (шаг 41) должен
    знать обо всех ссылках. Копию меты со счётчиком ссылок делать только по
    команде владельца после замера.
  - Объекты > 5 GiB — только через `UploadPartCopy` (как AWS).
- **Static website:** `Put/Get/DeleteBucketWebsite`. Отдача по
  `<bucket>.<website-domain>`: `IndexDocument`, `ErrorDocument`,
  `RedirectAllRequestsTo`, простые `RoutingRules`. Домен задаёт `-s3-website-domain`
  (CONTRACT §8).
- **Уведомления:** `PutBucketNotificationConfiguration` с собственным типом
  назначения webhook (HTTP POST JSON в формате AWS event).
  - Доставка — очередь `sys/notify/…` (CONTRACT §2) с ретраями.
  - SSRF-guard из `cmd/unistord/ssrf.go` обязателен.
  - Kafka и NATS не делать без команды.
- **Прочее:**
  - `GetObjectAttributes`;
  - `x-amz-website-redirect-location`;
  - `PutBucketOwnershipControls` (только `BucketOwnerEnforced`);
  - `RequestPayment` → `NotImplemented`.

## Тесты

- `TestCORSPreflight`, `TestCopyWithDirectives`, `TestCopyCrossBucket`,
  `TestWebsiteIndexAndError`, `TestNotificationDeliveryRetry`,
  `TestNotificationSSRFBlocked`.
- s3-tests `cors`, `copy`, `tagging` — в белый список.

## Приёмка

Белый список зелёный. Загрузка из браузера через presigned POST и CORS
работает (ручной сценарий описан в `90-acceptance.md`).
