# Шаг 32 — аккаунты, macaroon-ключи, bucket policy, ACL

## Зачем

Нужен многопользовательский доступ уровня Swift/Storj/AWS. У Storj берём
macaroon: ключ можно сузить без сервера (передать кому-то «только чтение
prefix `logs/`, до пятницы»). Совместимость с S3 сохраняется: снаружи
это обычный access key/secret и SigV4.

Делится на **32a** (M1: аккаунты, ключи, macaroon, владелец бакета) и **32b**
(M3: policy, ACL, POST policy, linkshare).

## Что читать

- `CONTRACT.md` §3 (`Account`, `AccessKey`, `Limits`), §7 (macaroon), §9 (admin
  маршруты).
- `cmd/unistord/exports.go` (`bearerGate`): admin-доступ остаётся как есть.

## Что сделать

### 32a

- `pkg/macaroon`: формат по CONTRACT §7.
  - `New(rootSecret, id)`, `(m) AddCaveat(c)`, `Verify(rootSecret, req)`;
  - проверка — HMAC-цепочка плюс оценка всех caveat'ов против запроса
    (бакет, ключ, операция, время, IP, размер).
- Admin API:
  - `POST /v1/s3/accounts`, `POST /v1/s3/accounts/{id}/keys`: генерирует
    `access_key_id` (префикс `UN`) и `secret` (40 символов base62), secret
    отдаёт один раз;
  - необязательное тело `{"caveats": …}` выпускает сразу суженный ключ;
  - `DELETE /v1/s3/keys/{id}` → `revoked=true`.
- Секрет хранится в `sys/keys` обёрнутым (AES-GCM) ключом кластера.
  Источник ключа кластера — `-s3-master-key-file` (CONTRACT §8).
- Шлюз: SigV4 → `AccessKey` → проверка `revoked`, `expires`, `disabled`
  аккаунта → `macaroon.Verify` → разрешение.
- Ограничение частоты неудачных подписей по IP, защита от перебора
  (токен-бакет `pkg/qos`).

### 32b

- Bucket policy — подмножество IAM JSON:
  - `Effect`, `Principal` (`*`, аккаунт), `Action` (`s3:*` с маской), `Resource`
    (arn бакета/ключа с маской);
  - `Condition`: `IpAddress`, `NotIpAddress`, `StringLike` (`s3:prefix`),
    `DateLessThan`, `Bool aws:SecureTransport`;
  - неизвестный оператор при `PutBucketPolicy` → `MalformedPolicy`, а не
    молчаливый пропуск.
- Порядок оценки:
  1. явный Deny;
  2. caveat'ы macaroon (сужают всегда);
  3. владелец;
  4. Allow в policy;
  5. ACL;
  6. иначе Deny.
- Canned ACL: `private`, `public-read`, `public-read-write`,
  `authenticated-read`. `GetBucketAcl`/`GetObjectAcl` отдают эквивалентный
  XML; произвольные гранты отклоняются `NotImplemented`.
- `PublicAccessBlock` для бакета.
- POST policy (браузерные формы): проверка подписи и условий формы.
- Linkshare (из Storj): `GET /v1/s3/share?…` не нужен. Публичная ссылка =
  presigned URL от суженного macaroon-ключа с длинным сроком. Документировать
  в runbook.

## Тесты

- `pkg/macaroon`: `TestCaveatNarrowsOnly`, `TestTamperDetected`,
  `TestExpired`, `TestCIDR`.
- Шлюз: `TestRevokedKeyRejectedWithinLag`, `TestCaveatPrefixList`
  (листинг вне prefix → `AccessDenied`), `TestCrossAccountDenied`.
- 32b: таблица policy-кейсов (`TestPolicyEval`), s3-tests `policy`, `acl`,
  `post_object` — в белый список.

## Приёмка

32a: два аккаунта не видят бакеты друг друга; суженный ключ работает только в
своём prefix. 32b: группы s3-tests зелёные.
