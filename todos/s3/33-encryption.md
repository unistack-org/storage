# Шаг 33 — шифрование: SSE-S3, SSE-C, SSE-KMS

## Зачем

У Storj шифрование включено всегда. Мы делаем серверное шифрование на шлюзе
(ADR A8): OSD видят только шифртекст, ключи живут в иерархии KEK, общей с
блочным планом `todos/encryption`.

## Что читать

- `todos/encryption/01-decisions.md` (A5: DEK/KEK/KMS),
  `13-control-plane-keys.md`.
- `CONTRACT.md` §3 (`EncInfo`, `Bucket.default_enc`, `kek_id`).

## Что сделать

- `pkg/s3gw/sse`: шифрование потока сегмента.
  - Блоки plaintext по 64 KiB → AES-256-GCM.
  - Nonce = `enc_nonce(8) ‖ segment_index(2) ‖ block_index(2)`, без повторов.
  - Тег добавляется к блоку.
  - Range GET расшифровывает только нужные блоки.
  - `encrypted_size` хранится в сегменте.
- Режимы:
  - `SSE-S3`: случайный DEK объекта, обёрнут KEK бакета; KEK берётся из
    провайдера `todos/encryption` (локальный файл или KMS).
  - `SSE-C`: ключ клиента в заголовках. Храним только `key_md5`, на GET
    сверяем. Без TLS запрос отклоняется, как у AWS.
  - `SSE-KMS`: `kek_id` из заголовка. Провайдер — тот же интерфейс KMS.
- `PutBucketEncryption` / `GetBucketEncryption` задают режим по умолчанию.
- ETag: для SSE-C и SSE-KMS — не MD5 plaintext (как AWS), для SSE-S3 — MD5.
- Ротация KEK: перешифровываются только `wrapped_key` в записях объектов.
  Делается фоновым заданием по range'ям, данные не трогаются.
- Принудительное SSE-S3 для всех бакетов кластера — флаг
  `-s3-require-sse` (CONTRACT §8).

## Тесты

- `TestGCMRoundtripAndRange` (границы блоков, последний неполный блок).
- `TestTamperFails` (битый байт piece → ошибка GET, а не мусор).
- `TestSSECWrongKey`, `TestSSECRequiresTLS`, `TestKEKRotation`.
- s3-tests `sse` — в белый список.

## Приёмка

На OSD (`strings` по логам piece-store) нет фрагмента plaintext из тестового
файла. Падение пропускной способности PUT/GET ≤ 15% на AES-NI — замер в отчёт.

## Позже (не в этом шаге)

E2E-клиент в духе Storj uplink: Go-библиотека, которая шифрует до шлюза.
Шлюз хранит непрозрачные байты. Делать только по команде владельца.
