# Шаг 51 — lifecycle: expiration, noncurrent, abort multipart, transition

## Зачем

Нужна автоматическая чистка (аналог Swift `X-Delete-At` и TTL Storj) и
перенос холодных данных на дешёвый пул (HDD, RS), что связано с
`todos/tiered-storage.md`.

## Что сделать

- `PutBucketLifecycleConfiguration` / `Get` / `Delete`: XML AWS.
  Поддерживается:
  - `Filter`: `Prefix`, `Tag`, `And`, `ObjectSizeGreaterThan/LessThan`;
  - `Expiration`: `Days`, `Date`, `ExpiredObjectDeleteMarker`;
  - `NoncurrentVersionExpiration` (`NoncurrentDays`,
    `NewerNoncurrentVersions`);
  - `AbortIncompleteMultipartUpload`;
  - `Transition` / `NoncurrentVersionTransition` с `StorageClass`.
  Неизвестные элементы → `MalformedXML`.
- `StorageClass` → пул и схема: флаг `-s3-storage-classes` (CONTRACT §8).
  Класс объекта хранится в `ObjectRecord.storage_class`. `PUT` с
  `x-amz-storage-class` пишет сразу в нужный пул. Неизвестный класс →
  `InvalidStorageClass`.
- Исполнитель `pkg/s3lifecycle`:
  - инкрементальный обход range'ей (курсор как у checker);
  - действия — batch'и меты;
  - transition = перекодирование сегментов в новую схему и пул (через
    `pkg/segment`), затем CAS-замена `SegmentRecord`. Старые pieces уходят в
    GC;
  - уважает Object Lock (шаг 50).
- `x-amz-expiration` в ответах PUT/HEAD.
- Объекты с `expires_unix` (собственное расширение для Swift `X-Delete-At`,
  шаг 60) обрабатываются тем же исполнителем.

## Тесты

- `TestExpirationDays` (часы подменены), `TestNoncurrentNewerVersions`,
  `TestAbortIncompleteMPU`.
- `TestTransitionReencodes` (rep:3 → rs:4/2, объект читается, место
  уменьшилось после GC).
- `TestLifecycleRespectsLock`.
- s3-tests `lifecycle` — в белый список.

## Приёмка

Белый список зелёный. На стенде 1 TB переезжает transition'ом с SSD-пула на
HDD-пул без ошибок чтения во время переезда.
