# Шаг 31 — multipart upload

## Зачем

Без multipart не работают большие файлы (> 5 GiB), а также `aws s3 cp` с
файлами > 8 MiB (по умолчанию), rclone и restic. Модель — Storj: части
становятся сегментами pending-объекта, Complete — только операция над метой,
данные не копируются.

## Что читать

- `CONTRACT.md` §2 (`U`, `S` с `part`), §3 (`UploadRecord`, `PartInfo`,
  `SegmentRecord.part_md5`).

## Что сделать

- `CreateMultipartUpload`:
  - `UploadRecord` + PENDING-объект; `UploadId` = base64url(`StreamID`);
  - метаданные, SSE, checksum-алгоритм берутся из запроса.
- `UploadPart`:
  - часть 1..10000, размер 5 MiB..5 GiB (последняя — любая);
  - часть режется на сегменты `S‖…‖part‖index`;
  - повторная загрузка того же номера заменяет часть, а старые сегменты
    уходят в GC;
  - `PartInfo` пишется в `UploadRecord` под CAS.
- `UploadPartCopy` (с `x-amz-copy-source-range`): читает исходный объект и
  пишет новую часть. Оптимизация (переиспользовать сегменты без копирования)
  — только при выровненных границах, иначе копия.
- `CompleteMultipartUpload`:
  - проверка списка частей (порядок, ETag, минимальный размер);
  - одна batch: объект COMMITTED, лишние части удалены, `plain_offset`
    сегментов пересчитан;
  - ETag = `md5(md5_1‖…‖md5_n)-n`;
  - ответ 200 с пробелами-keepalive в теле, если Complete длится > 10 с
    (поведение AWS).
- `AbortMultipartUpload`, `ListParts`, `ListMultipartUploads` (с prefix,
  delimiter, маркерами).
- Брошенные загрузки: `expires` у pieces = `created + 7d`; чистка `U`-записей
  — в шаге 41/51.
- `x-amz-checksum-*` для частей и составной checksum (`…-N`) у Complete.

## Тесты

- `TestMultipartBasic`, `TestReplacePart`, `TestCompleteWrongETag`,
  `TestCompleteSkipsParts`, `TestAbortFreesSegments`, `TestRangeAcrossParts`.
- `TestListUploadsDelimiter`.
- s3-tests: группа multipart — в белый список.

## Приёмка

`aws s3 cp` файла в 20 GiB туда и обратно, `sha256sum` совпадает. `restic
init/backup/check` на бакет. Белый список зелёный.
