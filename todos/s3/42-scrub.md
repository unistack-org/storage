# Шаг 42 — scrub: фоновая проверка pieces (bitrot)

## Зачем

Узлы свои, поэтому аудиты Storj против нечестных узлов не нужны. Но тихая
порча диска реальна. Сейчас в блочном пути нет scrub совсем (факт F3). Для
S3 он обязателен: Swift auditor, у Storj — audit.

## Что сделать

- На OSD (`pkg/piecestore`): фоновый проход `Range` с проверкой crc32c
  каждого piece.
  - Скорость — `pkg/qos`; полный проход за `-s3-scrub-interval`.
  - Битый piece помечается `dead` и попадает в отчёт `corrupt` (список
    `piece_id`).
- Сверка с метой (`pkg/s3repair`, по отчёту OSD):
  - найти сегмент по `piece_id` — нужен `RootID → LKey`. Обратного индекса
    нет, поэтому OSD пишет находки в `sys/corrupt/…` (CONTRACT §2), а
    checker сверяет их при своём обходе;
  - убрать piece из `SegmentRecord.pieces` (CAS) → сегмент становится
    degraded → обычный repair (шаг 40).
- Глубокая проверка RS (выборочно): прочитать все n pieces страйпа, сверить
  паритет. Это ловит порчу, которая прошла crc (баг кодека). Включается
  флагом на пул.
- `POST /v1/s3/scrub/run`, метрика `scrub_corrupt_total`.

## Тесты

- `TestScrubFindsFlippedBit` → repair → объект читается.
- `TestScrubPacing`.
- `TestParityCheckDetectsCodecBug` (искусственно подменённый piece с
  правильным crc).

## Приёмка

Стенд: испортить `dd` 100 случайных pieces. После прохода scrub и repair все
объекты читаются, `scrub_corrupt_total = 100`.
