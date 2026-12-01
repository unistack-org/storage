# Шаг 41 — GC: bloom-retain, trash, TTL, брошенные загрузки

## Зачем

DELETE и перезапись удаляют только мету (ADR A6). Pieces остаются: от старых
версий, отменённого long-tail, брошенных multipart и неудачных repair. Их
надо надёжно вычищать, не рискуя живыми данными. Модель Storj:
- каждому OSD периодически отправляется bloom-фильтр живых pieces;
- всё, чего нет в фильтре и что старше среза, уходит в trash;
- окончательное удаление — после grace.

## Что читать

- `CONTRACT.md` §6 (`OpRetain`, `OpTrashRestore`), §8 (`-s3-gc-interval`,
  `-s3-trash-grace`).
- `pkg/piecestore.Retain/RestoreTrash` (шаг 10).

## Что сделать

- `pkg/bloom`: свой bloom-фильтр.
  - Формат: `version ‖ k_hashes ‖ seed ‖ bits`.
  - Хеши — xxhash с seed (уже в go.mod).
  - Размер под FPR 1–10%: ложноположительные значат только «мусор переживёт
    цикл», это безопасно.
- `pkg/s3gc`:
  1. `created_before = now - 2 × max(загрузка сегмента)`. Pieces, рождённые
     после старта обхода, фильтр не защищает, поэтому они под защитой этого
     среза.
  2. Обход всех range'ей (снапшот pebble, консистентный на момент начала):
     для каждого piece каждого сегмента — `filter[osd].Add(piece_id)`.
     Сюда входят PENDING-объекты и незавершённые multipart.
  3. Отправка `OpRetain` каждому OSD. Если OSD не получил фильтр, он ничего
     не удаляет — это безопасная сторона.
  4. Предохранители:
     - если обход прерван или хоть один range не прочитан — фильтры не
       отправлять никому;
     - если OSD отправил в trash больше `X%` своих pieces — пауза GC и алерт.
- Брошенные PENDING-объекты и `U`-записи старше `expires`: удаление меты.
  Pieces заберёт следующий цикл retain.
- Истёкшие по TTL pieces piece-store убирает сам (шаг 10).
- `POST /v1/s3/gc/run`, `OpTrashRestore` через admin
  (`POST /v1/s3/gc/restore?after=`, CONTRACT §9) — для аварийного отката.

## Тесты

- `pkg/bloom`: FPR в пределах расчёта, сериализация.
- `TestRetainNeverDeletesLive` — property-тест: случайные put/delete/
  multipart/repair параллельно с GC, после N циклов каждый живой объект
  читается.
- `TestRetainSkipsOnPartialWalk`, `TestTrashRestore`, `TestRetainGuardRatio`.
- `TestAbandonedMultipartCollected`.

## Приёмка

Стенд: записать 1 TB, удалить 50%. Через `gc-interval + grace` занятое место
на OSD ≈ живые данные × схема (±5%). В отчёт.
