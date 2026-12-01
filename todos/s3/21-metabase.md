# Шаг 21 — `pkg/metabase`: объекты, сегменты, листинг, inline

## Зачем

API меты для шлюза поверх `rangekv`. Это аналог Storj `satellite/metabase`.
В нём находятся все инварианты S3-семантики, чтобы шлюз был тонким.

## Что читать

- `CONTRACT.md` §2 (раскладка `O/S/U/C`), §3 (записи).
- `pkg/metabase/rangekv` (шаг 20).

## Что сделать

```go
type DB struct{ kv *rangekv.Client; ... }

func (db *DB) CreateBucket(ctx, b *metapb.Bucket, pool *meta.PoolRecord) error // sys/buckets/<name>, expect_absent; b.scheme = SchemeFromPool(pool) (шаг 13); пул не s3 → ErrInvalidPool
func (db *DB) GetBucket(ctx, name string) (*metapb.Bucket, error) // read-реплика
func (db *DB) DeleteBucket(ctx, name string) error                // только пустой (Scan O‖bucket limit 1)
func (db *DB) ListBuckets(ctx, account []byte) ([]*metapb.Bucket, error)

func (db *DB) BeginObject(ctx, bucket, key, opts) (Pending, error)   // O‖…‖^ver status=PENDING, expires=now+24h
func (db *DB) CommitSegment(ctx, p Pending, seg *metapb.SegmentRecord) error
func (db *DB) CommitObject(ctx, p Pending, final ObjectFields) (*metapb.ObjectRecord, error)
func (db *DB) PutInline(ctx, bucket, key string, data []byte, f ObjectFields) (*metapb.ObjectRecord, error)
func (db *DB) GetObject(ctx, bucket, key string, version uint64) (*metapb.ObjectRecord, error)
func (db *DB) Segments(ctx, obj *metapb.ObjectRecord, fromOffset uint64, fn func(*metapb.SegmentRecord) bool) error
func (db *DB) DeleteObject(ctx, bucket, key string, version uint64, versioning metapb.Bucket_Versioning) (DeleteResult, error)
func (db *DB) List(ctx, bucket string, o ListOpts) (ListPage, error)
```

Семантика (M1 — неверсионированные бакеты; версии — шаг 50):

- `CommitObject` — одна `RangeBatch`:
  - PENDING → COMMITTED;
  - удаление предыдущей COMMITTED-версии ключа и её `S`-записей (pieces
    уйдут в GC);
  - дельта `C‖bucket`.
  
  Предусловие: pending-запись не изменилась. Это защищает от двух
  параллельных PUT одного ключа: побеждает последний коммит, проигравший
  получает `ErrConflict`, и шлюз отвечает 409/повтором. В итоге поведение
  совпадает с AWS: last-writer-wins по времени коммита.
- `If-None-Match: *` (условный PUT) → предусловие `expect_absent` на
  COMMITTED-версию.
- `List`:
  - `prefix`, `delimiter`, `start_after` / `continuation`, `max_keys` (≤ 1000);
  - обход `O‖bucket‖esc(prefix)`, пропуск старых версий одного ключа через
    `SeekGE(next key)`;
  - CommonPrefixes с delimiter: после найденного префикса прыжок `SeekGE`
    за него, без перебора содержимого;
  - листинг переходит границы range прозрачно, `next` берётся из
    `RangeDesc.end`;
  - continuation-token = base64(`LKey` последнего ‖ `range gen`).
- Inline: объект размером ≤ `-s3-inline-max` пишется одной batch, без
  `BeginObject`.
- Счётчики бакета: дельты в `C‖bucket` каждого range. Итог — сумма по
  range'ям. Читает её `GET /v1/s3/buckets/{name}` и квоты (шаг 53).
- Брошенные PENDING: `expires`. Их чистит шаг 41.

## Тесты

- `TestPutGetDelete`, `TestInline`, `TestOverwriteFreesSegments` (старые
  `S`-ключи удалены в той же batch).
- `TestConcurrentPutSameKey` (без лишних версий, ровно одна COMMITTED).
- `TestIfNoneMatch`.
- `TestListDelimiter`: таблица кейсов из семантики AWS — вложенные `/`,
  `prefix` без `/`, ключи с `0x00`, unicode, max-keys.
- `TestListAcrossRanges` (искусственно 3 range'а).
- `TestContinuationStableUnderWrites`.
- `TestBucketDeleteNonEmpty`.
- Бенчмарки: `CommitObject` (3 OSD, loopback), `List` 1000 ключей из бакета в
  10M ключей (генерировать прямо в pebble, минуя кворум).

## Приёмка

Проверки зелёные. Бенчмарки в отчёте. Листинг 1000 ключей укладывается в
p99 < 20 мс на loopback, иначе сообщи.

## Не делать

Версионирование, multipart, lock — следующие шаги. Не делать HTTP.
