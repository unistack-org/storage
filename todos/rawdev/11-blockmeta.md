# Шаг 11 — мета блока: индекс в RAM + log-structured мета-область

## Зачем

На сыром устройстве нет readdir. Поэтому существование объекта, его слоты
pblock, версии и чексуммы нужно хранить долговечно (факт F8/D3 ADR). Делаем как
store v3 у Vitastor: всё в RAM, на диске — лог записей фиксированного формата
с компакцией. Не RocksDB/pebble (урок BlueStore).

## Что читать

- `CONTRACT.md` §4 (формат мета-записей).
- `01-adr.md` D2, D3, D7.
- Vitastor `src/blockstore/blockstore_heap.h` (типы записей `BIG_WRITE`,
  `SMALL_WRITE`, `INTENT_WRITE`, `BIG_INTENT`, `DELETE`, `COMMIT`, `ROLLBACK`,
  флаг `STABLE`) — только как образец, код не переносить (лицензия VNPL).

## Что сделать

Пакет `pkg/blockstore/meta`:

```go
type Index struct{ ... }  // один на шард (D6), без глобального mutex
func (x *Index) Get(oid uint64) (*Entry, bool)
func (x *Index) Apply(rec Record)            // применение записи (и при replay, и вживую)
type Entry struct {
    Version uint64; Flags uint32
    Slots   []uint32          // номер pblock или 0 = пусто
    Written []uint64          // bitmap записанных 4K (если pblock > 4K)
    CSums   []uint32          // если включены
}
```

- **Мета-лог** — namespace `blocks`, регион `meta`:
  - записи упакованы в мета-блоки по 4K, у каждого блока заголовок `{magic,
    lsn_first, lsn_last, crc32c}`;
  - запись = `{type, lsn, oid, version, payload, crc32c}` (CONTRACT §4);
  - подача — батчами из шарда, вместе с данными. `IOSQE_IO_LINK` ставится
    там, где порядок «данные → мета» обязателен (redirect).
- **Компакция:**
  - для мета-блока ведутся `used/garbage` (запись становится мусором, когда
    у объекта есть более новая стабильная запись);
  - блок с `garbage > 50%` переписывается: живые записи — в текущий хвост,
    затем блок освобождается;
  - урок Vitastor (b51c052, 606dd82): компакция обязана сохранять версии и
    не пропускать стабильные перезаписи. Тесты на это — ниже;
  - урок c2b5118: при компакции нужен flush данных до освобождения старых
    мест.
- **Чекпоинт индекса** раз в N записей или T секунд. Recovery = чекпоинт +
  проигрывание лога. Для intent-записей — recheck crc (D4) **с пропуском
  записей нулевой длины** (урок 30a90e5/357dab2).
- **Объём:**
  - без чексумм ≈ 40 МБ/ТБ при 128K pblock;
  - с crc32c/4K ≈ +1 ГБ/ТБ.

  При старте считается и проверяется против `-store-meta-mem-limit`.
  Превышение → отказ старта с объяснением.
- Опция `-store-skip-corrupted-meta` — аварийный старт с пропуском битых
  записей (аналог `skip_corrupted_meta_entries` Vitastor), с громким логом.

## Тесты

- `TestApplyReplayEqual`: живой индекс = индекс после replay.
- Chaos на simdisk (`-count=500`): потеря питания посреди батча и посреди
  компакции → индекс совпадает с эталоном подтверждённого.
- `TestCompactionKeepsVersions`, `TestCompactionStableOverwrite`,
  `TestCompactionFlushesDataFirst`.
- `TestRecheckIntentTorn`: рваная intent-запись → старая версия, нет паники.
- `TestRecheckSkipsZeroLen`.
- `TestMetaMemLimit`.
- Бенч: 1M Apply/с на шард, replay 100M записей ≤ T (зафиксировать T в отчёте).

## Приёмка

Проверки и chaos зелёные, бенч в отчёте.
