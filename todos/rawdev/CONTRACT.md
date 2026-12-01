# CONTRACT — rawdev: раскладка устройства, мета-записи, флаги, протокол

Единственный источник истины по форматам devstore и блочного стора. Его же
использует `todos/s3` (ссылка из `todos/s3/CONTRACT.md` §11). Менять — только
в шаге 01 с согласия владельца.

## 1. Раскладка устройства

На устройстве нет ФС. На ФС узла ничего не создаётся.

```
[0 .. 64 KiB)            суперблок A
[64 KiB .. J)            журнал устройства (кольцо; по умолчанию min(1 GiB, 0.5% размера); на NVMe-only достаточно 64 MiB)
[J .. size-64 KiB)       пространство экстентов (AU, по умолчанию 64 KiB), делится namespace'ами динамически
[size-64 KiB .. size)    суперблок B (копия)
```

В гибриде (шаг 21) журнал и мета-лог HDD-OSD лежат на fast-устройстве. В
суперблоках обоих устройств записан UUID пары.

## 2. Суперблок (4 KiB, big-endian, crc32c в конце)

`magic "UNISTDEV" | version u32 | au_size u32 | pblock_size u32 | csum_type u8 | csum_block u32 | dev_uuid[16] | cluster_uuid[16] | osd_id i32 | size u64 | logical_block u32 | atomic_unit u32 | journal_dev_uuid[16] (нули = на этом устройстве) | journal_off u64 | journal_len u64 | ckpt_ptr u64 | format_unix i64 | crc32c u32`

`unistorctl osd format <dev> [-force] [-osd-id N] [-au 65536] [-pblock 131072] [-csum crc32c/4096|none] [-journal-size N] [-fast <dev>]`

- Без `-force` команда отказывается работать, если на устройстве есть
  сигнатура ФС, LVM, mdraid или наш суперблок.
- `unistord` не форматирует никогда.
- По умолчанию `-pblock`: 131072 для `rotational=0`, 1048576 для
  `rotational=1`.

## 3. Namespaces и журнал

| Имя | Потребитель | Содержимое | Резерв / потолок |
|---|---|---|---|
| `blocks` | `pkg/blockstore` | pblock'и объектов + регион `meta` (мета-лог, чекпоинты индекса) | `-store-reserve` (по умолчанию 1%) / — |
| `pieces` | S3 `pkg/piecestore` | сегменты лога по 256 MiB + чекпоинты индекса | — / — |
| `metafs` | S3 `pkg/devfs` → pebble | файлы pebble | `-metabase-reserve` (по умолчанию 2%) / — |

Журнал устройства:
- запись = `pkg/journal`-формат (seq, len, crc32c) + `{ns u8, type u8,
  payload}`;
- group commit;
- **резерв `commit_reserve`** (по умолчанию 4 MiB или 1% журнала, что больше)
  доступен только записям `COMMIT`/`ROLLBACK`/`DELETE` и компакции.

## 4. Мета-записи блока (мета-лог namespace `blocks`)

Мета-блок 4 KiB: `{magic u32, lsn_first u64, lsn_last u64, count u16, crc32c u32}` + записи.

Запись: `{size u16, type u8, flags u8, lsn u64, oid u64, version u64, payload…, crc32c u32}`

| type | Имя | payload | Смысл |
|---|---|---|---|
| 1 | `BIG` | `slot u16, pblock u32, written_bitmap[], csums[]` | слот → новый pblock (redirect или первая запись) |
| 2 | `SMALL` | `slot u16, off u32, len u32, journal_loc u64, csums[]` | buffered-запись: данные в журнале |
| 3 | `INTENT` | `slot u16, off u32, len u32, crc u32, csums[]` | запись на место; при recovery recheck crc |
| 4 | `FLUSHED` | `slot u16, off u32, len u32` | данные SMALL перенесены на место |
| 5 | `ZERO` | `slot_from u16, slot_to u16` | слоты пусты (TRIM целых pblock) |
| 6 | `DELETE` | — | объект удалён |
| 7 | `COMMIT` | — | версия стала стабильной |
| 8 | `ROLLBACK` | — | версия отменена |
| 9 | `CKPT` | `ptr u64, len u32` | чекпоинт индекса |

`flags`:
- `0x01 STABLE` (запись сразу стабильная — реплицированные пулы);
- `0x80 GARBAGE` (только в RAM, на диск не пишется).

## 5. Флаги демона `unistord`

| Флаг | По умолчанию | Смысл |
|---|---|---|
| `-data-dev` | — (повторяемый) | сырое устройство OSD (`/dev/disk/by-id/…`; файл — только для тестов) |
| `-store-commit` | `auto` | `auto` / `immediate` / `flush`; `immediate` на write-back кэше — отказ без `-force` |
| `-store-batch-wait` | `50us` | максимальное ожидание закрытия батча в режиме `flush` |
| `-store-shards` | ядра из `-cpus` | шарды блочного стора |
| `-store-meta-mem-limit` | `0` (= 25% RAM) | предел RAM меты; превышение — отказ старта |
| `-store-reserve` | `1%` | резерв namespace `blocks` |
| `-store-unstable-ttl` | `10m` | напоминание/GC unstable-версий |
| `-store-skip-corrupted-meta` | `false` | аварийный старт с пропуском битых мета-записей |
| `-store-iopoll` | `false` | IOPOLL-ring (нужны poll queues NVMe) |

## 6. Протокол sdsnet (биты и статусы, без смены версии)

| Что | Значение | Смысл |
|---|---|---|
| бит `capImmediateCommit` | 16 | OSD подтверждает запись только после её долговечности; клиент не шлёт `OpSync` на PG, где бит есть у всех реплик |
| `StatusCorrupt` | 16 | несовпадение чексуммы при чтении (тот же номер в `todos/s3/CONTRACT.md` §6) |

Биты 4 и 8 заняты S3 (`capPiece`, `capRange`). Опкоды версий — по
`todos/plan-ec.md` §3.3.
