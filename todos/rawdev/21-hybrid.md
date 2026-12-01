# Шаг 21 — гибрид: мета и журнал на быстром устройстве, данные на HDD

## Зачем

Это аналог `block.db`/`block.wal` у BlueStore и `--hybrid` у Vitastor (там на
HDD: pblock 1 MiB, журнал 1 GiB, `throttle_small_writes`). Заменяет шаг 0 из
`todos/tiered-storage.md` (`JournalDir`) для devstore-OSD.

## Что сделать

- `osd format <hdd> -fast <nvme-partition>`: суперблок HDD ссылается на UUID
  fast-устройства, где лежат журнал и мета-лог этого OSD. Суперблок
  fast-устройства ссылается обратно. Несовпадение пары → fatal.
- Buffered-записи (D4) идут в журнал на fast-устройстве, флашер пишет на HDD
  последовательно.
- Throttle мелких записей при заполнении журнала (как
  `throttle_small_writes`).
- Spillover запрещён: переполнение fast → backpressure, а не перенос меты на
  HDD (урок BlueFS spillover). Метрика и алерт.
- Одно fast-устройство обслуживает несколько HDD-OSD — разделы на нём
  создаёт `osd format`.

## Тесты

- Chaos simdisk с двумя устройствами: потеря питания по-разному на каждом.
- `TestFastPairMismatchFatal`, `TestHybridBackpressure`.

## Приёмка

Бенч на HDD + NVMe: 4K randwrite QD32 — порядок выше чистого HDD, 1M seq ≈
скорость HDD.
