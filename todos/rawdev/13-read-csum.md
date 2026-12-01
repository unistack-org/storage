# Шаг 13 — путь чтения и чексуммы

## Что сделать

- **Чтение:**
  - мета из RAM;
  - слот пуст или 4K не записан (`Written`) → нули без I/O;
  - данные в буферном журнале и ещё не перенесены → чтение из журнала
    (оверлей по мета-записи);
  - иначе — одно чтение на непрерывный участок pblock'а. Чтение, которое
    пересекает несколько pblock'ов, подаётся батчем.
- **Без копий:** чтение прямо в буфер вызывающего (registered buffers sdsnet
  или VDUSE), выравнивание по `logical_block_size`. Невыровненный буфер →
  bounce из пула шарда, метрика.
- **Чексуммы** (D7):
  - проверка на каждом чтении по csum-блокам, которые попали в диапазон.
    Частичное чтение csum-блока читает весь csum-блок (цена 32K на HDD);
  - несовпадение → `ErrCorrupt` → `StatusCorrupt` в sdsnet (новый статус,
    CONTRACT §6). Клиент (`pkg/client` read path) пробует следующую реплику
    и ставит объект в очередь recovery;
  - урок Vitastor (625d5b7): punch/TRIM обязан обновить чексумму записи;
    (f3e047f): нулевая запись заполняет csum-слот.
- **Scrub-примитив:** `VerifyObject(oid)` — прочитать и проверить все
  записанные csum-блоки. Фоновый scrub по всему устройству с QoS (`pkg/qos`)
  включает шаг 30/40 или отдельная задача владельца.
- **Read-ahead** не делаем: он есть в VDUSE (`pkg/vduse/readahead.go`).

## Тесты

- `TestReadHolesZeroNoIO` (счётчик I/O = 0).
- `TestReadOverlayFromJournal`.
- `TestCsumDetectsFlip` (simdisk портит байт) → `ErrCorrupt`.
- `TestTrimUpdatesCsum`.
- `TestZeroAllocReadPath`.
- Client: `TestReadFailoverOnCorrupt` (реплика с порчей → чтение с другой +
  recovery).
- Микробенч: 4K randread QD1/QD128 и 1M seq read с csum `none` и `crc32c/4K`
  против эталона.

## Приёмка

- 4K randread QD1 p50 не хуже эталона.
- 1M seq read ≥ эталона.
- Цена csum crc32c/4K ≤ 5% на randread и ≤ 10% на randwrite — иначе сообщи.
