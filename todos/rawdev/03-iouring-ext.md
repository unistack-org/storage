# Шаг 03 — `pkg/iouring`: операции для сырого устройства

## Зачем

Сейчас ring умеет только READ/WRITE(_FIXED). Каждый I/O проходит два
горутинных хопа (канал до submit-горутины, completion-горутина, WaitGroup), а
это ~10% CPU в профиле randread. Для сырого устройства нужны flush, FUA,
discard, связанные операции и подача без хопов из горутины-владельца шарда
(D6).

## Что сделать

1. **Опкоды:**
   - `FSYNC` (с `IORING_FSYNC_DATASYNC`), на блочном устройстве это flush
     кэша;
   - `rw_flags` для WRITE: `RWF_DSYNC` (FUA, где есть), `RWF_ATOMIC` (опция,
     D4), `RWF_NOWAIT`;
   - discard: `IORING_OP_URING_CMD` с `BLOCK_URING_CMD_DISCARD`, если ядро
     поддерживает (≥ 6.12). Иначе fallback `ioctl(BLKDISCARD)` в
     фоне-воркере;
   - `IOSQE_IO_LINK` — цепочки «данные → мета» там, где порядок нужен.
2. **Registered file** для fd устройства и registered buffers. Учти:
   `io_uring_register` на текущем хосте отклоняется (docs/PREALLOC_COMPARISON.md)
   — нужен fallback и метрика.
3. **Режим владельца:** API `Ring.Submit(ops)` и `Ring.Reap(fn)` без внутренних
   горутин, для вызова из одной горутины-шарда (batch submit, poll
   completion'ов в том же цикле). Старый режим (с горутинами) остаётся для
   `pkg/store`.
4. **Опционально:** `IORING_SETUP_IOPOLL` (polled completions для O_DIRECT на
   NVMe с poll queues) и `SQPOLL`. Оба выключены по умолчанию.
5. Fallback для не-Linux: pread/pwrite/fdatasync с той же семантикой (для
   тестов на macOS).

## Тесты

- `TestFsyncOp`, `TestDSYNCFlag`, `TestLinkedOrder`, `TestDiscardFallback`.
- `TestOwnerModeNoGoroutines`: число горутин не растёт под нагрузкой.
- Linux-only на loop-устройстве (пропуск без прав).
- Бенч: 4K write QD1/QD32 владельцем против старого режима. Цель — минус
  горутинные хопы в профиле.
- Существующие гейты (`pkg/store` asyncio, sdsnet) не регрессируют.

## Приёмка

Проверки зелёные, бенч в отчёте.
