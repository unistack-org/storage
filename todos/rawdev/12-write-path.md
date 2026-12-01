# Шаг 12 — путь записи: intent, buffered, redirect; immediate и group commit

## Зачем

Скорость записи — главная цель переезда. Каждая запись должна идти по самому
дешёвому пути, который при этом сохраняет семантику блочного устройства
(таблица D4 ADR).

## Что читать

- `01-adr.md` D4, D5, D6. `CONTRACT.md` §4, §5.
- `pkg/store/intent.go`: та же идея intent-записи с crc; переиспользовать
  формат мышления, не код.

## Что сделать

Пакет `pkg/blockstore`, шард (D6) — горутина-владелец с циклом
`collect → plan → submit → reap → ack`.

1. **Классификация записи** (`plan`):
   - выровнена по `logical_block_size` и `len ≤ atomic_unit` (4K всегда) и
     слот уже выделен → **intent**;
   - `len == pblock` и выровнена по pblock → **redirect**;
   - слот пуст → выделить pblock, писать **redirect** с нулевым остальным
     (bitmap `Written`);
   - иначе → **buffered**: данные и мета-запись одной записью в журнал
     устройства, ack; флашер переносит данные на место.
   
   Невыровненные по 4K клиентские записи не ожидаются (NBD/VDUSE шлют 4K). Если
   такая пришла — buffered с RMW, метрика `unaligned_writes`.
2. **Intent:**
   - данные на место и мета-запись `INTENT{oid, off, len, crc, version}` в
     мета-лог подаются в одном батче;
   - ack после обоих завершений и, в режиме flush, после flush'а батча.
3. **Redirect:** данные в новый pblock, затем (LINK) мета-запись `BIG{slot →
   pblock}`. Старый pblock освобождается только после commit мета-записи
   (`Namespace.Free` по LSN).
4. **Buffered + флашер:**
   - флашер — фоновая часть цикла шарда с бюджетом на тик;
   - переносит данные из журнала на место пачками, по возможности
     последовательно;
   - после переноса пишется мета-запись, место журнала освобождается;
   - backpressure: если журнал заполнен больше чем на `X%`, новые buffered
     записи ждут. Резерв под commit не трогается (CONTRACT §3).
5. **Durability** (D5):
   - `immediate`: ack после завершения;
   - `flush`: батч закрывается по размеру, по `-store-batch-wait` (≤ 100 мкс)
     или по `Sync`; один flush на батч;
   - `Sync()` = закрыть батч + flush, **без** drain/flatten (сейчас drain — F4).
6. **FUA от гостя** (`FlagsFUA`): в `immediate` ничего лишнего; в `flush` —
   запись с `RWF_DSYNC`, если устройство поддерживает FUA, иначе батч с flush.
7. **WriteZeroes/TRIM:**
   - целые pblock'и → мета-запись «слот пуст» + `Discard` (фоном, пачками);
   - часть pblock → запись нулей (intent или buffered);
   - sparse-нули с точки зрения чтения = пустой слот.
8. **Remove:** мета-запись `DELETE`, освобождение всех pblock после commit,
   `Discard`. Идемпотентно. Урок Vitastor (72620eb, dde78a4): удаление поверх
   неподтверждённых записей ждёт их или корректно их отменяет. Тест обязателен.
9. **ENOSPC:** `ErrNoSpace` до записи, а не посреди батча. Резерв для
   компакции и commit. Урок Vitastor (d2ac8e3, 08f21ed): ENOSPC во время
   commit не должен вешать шард.

## Тесты

- Chaos на simdisk (`-count=1000`, все геометрии: write-back/through,
  atomic 4K/16K/64K, FUA да/нет):
  - смешанная нагрузка intent/buffered/redirect/TRIM/Remove/Sync, потеря
    питания → проверка по эталону;
  - отдельно: «подтверждённое после Sync всегда на месте».
- `TestClassify`: таблица путей по (len, off, слот, геометрия).
- `TestRemoveOverUnsynced`, `TestENOSPCDuringCommitNoHang`,
  `TestJournalBackpressure`.
- `TestBatchMembersWaitOwnFlush`.
- `TestZeroAllocWritePath` (0 allocs/op).
- Микробенч из шага 00 (`storebench`) — сравнение с эталоном `pkg/store` в
  отчёт:
  - 4K randwrite QD1/QD32/QD128 в `immediate` и `flush`;
  - 128K/1M seq write;
  - WA по `diskstats`.

## Приёмка

Chaos чистый. Микробенч:
- 4K randwrite QD1 p50 — **не хуже чем на 30% быстрее** эталона `-commit
  none -direct` и в 2+ раза быстрее `-commit journal`;
- WA 4K ≤ 1.15;
- WA 1M ≤ 1.05.

Иначе остановись и сообщи с профилем.
