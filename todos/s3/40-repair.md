# Шаг 40 — checker + repairer (durability)

## Зачем

Placement записан (ADR A3), поэтому сам по себе он не чинится: отказ OSD
означает, что сегменты на нём недосчитываются pieces. Модель Storj такая:
- checker обходит мету и считает здоровые pieces;
- сегменты ниже порога `repair` попадают в очередь по степени риска;
- repairer восстанавливает недостающее и переписывает список pieces в
  записи сегмента.

## Что читать

- `CONTRACT.md` §3 (`Scheme.repair`, `SegmentRecord.pieces`, `repaired_unix`),
  §8 (`-s3-repair-interval`), §10.
- `pkg/client/recovery.go`: QoS-пейсинг копирования (F18).
- Статус OSD: `pkg/meta` `OSDInfo` + liveness через heartbeats/`out_time`
  (факты из шага 00).

## Что сделать

- `pkg/s3repair/checker`:
  - инкрементальный обход всех object range'ей (курсор по range хранится в
    `M/repair_cursor`);
  - на каждый сегмент: `healthy = pieces на OSD, которые up и не out`;
  - `healthy < repair` → в очередь, приоритет = `healthy - k` (меньше —
    срочнее);
  - `healthy < k` → потерянный сегмент: метрика + лог + алерт, в очередь не
    ставится;
  - inline-объекты пропускаются;
  - быстрый путь: при уходе OSD в out не ждать полного обхода. Сначала
    обходятся сегменты этого OSD (обратный индекс не делаем; помогает
    параллельный обход range'ей с ранним стартом);
  - очередь лежит в system range `sys/repairq/…` (CONTRACT §2).
- `pkg/s3repair/repairer` (на нескольких узлах, разбор очереди через CAS-лизинг
  элемента):
  - скачать k здоровых pieces (rep: один);
  - восстановить недостающие номера;
  - залить их на новые OSD: `Selector` с `exclude` = текущие OSD сегмента
    плюс failure domains;
  - CAS-обновить `SegmentRecord.pieces`. Если сегмент за это время изменился
    или удалён — отбросить залитое (уйдёт в GC).
- Пейсинг `pkg/qos`: общий бюджет repair на OSD. Приоритет — критичные
  сегменты.
- Метрики `segments_unhealthy`, `repair_queue`, `repair_bytes_total`.

## Тесты

- `TestCheckerFindsDegraded`, `TestCheckerLostSegmentAlerts`.
- `TestRepairRestoresHealth` (rep и RS).
- `TestRepairCASRaceWithOverwrite` (объект перезаписан во время repair).
- `TestRepairRespectsFailureDomains`, `TestRepairPacing`.
- Chaos: кластер из 6 OSD с потоком PUT; убить 1 OSD, дождаться восстановления
  всех сегментов; убить второй — потерь нет.

## Приёмка

На стенде: выключить узел с 10% данных и засечь время до «все сегменты
здоровы». Время и график очереди — в отчёт.
