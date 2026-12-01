# Шаг 20 — версии объекта, unstable/stable, commit/rollback (OSD-сторона EC и primary-copy)

## Зачем

`todos/plan-ec.md` (E2) требует от OSD:
- версионных записей;
- невидимых для чтения unstable-версий;
- `OpWriteV`, `OpCommit`, `OpRollback`, `OpStatVersion`;
- GC осиротевших unstable;
- резерва журнала под commit.

`claude-speedup/06-primary-copy.md` требует версий на объект. Закладываем это в
формат меты сразу (D3), а здесь включаем.

## Что сделать

- Мета-записи с флагом `STABLE` (реплицированные пулы — сразу стабильные, как
  `BS_OP_WRITE_STABLE`) и без него (EC). Записи `COMMIT{oid, version}` и
  `ROLLBACK{oid, version}` (CONTRACT §4).
- Чтение видит только стабильные версии. `StatVersion` → (max stable, max
  unstable).
- Unstable-запись — всегда новая версия (buffered или redirect, **никогда
  intent на место**: на месте лежат стабильные данные).
- Commit — только мета-запись в group commit, без отдельного flush (урок
  plan-ec §1.8).
- Rollback освобождает места версии. Повторный rollback и rollback уже
  стабильной версии → `EBUSY` (урок Vitastor a788add, 0a04494, 2618e55).
- Резерв журнала и меты под commit/rollback: unstable-запись принимается,
  только если резерв на её commit есть (CONTRACT §3).
- GC unstable старше `-store-unstable-ttl` (по умолчанию 10 мин), с метрикой.
  Решение о rollback принимает клиент или primary, OSD только напоминает.
- Протокол — по `todos/plan-ec.md` §3.3 (v4). Если plan-ec ещё не начат, этот
  шаг реализует только стор и тесты, без sdsnet-опкодов.

## Тесты

- Chaos simdisk с конфигурацией «двухфазные записи» (как 24 конфигурации
  Vitastor: v × commit-режим × csum × instant/two-phase), `-count=1000`.
- `TestUnstableInvisible`, `TestCommitIdempotent`, `TestRollbackOverStableEBUSY`.
- `TestRollbackChainToZero` (урок 376237b), `TestCommitReserveUnderFull`,
  `TestCompactionWithUnstableBetweenCommits` (урок 606dd82).

## Приёмка

Chaos чистый. Бенч commit p99 в отчёте.
