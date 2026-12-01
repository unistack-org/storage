# Шаг 15 — devstore-OSD для блока, шарды по ядрам, immediate commit для клиента

## Что сделать

1. **`-data-dev`** (CONTRACT §5) для блока:
   - OSD на устройстве открывает namespace `blocks` → `pkg/blockstore` →
     `sdsnet.Backend`;
   - тот же OSD может обслуживать `pieces`/`metafs` для S3, если включён
     (`todos/s3`);
   - id OSD берётся из суперблока, регистрация в `osds` такая же. Файлов
     `<dir>/id`, `device` и `uuid` нет.
2. **`unistorctl osd format <dev> [-force] [-pblock 128K] [-csum crc32c/4K]`**
   (CONTRACT §2). Демон никогда не форматирует.
3. **Шарды** (D6):
   - число = `-store-shards` (по умолчанию — ядра из `-cpus` OSD);
   - sdsnet-сервер раздаёт запросы шардам по `hash(oid)` без лишних горутин:
     соединение → очередь шарда → ответ из цикла шарда.
   
   Это главный рычаг против «запрос проходит ~6 горутин» из профиля, на
   стороне OSD.
4. **`capImmediateCommit`** (CONTRACT §6):
   - OSD в режиме `immediate` объявляет бит в хэндшейке;
   - `pkg/client`: если у всех реплик PG бит есть, FLUSH гостя не шлёт
     `OpSync` (ответ сразу), а FUA-запись не требует отдельного Sync.
     Иначе — как сейчас.
   - Тест: смешанный PG (одна реплика без бита) — Sync шлётся.
5. **Метрики:**
   - `unistor_osd_store_kind{kind=file|dev}`;
   - пути записи (intent/buffered/redirect);
   - WA;
   - заполнение журнала;
   - фрагментация;
   - мета-RAM;
   - режим commit.

## Тесты

- `TestDevOSDBlockIO` (кластер из 3 devstore-OSD на файлах: volume
  write/read/snapshot/clone/vacuum/recovery).
- `TestMixedCluster` (2 файловых + 1 devstore-OSD в одном PG).
- `TestImmediateCommitSkipsSync`, `TestMixedCapSendsSync`.
- `TestShardNoGlobalLock` (бенч масштабирования по ядрам 1→8).

## Приёмка

Кластерный бенч (METHOD, бюджет M) devstore против эталона из шага 00 — в
отчёт. Цели — `40-bench.md`, промежуточный этап: randwrite 4K QD1 IOPS +30%,
QD128 IOPS +15% при том же CPU.
