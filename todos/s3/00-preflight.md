# Шаг 00 — подготовка: ветка, сверка фактов, внешний харнесс

Код не меняется. Цель — рабочая ветка, подтверждённые факты о коде, на
которые опираются шаги, и рабочий запуск внешних тестов совместимости.

## 1. Ветка

1. Выполни `git status --short`. Если есть незакоммиченные файлы, которые сделал не ты, —
   остановись и попроси пользователя разобраться.
2. `git switch -c feat/s3` от текущего `master`.
3. Прогони проверки из правила 7 README. Если что-то красное ДО твоих правок —
   запиши в отчёт и остановись.

## 2. Сверка фактов

Подтверди каждый факт по исходникам и запиши в `todos/s3/facts.md` таблицу
«№ → файл:строка → подтверждено / опровергнуто / как на самом деле».

| № | Утверждение |
|---|---|
| F1 | `pkg/object/object.go`: `OID` — uint64, `NilOID = 0`, `SizeShift = 22` (4 MiB), размер объекта задан константой при компиляции |
| F2 | `pkg/store`: один файл на объект в плоском каталоге, имя — 16 hex. In-RAM индекс `objMeta` (`meta.go`) пересобирается в `Load()` из `ReadDir`. Экспортируемого API листинга нет |
| F3 | `pkg/store`: чексумма данных при чтении не проверяется. crc32c есть только в intent-логе (`intent.go`) и в журнале (`pkg/journal`) |
| F4 | `pkg/sdsnet/protocol.go`: `Version = 3`; опкоды `OpPing..OpBatch` занимают 0..10; `MaxPayload = 4<<20`; статусы занимают 0..10 (`StatusNoSpace` — последний); биты хэндшейка `capBatch = 1`, `capBatchAnyOrder = 2` |
| F5 | `pkg/sdsnet/server.go`: `Backend` (стр. ~27-46) + опциональные расширения через утверждение интерфейса (образец — `statInfoer`); диспетчер опкодов — `switch h.Op` (~1341, ~1404) |
| F6 | `pkg/sdsnet/server.go`: `SetMinEpoch` фенсит **все** опкоды, включая чтение, ответом `StatusStale` |
| F7 | `pkg/osd/osd.go`: `objectBackend` (~528) адаптирует `store.Store` к `sdsnet.Backend`; имя экспорта игнорируется; OSD поднимает `SetMinEpoch` при новой карте (~312) |
| F8 | `pkg/placement`: `Snapshot.Lookup(oid, dst)` / `Row(pg)` / `LiveOSDs()`; PG = hash(OID) & mask. Нет API «выбрать N OSD для произвольного 64-битного seed в обход PG» — запиши, как его получить (через `crush` `DoRule` с seed) |
| F9 | `pkg/replication.Replicator.fanout`: W из N, хвост дописывается в фоне ~2 с. Можно ли переиспользовать для long-tail (отмена хвоста через ctx) |
| F10 | `pkg/meta.Store`: `Get/Put(casRev)/Delete/List/Watch`. `RaftStore` держит весь KV в RAM и снапшотит JSON целиком каждые `raftSnapshotThreshold` записей. Запиши значение порога и лимит размера сообщения транспорта |
| F11 | `RaftStore.Delete` с `cas == 0` — безусловное удаление, а `DirStore` с `cas >= 0` — условное. Это расхождение важно для `s3root` |
| F12 | `cmd/unistord/admin.go`: stdlib `ServeMux` с шаблонами `"METHOD /path/{x}"`; `bearerGate` в `exports.go`; `jsonError` пишет plain text |
| F13 | `cmd/unistord/jobs.go`: асинхронные задания в meta (`importjobs`) с SSRF-guard (`ssrf.go`). Годится ли как образец для `/v1/s3/*/run` |
| F14 | `pkg/tlsconf`: «планы» (`data`, `raft`, `nbd`, `admin`) — как добавить план `s3` (список и места регистрации) |
| F15 | `pkg/qos.Limiter`: двухосевой token bucket (IOPS, B/s); как его создают на том — образец для лимитов аккаунта |
| F16 | `go.mod`: нет `cockroachdb/pebble`, нет `klauspost/reedsolomon`; `google.golang.org/protobuf` и `google/uuid` есть |
| F17 | `pkg/store` io_uring/O_DIRECT (`asyncio.go`, `direct.go`): какие функции/типы можно вызвать из другого пакета без копирования кода (экспортированы ли) |
| F18 | `pkg/client/recovery.go`: копирование объекта QoS-пейсингом — образец для repair-пейсинга |
| F19 | `pkg/store/deviceid.go`: `DeviceID`, `ValidateDeviceID` — что из этого переносится в суперблок devstore (шаг 05), а что остаётся для `-data-dir` |
| F20 | `pkg/iouring`: `Ring`/`Op` работают с fd блочного устройства, открытого `O_DIRECT` (Linux). Нет ли допущений «fd — обычный файл» (fallocate, размер через fstat) |
| F21 | `golang.org/x/sys/unix`: есть `BLKGETSIZE64`, `BLKSSZGET`, `BLKDISCARD` (уже в go.mod) |
| F22 | pebble (версия из ADR): полный список методов `vfs.FS` и `vfs.File`; вызывает ли pebble `Link` (ingest), `ReuseForWrite` (WAL recycling) и при каких опциях; recyclable-формат WAL включён по умолчанию? |
| F23 | `todos/enroll`: статус шагов 02–05 в master (learner'ы, `ChangeMember`, `-join`). Если не сделаны — шаг 20d блокирован, сообщи пользователю |

## 3. Внешний харнесс (только запуск, без кода)

Поставь и запиши в `facts.md` точные команды и версии:

1. **ceph/s3-tests** (Python, tox). Склонируй в `/tmp/s3-tests`, не в репозиторий.
   Подготовь `s3tests.conf`-шаблон для `localhost:9000`.
2. **minio/mint** (Docker-образ), если есть Docker. Если нет — запиши «нет».
3. **minio/warp** (Go-бинарь) для бенчмарков.
4. **MinIO server** как эталон. Прогони s3-tests и warp против него, чтобы
   харнесс точно работал. Результаты сохрани в `todos/s3/results/00-minio-baseline/`:
   число pass/fail s3-tests и summary warp `mixed`.

## Приёмка

- Ветка `feat/s3` создана, проверки зелёные.
- `facts.md` заполнен.
- Харнесс проверен на MinIO.
- Отдельный коммит `todos: s3 — сверка фактов и харнесс`.

Если опровергнут любой из F4–F8, F10, F20 или F22, напиши пользователю до
шага 01: на них стоят CONTRACT §6/§11 и шаги 05/06/11/20.
