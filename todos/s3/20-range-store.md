# Шаг 20 — `pkg/metabase/rangekv`: pebble-range'и на OSD, primary-copy, read-реплики

## Зачем

Это фундамент всей меты (ADR A1/A2). Шаг самый рискованный в плане:
ошибка здесь означает расхождение реплик и потерю объектов. Поэтому шаг
делится на четыре коммита, и каждый принимается отдельно:

| Часть | Что |
|---|---|
| 20a | локальный range: pebble, применение `RangeBatch`, op-лог, снапшот |
| 20b | репликация primary → синхронные реплики, кворум, фенсинг |
| 20c | смена primary: peering, догон, `StatusPeering` |
| 20d | read-реплики, `min_seq`, корень `s3root` + system ranges, клиентский кэш |

## Что читать

- `CONTRACT.md` §2 (ключи), §3 (`RangeDesc`, `RootRecord`), §4, §5, §6
  (range-опкоды, `capRange`).
- `pkg/meta/raftstore.go`: только как образец Watch и обработки
  `ErrNotLeader`. Код raft сюда не тянуть.
- `pkg/replication/chaos_test.go`: образец chaos-тестов.
- `pkg/sdsnet/fence_test.go`: образец фенсинга.

## Что сделать

### 20a — локальный range

```go
type Range struct{ ... }                 // один pebble на OSD, range'и — префикс range_id в ключе
func OpenEngine(fs vfs.FS, opts EngineOptions) (*Engine, error) // один pebble.DB на OSD (не на range!); fs = devfs (шаг 06) на OSD, vfs.NewMem() на шлюзе
func (e *Engine) Range(id uint64) (*Range, bool)
func (r *Range) Apply(seq uint64, b *metapb.RangeBatch) error   // атомарно: L‖seq + мутации + M/applied_seq
func (r *Range) Get(key []byte) ([]byte, error)
func (r *Range) Scan(start, end []byte, limit int, reverse bool, fn func(k, v []byte) bool) error
func (r *Range) Snapshot(w io.Writer) error / Restore(r io.Reader) error
```

- Один `pebble.DB` на OSD, в namespace `metafs` его устройства через `pkg/devfs`.
  Каталогов на ФС нет. Физический ключ = `range_id(8) ‖ ключ из §2`.
  Так тысячи range'ей не означают тысячи LSM.
- Предусловия `expect_absent`/`expect_version` проверяются внутри
  `pebble.Batch` с `Indexed` чтением. Нарушение → `ErrConflict`, ничего не записано.
- Sync: `pebble.Sync` на batch. Групповой коммит — через встроенный в pebble
  commit pipeline. Свой батчер не писать.
- Изоляция от блока (ADR A10):
  - `Cache` = `-metabase-cache-size`, это ручная память pebble вне GC-кучи;
  - `MaxConcurrentCompactions` = `-metabase-max-compactions`;
  - запись компакций ограничивается `-metabase-io-limit` через обёртку
    `vfs.FS` на `pkg/qos`;
  - `MemTableSize` фиксирован (64 MiB).
  
  Тест `TestEngineMemoryBounded`: RSS в пределах cache + 2×memtable + 64 MiB
  под нагрузкой.

### 20b — репликация

- `rangekv.Server` — расширение sdsnet-бэкенда OSD, флаг `-metabase`. Бит
  `capRange`, опкоды 64..71.
- Primary на `OpRangeApply`:
  1. проверка `(range_id, gen, epoch)` против своего `RangeDesc` (фенсинг);
  2. seq++;
  3. `Apply`;
  4. `OpRangeReplicate` синхронным репликам параллельно;
  5. ответ после `min_size` (включая себя).
- Реплика применяет строго по порядку `seq`. Дыра → `StatusLagging` +
  запрос недостающего у primary через `OpRangeSnapshot`/лог.
- Реплика, отставшая больше чем на `L`-хвост, догоняется через полный снапшот.
- Хвост `L` обрезается, когда все синхронные реплики подтвердили seq.

### 20c — смена primary

- Кто решает: новую `RangeDesc` (больший `gen`, новый `replicas[0]`) пишет
  **владелец дескриптора**:
  - для обычного range это CAS в родительском system range;
  - для корневого range это CAS в raft `s3root/root` (обрати внимание на F11:
    использовать `casRev > 0`).
  - Инициатор — `rangekv.Coordinator`. Он работает на лидере raft (один на
    кластер) и реагирует на смену статуса OSD (out/down) в новой эпохе
    crush map.
- Peering нового primary:
  1. `OpRangeStatus` у всех синхронных реплик предыдущего `gen`;
  2. нужно минимум `min_size` ответов, иначе ждать (range недоступен — это
     явная цена ADR A1);
  3. источник — максимум `(epoch, applied_seq)`;
  4. догнать себя, затем остальных;
  5. только после этого принимать `OpRangeApply`.
- Инвариант: запись, подтверждённая клиенту, есть минимум на `min_size`
  репликах старого `gen`. Любые `min_size` ответов из `replicas` старого `gen`
  пересекаются с ними хотя бы в одной реплике. Значит, её seq не меньше
  подтверждённого, и запись не теряется. Это обоснование записать в
  doc-комментарий `Coordinator`.

### 20d — read-реплики, корень, клиент

- `read_replicas` получают поток `OpRangeReplicate` асинхронно, отдельной
  очередью на primary. Медленная read-реплика не тормозит кворум. Очередь
  переполнилась → реплика переводится на снапшот.
- `OpRangeGet/Scan` с `min_seq`:
  - реплика с `applied_seq < min_seq` отвечает `StatusLagging`;
  - `min_seq = 0` — разрешено любое отставание.
- `rangekv.Client`:
  - resolve ключа: корень из raft (кэш + Watch `s3root`), затем
    `sys/ranges` (кэш), затем range;
  - устаревший дескриптор (`StatusStale`) → перечитать уровень выше;
  - чтение: локальная read-реплика, если есть, иначе primary;
  - запись: только primary;
  - `last_seq` по range хранится в контексте запроса шлюза
    (read-after-write).
- System ranges: каждый процесс с `-s3-listen` автоматически становится их
  read-репликой (`-system-read-replica`, решение владельца). Реплика живёт
  **в памяти** (`OpenEngine(vfs.NewMem())`), диск шлюзу не нужен. При старте
  выполняется догон снапшотом. Объём system ranges на старте измеряется и
  пишется в метрику; при > 1 GiB — предупреждение в лог, а вынос на диск
  делается отдельным решением владельца.
- Доступ шлюза и S3-процесса к raft (`s3root`, crush map, пулы) — как
  **learner** (CONTRACT §4, `todos/enroll` 02–05). Зависимость: шаг 20d не
  начинать, пока в master нет learner'ов из enroll. Для тестов —
  `testRaftCluster` с learner-нодой. Шлюз не принимает запросы, пока
  реплика не догнала primary до `lag < 1 с`.
- Кэш system ranges в шлюзе: подписка на поток репликации локальной
  read-реплики. Отзыв ключа виден на шлюзе не позже чем через `lag`.
  Метрика — `range_replica_lag_seq`.
- `POST /v1/s3/init` (CONTRACT §9): создаёт корневой range и system range
  `sys/*` на трёх OSD из разных failure domains и пишет `s3root/root`.

## Тесты (обязательные, без них шаг не принят)

- 20a: `TestApplyAtomic`, `TestPreconditions`, `TestSnapshotRestore`,
  `TestManyRangesOneEngine`.
- 20b: `TestReplicateQuorum` (одна реплика мертва → ok при `min_size=2`, две →
  ошибка), `TestReplicaGapCatchup`, `TestFencedStaleGen`.
- 20c:
  - `TestFailoverNoLostAck`: chaos, 10 000 итераций со случайным убийством
    primary и реплик и задержками сети. Каждая подтверждённая запись читается
    после failover;
  - `TestSplitBrainRefused`: старый primary после смены gen получает
    `StatusStale` от реплик и не может подтвердить запись;
  - `TestPeeringWaitsForQuorum`.
- 20d: `TestReadReplicaLagging`, `TestReadAfterWriteMinSeq`,
  `TestRootResolveAndStale`, `TestKeyRevocationPropagates`,
  `TestGatewayInMemoryReplicaRestart` (рестарт шлюза → догон → обслуживание),
  `TestLearnerGatewayResolvesRoot` (шлюз-learner видит `s3root` и его смену).
- Все тесты 20a–20c идут на devfs поверх файла-устройства, а не на
  `vfs.Default`.
- Всё под `-race`. Chaos-тест дополнительно гоняется с `-count=20` в отчёте.

## Приёмка

Проверки зелёные. Отчёт содержит:
- латентность `OpRangeApply` p50/p99 на loopback 3 OSD;
- QPS `OpRangeGet` с read-реплики.

Владелец просматривает 20c до слияния, это явное правило шага.

## Не делать

Не делать split/merge (22). Не трогать `pkg/meta` кроме чтения/записи
`s3root`. Не использовать raft для range'ей.
