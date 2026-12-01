# s3: объектное хранилище поверх unistack storage (план для исполнителя-ИИ)

## Зачем

Нужно S3-совместимое объектное хранилище **не хуже OpenStack Swift и Storj**
на том же кластере, где живут блочные тома. Многое берём у Storj. Решение
владельца от 2026-12-01 отменяет пункт «S3 не берём» из
`todos/vitastor-ideas.md` §7.6/§9.

Сейчас в коде S3 нет совсем. Что есть и чего нет — в `00-preflight.md` (факты).
Коротко:

- OSD хранят объекты фиксированного размера 4 MiB с 64-битным OID, по файлу на объект. Чексумм на чтении нет, листинга нет, scrub нет.
- `pkg/meta` — это одна raft-группа, весь KV в RAM, снапшот JSON целиком. Для индекса миллиардов ключей не годится.
- Транспорт `pkg/sdsnet` (бинарный, mTLS, epoch-фенсинг, батчи, zero-copy), CRUSH (`pkg/placement`), QoS (`pkg/qos`), TLS (`pkg/tlsconf`) — переиспользуем.

## Решения владельца (зафиксированы, не пересматривать без него)

1. **Доверие.** Кластер свой, как у Swift. У Storj берём технику: сегменты +
   Reed-Solomon, шифрование на шлюзе, macaroon-ключи, long-tail отмена, GC
   через bloom-фильтры. **Не** берём аудиты, репутацию, платежи, order'ы.
2. **Тела объектов.** Отдельный piece-store на тех же OSD (по образу Storj
   hashstore). Транспорт sdsnet, CRUSH и TLS — общие с блоком.
3. **Метаданные.** Вся мета хранится в **pebble на OSD**: объекты, сегменты, multipart,
   а также аккаунты, ключи, бакеты, политики и справочник диапазонов (system
   ranges). **Raft — только корень-арбитр**: crush map, эпоха и дескриптор
   корневого range. Это килобайты, их пишут только при смене топологии.
4. **Репликация меты для скорости.** Range реплицируется в две ступени:
   3 синхронные реплики (ack по `min_size`) + асинхронные read-реплики.
   System ranges реплицируются **на все шлюзы**. Так SigV4, политики и
   resolve range проверяются локально, без сетевого хопа.
5. **Избыточность — на пуле.** Пул создаётся с репликой или EC (по умолчанию
   EC `4/2`), помечается `application=s3` и используется как S3-хранилище
   (`13-pool-s3.md`, CONTRACT §3a). Поля EC общие с `todos/plan-ec.md`.
6. **Регион по умолчанию `us-east-1`** для совместимости. Допускаются свои
   имена.
7. **Virtual-hosted style и свой домен на бакет — в конце** (`65-bucket-domains.md`).
   До этого работает только path-style.
8. **Блочный путь не страдает** (ADR A10):
   - мета томов остаётся в raft, данные томов остаются в `pkg/store`, pebble
     в блочном пути не участвует;
   - в проде S3-роли запускаются отдельным процессом на своих классах
     дисков CRUSH;
   - совмещённый режим — с жёсткими лимитами;
   - гейт fio в приёмке каждой вехи.
9. **Без ФС и дополнительных каталогов** (ADR A11). S3 живёт на сырых
   устройствах (`-data-dev`) через `pkg/devstore`:
   - pebble работает поверх своей мини-ФС `pkg/devfs`;
   - pieces хранятся в экстентах устройства;
   - шлюз держит system ranges в RAM.
   
   devstore проектируется и под будущий переезд блочного стораджа (namespace
   `blocks`), но сам переезд — отдельный план.
10. **S3-процессы и шлюзы входят в raft как learner** через `todos/enroll`
    (ADR A12).

## Архитектура

```
S3-клиент ──HTTP/SigV4──► шлюз (stateless; unistord -s3-listen)
                            │ metabase-клиент              │ segment-кодек
                            │ (system ranges — в RAM)      │ (SSE → rep/EC пула → pieces)
                            ▼                              ▼
           object ranges: pebble на devfs         piece-store (hashstore)
           primary-copy, 3 sync (+read-реплики)   сегменты лога + индекс, crc32c, TTL, trash
                            └───────────┬──────────────────┘
                     сырое устройство devstore-OSD (-data-dev), без ФС:
                     суперблок ×2 | журнал | экстенты: namespaces metafs / pieces (/ blocks позже)
                            ▲
           system ranges: те же range'и, 3 sync + копия в RAM на каждом шлюзе
           (sys/accounts, sys/keys, sys/buckets, sys/ranges, …)
                            ▲
           raft (корень): crush map, пулы, эпоха, s3root; S3-процессы — learner'ы
```

Поток PUT:

1. Шлюз проверяет SigV4 по локальной read-реплике `sys/keys`.
2. Шлюз находит range бакета.
3. `BeginObject` в range.
4. Тело режется на сегменты (64 MiB). Каждый сегмент шифруется
   (AES-256-GCM), кодируется (`rep:N` или `rs:k/m`) и заливается на
   `success+extra` OSD, выбранных CRUSH'ем. Хвост отменяется.
5. `CommitSegment` записывает список OSD в мету (**placement записан, а не вычислен**).
6. `CommitObject` — одна атомарная pebble-batch в range.

Мелкие объекты (≤ `inline_max`) лежат прямо в записи объекта, без pieces.

Поток GET: resolve → запись объекта → сегменты → читаем первые k pieces из n
(long-tail) → декод → расшифровка → ответ (Range поддерживается по сегментам).

Удаление: только мета. Pieces вычищает GC: bloom-retain → trash → удаление
после grace.

## Где что хранится

| Что | Где | Форма | Копии |
|---|---|---|---|
| crush map, эпоха, `s3root/root` | raft (`pkg/meta`, как сейчас) | JSON, килобайты | raft-кворум |
| пулы `application=s3` (реплика / EC 4/2) | raft, `pools` | `PoolRecord` (CONTRACT §3a) | raft-кворум |
| аккаунты, ключи (секрет обёрнут), бакеты, справочник range'ей, очереди repair/notify, учёт, домены | system ranges: pebble в namespace `metafs` devstore-OSD класса `s3meta` | protobuf, `sys/…` | 3 sync + копия **в RAM** на каждом шлюзе |
| записи объектов, сегменты, multipart, счётчики | range'и бакетов: там же | protobuf, `O/S/U/C` | 3 sync, ack по 2 |
| мелкие объекты (≤ 4 KiB) | inline в записи объекта | байты | как мета |
| тела объектов | namespace `pieces` devstore-OSD классов S3-пула | сегменты по 64 MiB → pieces в лог-сегментах | по пулу: 3 копии или EC 4/2 (6 pieces на разных хостах) |
| блочные тома | без изменений: raft + `pkg/store` на `-data-dir` | как сейчас | как сейчас |

На ФС узла S3 не создаёт ничего. Вне устройства лежат только мастер-ключ
`-s3-master-key-file` и state enroll (`-state-dir`), которые и так нужны
демону.

## Как запускается

Один раз на кластер:
```sh
unistorctl osd format /dev/disk/by-id/nvme-XXXX          # на каждом S3-устройстве
unistorctl s3 init                                       # корневой и системные range'и
unistorctl pool create s3data -app s3 -ec 4/2 -rule hdd-host
unistorctl s3 account create acme && unistorctl s3 key create <account-id>
```

Узлы:
```sh
# раздельный профиль (прод): блочный unistord — как сейчас; рядом S3-процесс, вошедший как learner
unistord -state-dir /var/lib/unistord-s3 -join https://node1:8443 -join-token-file /etc/unistord/s3.token \
  -data-dev /dev/disk/by-id/nvme-META1 -data-dev /dev/disk/by-id/hdd-A -data-dev /dev/disk/by-id/hdd-B \
  -metabase -piecestore \
  -s3-listen :9000 -s3-tls-cert … -s3-tls-key … -s3-master-key-file /etc/unistord/s3.key \
  -s3-default-pool s3data
#   + systemd: CPUAffinity, GOMAXPROCS, GOMEMLIMIT (ADR A10)

# узел только со шлюзом (без дисков; system ranges в RAM)
unistord -state-dir … -join … -join-token-file … -s3-listen :9000 -s3-master-key-file …

# совмещённый профиль (маленькая установка): те же флаги в одном процессе с блочными -data-dir
```

Старт шлюза:
1. мастер-ключ;
2. raft как learner (`s3root`, crush map, пулы);
3. догон копии system ranges в RAM;
4. соединения sdsnet/TLS к OSD;
5. HTTP. `/healthz` отвечает «готов», когда отставание копии меньше 1 с.

Перед шлюзами ставится обычный L4/L7-балансировщик.

## Матрица: S3 / Swift / Storj / мы

| Возможность | Swift | Storj | Мы (веха) |
|---|---|---|---|
| S3 API базовый (bucket/object/list) | через s3api middleware | gateway-mt | M1 |
| SigV4, presign, aws-chunked | s3api | да | M1 |
| Multipart | SLO/DLO + s3api | да | M1 |
| Сильная консистентность чтения после записи | нет (eventual) | да (Spanner) | M1 |
| Мелкие объекты inline | нет | да (inline segments) | M1 |
| Репликация | да (ring, 3×) | — | M1 (`rep:N`) |
| Erasure coding | storage policy EC | RS 29/80 | M2 (`rs:k/m`) |
| Long-tail отмена | нет | да | M1 для rep, M2 для RS |
| Записанный placement (смена карты не двигает данные) | нет (ring) | да | M1 |
| Repair по здоровью сегмента | replicator | checker+repairer | M2 |
| Bitrot/scrub | auditor | audit | M2 |
| GC без синхронного delete | tombstones+replicator | bloom retain | M2 |
| Graceful exit / drain узла | ring rebalance | graceful exit | M2 |
| Шифрование | encryption middleware | E2E | M3 (SSE), позже E2E |
| Ключи с ограничениями (bucket/prefix/срок) | TempURL/keystone | macaroon access grants | M1 базово, M3 полно |
| Bucket policy / ACL | container ACL | нет (caveats) | M3 |
| Версионирование, Object Lock | versioning | versioning + lock | M3 |
| Lifecycle / expiration | X-Delete-At | TTL | M3 |
| Квоты и учёт трафика | account quotas | project limits + tally | M3 |
| Геофенсинг | storage policy/region | placement constraints | M4 |
| Межрегиональная репликация | container sync | — | M4 |
| Swift API | родной | нет | M4 (фасад) |
| `<bucket>.<domain>`, свой домен на бакет | cname_lookup/domain_remap | linksharing custom domains | M5 |
| Избыточность на пуле (реплика / EC) | storage policies | глобальная RS | M1 (rep), M2 (EC) |

## Вехи

- **M1 — MVP, рабочий S3 на репликации:** шаги 00, 01, 05, 06, 10, 11, 12 (только rep),
  13, 20, 21, 30, 31, 32 (базовые ключи). Приёмка — `90-acceptance.md` §M1.
- **M2 — надёжность и EC:** 12 (RS), 22, 40, 41, 42, 43.
- **M3 — функции уровня AWS:** 32 (полно), 33, 50, 51, 52, 53, 70.
- **M4 — Swift и гео:** 60, 61.
- **M5 — домены (последняя):** 65 — `<bucket>.<domain>` и свой домен на бакет.
- 80 и 81 сквозные: харнесс ставится в 00, белый список тестов растёт с каждой вехой.

## Что читать

1. Этот файл целиком.
2. `CONTRACT.md` целиком — перед КАЖДЫМ шагом.
3. `01-adr.md` — один раз, до первого шага с кодом.
4. Ровно один файл шага.

## Шаги (строго по порядку, по одному)

| Файл | Что | Зависит от |
|---|---|---|
| `00-preflight.md` | ветка, сверка фактов, `facts.md`, харнесс s3-tests/mint/warp | — |
| `01-adr.md` | ADR: решения, альтернативы, зависимости (без кода) | 00 |
| `05-devstore.md` | ссылка: `pkg/devstore` делается в `todos/rawdev/10-devstore.md` (общий с блоком) | rawdev 02, 03, 10 |
| `06-devfs.md` | `pkg/devfs`: мини-ФС для pebble (`vfs.FS`) на devstore | 05 |
| `10-piecestore.md` | `pkg/piecestore`: hashstore на экстентах устройства | 05 |
| `11-piece-protocol.md` | sdsnet: piece-опкоды (биты возможностей), devstore-OSD, `-data-dev`, `osd format` | 10 |
| `12-segment-codec.md` | `pkg/erasure`, `pkg/segment`: rep/RS, long-tail, выбор OSD | 11 |
| `13-pool-s3.md` | пул `application=s3`: реплика или EC на пуле | 01 |
| `20-range-store.md` | `pkg/metabase/rangekv`: pebble на devfs, primary-copy, read-реплики; 20d — после learner'ов из `todos/enroll` 02–05 | 06, 11, enroll 02–05 |
| `21-metabase.md` | `pkg/metabase`: объекты/сегменты/листинг/inline | 13, 20 |
| `22-range-split.md` | split/merge/перенос range | 21 |
| `30-gateway-core.md` | шлюз: HTTP, SigV4, базовые операции | 12, 21 |
| `31-multipart.md` | multipart upload | 30 |
| `32-auth-iam.md` | аккаунты, macaroon-ключи, policy, ACL | 30 |
| `33-encryption.md` | SSE-S3/SSE-C/SSE-KMS | 30 |
| `40-repair.md` | checker + repairer | 12, 21 |
| `41-gc-retain.md` | bloom-retain, trash, TTL | 21, 11 |
| `42-scrub.md` | фоновая проверка pieces | 40 |
| `43-drain-rebalance.md` | вывод OSD, перенос pieces | 40 |
| `50-versioning-lock.md` | версии, delete markers, Object Lock | 31 |
| `51-lifecycle.md` | expiration, transition | 50, 41 |
| `52-bucket-features.md` | CORS, website, tagging, Copy, уведомления | 30 |
| `53-quotas-usage.md` | лимиты проекта, tally/rollup | 32 |
| `60-swift-api.md` | Swift-фасад | 31, 32 |
| `61-geo.md` | геофенсинг, мульти-регион, репликация бакетов | 22, 40 |
| `65-bucket-domains.md` | `<bucket>.<domain>`, свой домен на бакет, TLS по SNI (последний) | 52, 70 |
| `70-ops.md` | `unistorctl s3`, admin API, метрики, runbook | 32 |
| `80-compat-tests.md` | s3-tests, mint, SDK, rclone, restic — CI | сквозной |
| `81-bench.md` | warp vs MinIO/Swift/Storj | сквозной |
| `90-acceptance.md` | приёмка вех | — |

## Правила

1. Действуют правила 1–9 из `todos/claude-speedup/README.md`, раздел
   «ПРАВИЛА»:
   - один шаг за раз;
   - чистое дерево перед шагом;
   - запрет `reset --hard`, `stash`, `push`, `--amend`, удаления тестов и комментариев;
   - точечные правки;
   - `GOWORK=off`;
   - один шаг — один коммит, только файлы шага.
2. Работать в ветке `feat/s3` (создаётся в шаге 00), не в master.
3. `CONTRACT.md` менять запрещено, кроме шага 01. Если код не позволяет
   выполнить контракт — остановись и напиши пользователю, что расходится.
4. Имена полей, ключей, опкодов, флагов, путей URL и кодов ошибок бери из
   `CONTRACT.md` буква в букву.
5. **Блочный путь не трогать.** Всё новое живёт в новых пакетах и включается
   флагами `-s3-*` / `-piecestore-*`. Тесты, которые были зелёными до шага,
   остаются зелёными без правок. Нулевые аллокации на блочном пути
   (`TestNBDZeroAllocGate` и др.) не регрессируют.
6. Каждый новый тест должен ПАДАТЬ без правки шага и проходить с ней; в
   отчёте — как это проверено.
7. Проверки перед коммитом шага:
   ```
   GOWORK=off go build ./...
   GOWORK=off go vet ./...
   GOWORK=off go test -race -count=1 ./pkg/... ./cmd/...
   GOWORK=off GOOS=linux GOARCH=amd64 go vet ./pkg/... ./cmd/...
   gofmt -l pkg cmd
   ```
8. Новые зависимости — **только** из списка в `01-adr.md` §Зависимости.
   Криптография — стандартная библиотека.
9. Секреты (S3 secret key, ключи шифрования, корневой ключ macaroon) не
   писать в лог, в ошибки, в `/v1/status` и в метрики.
10. Номера строк в шагах даны на момент написания и могут съехать. Ищи по
    имени функции. Если функции с таким именем нет — остановись.
11. Совместимость меряется внешними тестами (`80-compat-tests.md`), а не
    своими. Шаг с HTTP-поведением не принят, пока его тесты из белого списка
    s3-tests не зелёные.

## Вне scope всего плана

- Децентрализация в духе Storj: недоверенные узлы, аудиты, репутация, платежи, order'ы.
- Path encryption (шифрование имён ключей): ломает серверный листинг.
- S3 Select, Glacier/restore, Analytics/Inventory, Batch Operations.
- Перевод блочных томов на piece-store или metabase.

## Отчёт после каждого шага

- Изменённые файлы, 1–2 строки на файл.
- Новые тесты и как проверено, что они падали до правки.
- Вывод проверок из правила 7.
- Для HTTP-шагов — дельта белого списка s3-tests.
- Что не получилось или расходится с файлом шага или с `CONTRACT.md`.

Не пиши «готово», если хоть одна проверка красная.
