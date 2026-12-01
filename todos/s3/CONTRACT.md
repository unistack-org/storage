# CONTRACT — s3: форматы, ключи, опкоды, флаги, HTTP

Единственный источник истины по именам и форматам. Менять — только в шаге 01
(ADR) с явного согласия владельца. Всё, чего здесь нет, исполнитель не
придумывает, а спрашивает.

---

## 1. Идентификаторы

| Имя | Формат | Откуда |
|---|---|---|
| `AccountID` | UUIDv4, 16 байт (`github.com/google/uuid`, уже в go.mod) | создание аккаунта |
| `BucketID` | UUIDv4, 16 байт | создание бакета; имя ↔ id в `sys/buckets` |
| `Version` | uint64: `unix_nanos<<8 \| counter` с primary range; строго растёт в пределах ключа | `BeginObject` |
| `StreamID` | 16 байт случайных (`crypto/rand`) | `BeginObject`; = UploadId multipart (base64url) |
| `RootID` | 14 байт случайных | на каждый сегмент |
| `PieceID` | 16 байт = `RootID ‖ piece_num` (uint16 BE) | сегмент + номер piece |
| `RangeID` | uint64, монотонный счётчик в system range `sys/ranges` | создание/split range |
| `OSD id` | int32, как в `pkg/placement.Ref` | crush map |

Системный бакет: `BucketID` = 16 нулевых байт. Пользовательский бакет с
таким id создать нельзя.

## 2. Логический ключ и диапазоны

Логический ключ (`LKey`) = `BucketID(16) ‖ esc(object_key)`, где:
- `esc` заменяет `0x00` на `0x00 0xFF`;
- в конце ставится терминатор `0x00 0x01`.

Такое кодирование сохраняет лексикографический порядок ключей S3 и не даёт
одному ключу оказаться префиксом другого.

Range покрывает полуинтервал `[start, end)` по `LKey`.
- `end` пустой — до бесконечности.
- Граница range всегда проходит **между** логическими ключами. Объект, его
  версии, сегменты и multipart-состояние всегда лежат в одном range.

### Физические ключи внутри range

На OSD один `pebble.DB` на все range'и. Ключ в нём =
`range_id(8, BE) ‖ ключ из таблицы ниже`. Шаг 22 может заменить это на
схему без `range_id`, но только через правку ADR с замером.

| Префикс | Ключ | Значение |
|---|---|---|
| `O` | `O ‖ LKey ‖ ^Version(8, BE)` | `ObjectRecord` (новейшая версия идёт первой) |
| `S` | `S ‖ LKey ‖ ^Version(8) ‖ part(4, BE) ‖ index(4, BE)` | `SegmentRecord` |
| `U` | `U ‖ LKey ‖ StreamID(16)` | `UploadRecord` (pending multipart) |
| `C` | `C ‖ BucketID(16)` | `BucketCounters` (дельты этого range) |
| `L` | `L ‖ seq(8, BE)` | запись op-лога репликации (§5); обрезается после применения всеми синхронными репликами |
| `M` | `M ‖ name` | служебное: `range_desc`, `applied_seq`, `epoch` |

`^Version` — побитовое NOT, big-endian.

### System ranges

System ranges — это обычные range'и в системном бакете, с теми же
префиксами. Ключ объекта в них — путь:

| object_key | Значение |
|---|---|
| `sys/accounts/<AccountID hex>` | `Account` |
| `sys/keys/<access_key_id>` | `AccessKey` |
| `sys/buckets/<bucket name>` | `Bucket` |
| `sys/repairq/<prio 4 hex>/<hex(LKey)>/<ver hex>/<part>/<idx>` | `RepairItem{lease_until, lease_owner}` (шаг 40); меньший prio — срочнее |
| `sys/corrupt/<osd>/<piece_id hex>` | `CorruptReport{found_unix}` (шаг 42) |
| `sys/usage/tally/<AccountID hex>/<BucketID hex>/<YYYYMMDDHH>` | `BucketCounters` (шаг 53) |
| `sys/usage/rollup/<AccountID hex>/<YYYYMMDDHH>/<gateway id>` | `Rollup{ingress, egress, requests map<action,count>}` (шаг 53) |
| `sys/domains/<host в нижнем регистре>` | `DomainBinding{bucket_id, mode(website\|api\|presigned), verified, token, cert_id, created_unix, checked_unix}` (шаг 65) |
| `sys/certs/<cert_id>` | `{cert_pem, key_wrapped, not_after}` (шаг 65; ключ обёрнут `-s3-master-key-file`) |
| `sys/notify/<BucketID hex>/<seq 16 hex>` | событие уведомления в очереди доставки (шаг 52) |
| `sys/ranges/<hex(end LKey)>` | `RangeDesc`. Индекс по концу: поиск range для ключа k = `SeekGE(hex(k))` |

## 3. Записи (protobuf, `pkg/metabase/metapb/meta.proto`)

`google.golang.org/protobuf` уже в go.mod. Номера полей — навсегда; новые поля
только добавляются.

```proto
syntax = "proto3";
package unistor.metabase;
option go_package = "github.com/unistack-org/storage/pkg/metabase/metapb";

message Scheme {            // схема избыточности сегмента
  enum Kind { REP = 0; RS = 1; }
  Kind   kind    = 1;
  uint32 k       = 2;       // REP: 1; RS: data-частей
  uint32 m       = 3;       // REP: копий-1; RS: parity-частей
  uint32 success = 4;       // сколько pieces обязаны записаться до commit
  uint32 extra   = 5;       // long-tail: сколько заливать сверх success (отмена хвоста)
  uint32 repair  = 6;       // порог: здоровых < repair → в очередь repair
  uint32 share_size = 7;    // RS: размер страйпа на piece (байт), кратен 4096
}

message Piece { uint32 num = 1; int32 osd = 2; }

message SegmentRecord {
  bytes  root_id         = 1;   // 14 байт
  uint64 plain_size      = 2;
  uint64 encrypted_size  = 3;
  Scheme scheme          = 4;
  repeated Piece pieces  = 5;   // записанный placement
  bytes  inline_data     = 6;   // если сегмент inline (pieces пусто)
  bytes  enc_nonce       = 7;   // база nonce AES-GCM сегмента
  uint32 crc32c          = 8;   // crc32c plain-данных сегмента
  uint64 plain_offset    = 9;   // смещение сегмента в объекте
  int64  created_unix    = 10;
  int64  repaired_unix   = 11;
  bytes  part_md5        = 12;  // multipart: md5 части (только у первого сегмента части)
}

message ObjectRecord {
  enum Status { PENDING = 0; COMMITTED = 1; DELETE_MARKER = 2; }
  Status status            = 1;
  uint64 version           = 2;
  bytes  stream_id         = 3;
  uint64 size              = 4;
  string etag              = 5;  // без кавычек
  int64  created_unix_nano = 6;
  int64  expires_unix      = 7;  // 0 = нет
  string content_type      = 8;
  map<string,string> user_meta = 9;   // x-amz-meta-*, ключи в нижнем регистре
  map<string,string> sys_meta  = 10;  // content-encoding, cache-control, ...
  uint32 segment_count     = 11;
  uint32 part_count        = 12; // 0 = не multipart
  bytes  inline_data       = 13; // объект целиком inline (size <= inline_max)
  EncInfo enc              = 14;
  map<string,string> tags  = 15;
  Retention retention      = 16;
  bool   legal_hold        = 17;
  map<string,string> checksums = 18; // "CRC32C" → base64, по x-amz-checksum-*
  bool   is_latest_hint    = 19; // только для листинга; источник истины — порядок ключей
  bool   null_version      = 20; // версия "null" (бакет Suspended или до включения версий)
  string storage_class     = 21; // STANDARD, STANDARD_IA, ... (шаг 51)
}

message EncInfo {
  enum Mode { NONE = 0; SSE_S3 = 1; SSE_C = 2; SSE_KMS = 3; }
  Mode   mode        = 1;
  bytes  wrapped_key = 2;  // DEK объекта, обёрнутый KEK бакета (SSE_S3/KMS)
  string kek_id      = 3;
  bytes  key_md5     = 4;  // SSE_C: MD5 клиентского ключа (для проверки)
}

message Retention { enum Mode { NONE = 0; GOVERNANCE = 1; COMPLIANCE = 2; } Mode mode = 1; int64 until_unix = 2; }

message UploadRecord {
  bytes  stream_id      = 1;
  int64  created_unix   = 2;
  ObjectRecord pending  = 3;  // метаданные из CreateMultipartUpload
  map<uint32, PartInfo> parts = 4;
}
message PartInfo { uint32 number = 1; uint64 size = 2; string etag = 3; uint32 segments = 4; int64 uploaded_unix = 5; }

message BucketCounters { int64 objects = 1; int64 bytes = 2; int64 segments = 3; int64 pending_bytes = 4; }

message Bucket {
  bytes  id            = 1;
  string name          = 2;
  bytes  account_id    = 3;
  int64  created_unix  = 4;
  string pool          = 5;   // пул из pkg/meta с application = "s3" (§3a)
  Scheme scheme        = 6;   // резолвится из пула при CreateBucket и дальше не меняется
  enum Versioning { UNVERSIONED = 0; ENABLED = 1; SUSPENDED = 2; }
  Versioning versioning = 7;
  bool   object_lock   = 8;
  Retention default_retention = 9;
  string placement     = 10;  // геофенсинг: имя CRUSH-правила (шаг 61)
  bytes  policy_json   = 11;
  bytes  cors_xml      = 12;
  bytes  lifecycle_xml = 13;
  bytes  website_xml   = 14;
  map<string,string> tags = 15;
  EncInfo default_enc  = 16;
  string kek_id        = 17;
  string acl           = 18;  // canned ACL
  uint32 read_replicas = 19;  // доп. async read-реплики range'ей бакета
}

message Account {
  bytes  id = 1; string name = 2; int64 created_unix = 3;
  Limits limits = 4; bool disabled = 5;
}
message Limits { int64 storage_bytes = 1; int64 egress_bytes_month = 2; int64 segments = 3; uint32 buckets = 4; string qos_class = 5; }

message AccessKey {
  string access_key_id = 1;   // 20 символов [A-Z0-9], префикс "UN"
  bytes  account_id    = 2;
  bytes  secret_wrapped = 3;  // secret, обёрнутый ключом кластера (AES-GCM)
  bytes  macaroon      = 4;   // сериализованный macaroon (§7)
  int64  created_unix  = 5;
  int64  expires_unix  = 6;
  bool   revoked       = 7;
  string name          = 8;
}

message RangeDesc {
  uint64 range_id = 1;
  bytes  start    = 2;
  bytes  end      = 3;
  uint64 gen      = 4;        // растёт при split/merge/смене состава
  repeated int32 replicas      = 5;  // синхронные, [0] = primary
  repeated int32 read_replicas = 6;  // асинхронные
  uint32 epoch    = 7;        // эпоха crush map, в которой назначен primary
  uint32 min_size = 8;
}

message RootRecord { uint32 epoch = 1; RangeDesc root = 2; }  // raft: s3root/root
```

## 3a. Пул как S3-сторадж (`pkg/meta/pools.go`, `PoolRecord`)

Избыточность задаётся **на пуле**. Пул создаётся с репликой или EC и
помечается как S3-хранилище. Поля EC совпадают с `todos/plan-ec.md` §3.1:
один пул и одна схема для блока и для S3, без двух разных форм.

| Поле JSON | Тип | Смысл |
|---|---|---|
| `application` | string | `""`/`"block"` (как сейчас) или `"s3"`; S3-бакет можно создать только в пуле `s3`, том — только в пуле `block` |
| `mode` | string | `""`/`"replicate"` или `"ec"` (из plan-ec) |
| `replicas`, `min_size` | int | для `replicate` — как сейчас |
| `ec_data`, `ec_parity` | int | k и m для `ec` (из plan-ec); для S3 по умолчанию 4/2 |
| `rule` | string | CRUSH-правило (класс устройств, failure domain, регион) |
| `s3_success` | int | 0 = по умолчанию: `k+m` для ec, `replicas` для replicate |
| `s3_extra` | int | long-tail; 0 = по умолчанию 1, если хватает failure domains, иначе 0 |
| `s3_repair` | int | 0 = по умолчанию: `k+1` для ec, `replicas-1` для replicate |
| `s3_share_size` | int | 0 = 256 KiB |
| `s3_meta_rule` | string | CRUSH-правило для range'ей меты бакетов этого пула; пусто = правило `s3meta` по умолчанию |

- `Validate()` для `application = "s3"`:
  - для `ec`: k ≥ 2, m ≥ 1, k+m ≤ 32;
  - число failure domains правила ≥ k+m;
  - `s3_repair` в диапазоне k..k+m;
  - `pg_num` пулу `s3` не нужен (placement записывается в мету).
- Пул неизменяем (CAS rev 0, как сейчас).
- `Scheme` бакета (§3) = резолв полей пула при CreateBucket. Сегмент хранит
  свою `Scheme`, поэтому старые данные читаются при любых будущих пулах.
- CLI: `unistorctl pool create s3data -app s3 -ec 4/2 -rule ssd-host` или
  `-app s3 -replicas 3`.

Выбор пула при CreateBucket, в порядке приоритета:
1. заголовок `x-unistor-pool`;
2. пул региона из `LocationConstraint` (`-s3-regions`);
3. `-s3-default-pool`.

Класс хранения (`x-amz-storage-class`, lifecycle) отображается в пул через
`-s3-storage-classes`.

## 4. Raft meta (`pkg/meta`)

Из новых данных в raft пишется **только**:

| Префикс | Ключ | Значение | Кто пишет |
|---|---|---|---|
| `s3root` | `root` | `RootRecord`, сериализованный JSON (`protojson`) | создание S3-кластера, смена primary/состава корневого range |

Корневой range хранит `sys/ranges/*` для остальных system ranges. Остальные
range'и описаны в system ranges. Это двухуровневая адресация, как meta1/meta2
у CockroachDB.

### Доступ к raft для S3-процессов: learner

Отдельный S3-процесс (раздельный профиль ADR A10) и узел только со шлюзом
входят в raft как **learner**, без права голоса. Механизм — `todos/enroll`:
- `unistorctl token create` без `-voter`, затем
  `unistord -state-dir … -join … -join-token-file …`;
- `ChangeMember(MemberAddLearner)` и реестр `nodes` с `voter=false`
  (`todos/enroll/CONTRACT.md`, `02-raft-membership.md`).

Что из этого следует:
- learner читает raft локально (`s3root`, crush map, пулы, `osds`), а
  запись идёт через `raft-proxy` к лидеру. Learner'у S3 нужна только запись
  `s3root/root` от `Coordinator`, но `Coordinator` работает на лидере;
- learner не влияет на кворум и задержку записи raft. В raft мало данных,
  поэтому догон learner'а стоит дёшево;
- в статическом режиме (`-raft-peers`, без enroll) S3 работает только в
  совмещённом профиле, как часть процесса-voter'а.

## 5. Репликация range (primary-copy)

- Каждая мутация = `Batch` (protobuf `RangeBatch`: список put/delete +
  предусловия `expect_absent`/`expect_version`).
- Primary присваивает `seq` (uint64, без дыр в пределах `(gen, epoch)`), пишет
  `L‖seq` и применяет batch в одной pebble-batch, затем рассылает её
  синхронным репликам (`OpRangeReplicate`).
- Клиенту отвечает после `min_size` подтверждений (включая себя) с
  `fsync`-durability. Ответ несёт `applied_seq`.
- Read-реплики получают тот же поток асинхронно и не участвуют в кворуме.
- Чтение с `min_seq` (§6 `OpRangeGet`): реплика с `applied_seq < min_seq`
  отвечает `StatusLagging`, клиент идёт на primary.
- Фенсинг: каждый запрос несёт `(range_id, gen, epoch)`. Реплика отвергает
  запрос с меньшей парой `StatusStale`.
- Смена primary — только новой `RangeDesc` с большим `gen`, записанной в
  родительский range (для корневого — в raft `s3root/root`). Новый primary
  до приёма записей выполняет peering:
  - опрашивает `OpRangeStatus` у синхронных реплик старого `gen`;
  - берёт максимальный `(epoch, seq)`;
  - догоняет себя и остальных (`OpRangeSnapshot`/лог).
  Пока peering не завершён, он отвечает `StatusPeering`.

## 6. sdsnet: новые опкоды (без смены версии протокола)

`Version` (`pkg/sdsnet/protocol.go`, сейчас 3) **не меняется**: bump до v4 уже
занят EC (`todos/plan-ec.md` §3.3 меняет заголовок). Поддержка объявляется
битами возможностей хэндшейка, рядом с `capBatch` и `capBatchAnyOrder`:

| Бит | Значение | Смысл |
|---|---|---|
| `capPiece` | 4 | сервер обслуживает piece-опкоды |
| `capRange` | 8 | сервер хостит range'и |

Клиент шлёт новые опкоды только серверу с нужным битом. Сервер без бита
отвечает `StatusNotSupp`.

Номера опкодов выбраны с зазором, чтобы не пересечься с EC-опкодами
(`OpWriteV`, `OpCommit`, `OpRollback`, `OpStatVersion`). Под них
резервируется диапазон 11..31.

Для piece-опкодов поле `OID` заголовка не используется: идентификатор
передаётся в начале payload в расширенном заголовке `PieceExt` (32 байта,
big-endian):

```
PieceExt: piece_id[16] | expires_unix u64 | flags u32 | crc32c u32
```

| Опкод | № | Запрос | Ответ |
|---|---|---|---|
| `OpPiecePut` | 32 | `PieceExt` + данные; `Offset` = смещение в piece; чанки ≤ `MaxPayload` | `Value` = принято байт |
| `OpPieceCommit` | 33 | `PieceExt` (crc32c всего piece) + `Length` = итоговый размер | ok / `StatusCorrupt` |
| `OpPieceGet` | 34 | `PieceExt`; `Offset`, `Length` | данные; `Value` = полный размер |
| `OpPieceStat` | 35 | `PieceExt` | `Value` = размер; `StatusNotFound` |
| `OpPieceDelete` | 36 | `PieceExt` | ok (отсутствие — не ошибка) |
| `OpPieceList` | 37 | курсор (16 байт `piece_id`) | пачка `piece_id ‖ size ‖ created` |
| `OpRetain` | 38 | `created_before u64` + bloom-фильтр (`pkg/bloom` формат) | `Value` = отправлено в trash |
| `OpTrashRestore` | 39 | `created_after u64` | `Value` = восстановлено |
| `OpRangeGet` | 64 | `RangeReq{range_id, gen, epoch, min_seq, key}` | `RangeResp{value, applied_seq}` |
| `OpRangeScan` | 65 | `RangeReq{…, start, end, limit, reverse}` | пачка KV + `next` |
| `OpRangeApply` | 66 | `RangeReq{…}` + `RangeBatch` (только primary) | `applied_seq` / `StatusConflict` |
| `OpRangeReplicate` | 67 | `seq` + `RangeBatch` (primary → реплика) | ok |
| `OpRangeStatus` | 68 | `range_id` | `{gen, epoch, applied_seq, role}` |
| `OpRangeSnapshot` | 69 | `range_id`, курсор | поток pebble-снапшота |
| `OpRangeCreate` | 70 | `RangeDesc` | ok |
| `OpRangeDrop` | 71 | `range_id, gen` | ok |

Новые статусы:

| Статус | № |
|---|---|
| `StatusCorrupt` | 16 |
| `StatusConflict` | 17 |
| `StatusLagging` | 18 |
| `StatusPeering` | 19 |

Payload range-опкодов — protobuf (`RangeReq`, `RangeResp`, `RangeBatch` в том
же `meta.proto`).

## 7. Macaroon (`pkg/macaroon`, своя реализация на stdlib)

Формат:
`version(1) ‖ id(16) ‖ caveats(protobuf list) ‖ tail(32)`.

- Подпись: `tail_0 = HMAC-SHA256(root_secret, id)`,
  `tail_{i+1} = HMAC-SHA256(tail_i, caveat_i)`.
- Ключ `root_secret` хранится в `sys/keys` (в обёрнутом виде) у корневого
  ключа аккаунта.
- Caveat'ы:
  - `allowed_buckets` / `allowed_prefixes`;
  - `disallow_reads`, `disallow_writes`, `disallow_lists`, `disallow_deletes`;
  - `not_before`, `not_after`;
  - `source_cidrs`;
  - `max_object_size`.
- Сужение прав — добавить caveat к существующему macaroon. Для этого секрет
  сервера не нужен.

## 8. Флаги демона `unistord`

| Флаг | По умолчанию | Смысл |
|---|---|---|
| `-s3-listen` | `""` (выкл) | адрес S3 HTTP API шлюза |
| `-s3-region` | `us-east-1` | регион этого шлюза для SigV4 и `LocationConstraint`; допускается любое имя `[a-z0-9-]{1,32}` |
| `-s3-regions` | `""` | `имя=пул[,имя=пул]`: какие регионы известны кластеру и пул по умолчанию для каждого (шаг 61); пусто = только `-s3-region` |
| `-s3-default-pool` | `""` | пул с `application=s3` для бакетов без явного выбора; без него и без `-s3-regions` CreateBucket → `InvalidLocationConstraint` |
| `-s3-domain` | `""` | домены через запятую для virtual-hosted style (`<bucket>.<domain>`, шаг 65); пусто = только path-style |
| `-s3-tls-cert`, `-s3-tls-key` | `""` | TLS шлюза (новый план `s3` в `pkg/tlsconf`) |
| `-s3-access-log` | `""` (выкл) | путь файла журнала доступа (JSON-строки, без секретов и подписей) |
| `-s3-master-key-file` | `""` | файл с 32-байтным ключом кластера, которым оборачиваются секреты в `sys/keys`; без него `-s3-listen` не стартует |
| `-s3-require-sse` | `false` | все новые объекты шифруются SSE-S3, даже без заголовка |
| `-s3-inline-max` | `4096` | максимум байт для inline-объекта |
| `-s3-segment-size` | `67108864` | размер сегмента |
| `-s3-storage-classes` | `STANDARD=<пул бакета>` | соответствие класса хранения пулу: `STANDARD_IA=s3-hdd-ec83,GLACIER_IR=s3-hdd-ec83` (шаг 51); схема берётся из пула |
| `-s3-website-domain` | `""` | домен static website (`<bucket>.<domain>`, шаг 52) |
| `-data-dev` | — (повторяемый) | сырое блочное устройство devstore-OSD (`/dev/disk/by-id/…`); для тестов — путь к файлу. Каталогов и файлов на ФС S3 не создаёт (§11) |
| `-piecestore` | `false` | devstore-OSD этого процесса обслуживают piece-опкоды (namespace `pieces`) |
| `-metabase` | `false` | devstore-OSD этого процесса хостят range'и (namespace `metafs`, pebble на devfs) |
| `-metabase-reserve` | `2%` | гарантированный резерв namespace `metafs` на устройстве (байты или % размера) |
| `-metabase-cache-size` | `268435456` | кэш блоков pebble (память вне GC-кучи, фиксированная) |
| `-metabase-max-compactions` | `1` | одновременные компакции pebble |
| `-metabase-io-limit` | `0` (без лимита) | B/s на запись компакций (через `pkg/qos`) |
| `-piecestore-io-limit` | `0` (без лимита) | B/s на фоновый IO piece-store (компакция, scrub, repair-приём) |
| `-system-read-replica` | `true` при `-s3-listen` | процесс держит async read-реплику всех system ranges **в памяти** (pebble на `vfs.NewMem`); при старте — догон снапшотом; диск не нужен (ADR A2: на каждом шлюзе) |
| `-s3-gc-interval` | `24h` | период bloom-retain |
| `-s3-trash-grace` | `168h` | сколько piece живёт в trash |
| `-s3-repair-interval` | `5m` | период checker |
| `-s3-scrub-interval` | `720h` | полный проход scrub на OSD |

## 9. Admin HTTP API (под существующим `bearerGate`)

| Метод и путь | Что |
|---|---|
| `POST /v1/s3/init` | создать корневой range и system ranges, записать `s3root/root` |
| `GET /v1/s3/status` | ranges (кол-во, отставание реплик), checker (очередь), gc, scrub |
| `GET/POST /v1/s3/accounts`, `GET/PUT/DELETE /v1/s3/accounts/{id}` | аккаунты и лимиты |
| `GET/POST /v1/s3/accounts/{id}/keys`, `DELETE /v1/s3/keys/{access_key_id}` | ключи; secret показывается **один раз** в ответе POST |
| `GET /v1/s3/buckets`, `GET /v1/s3/buckets/{name}` | бакеты (чтение; создание — через S3 API) |
| `GET /v1/s3/ranges`, `POST /v1/s3/ranges/{id}/split`, `POST /v1/s3/ranges/{id}/move` | диапазоны |
| `POST /v1/s3/repair/run`, `POST /v1/s3/gc/run`, `POST /v1/s3/scrub/run` | ручной запуск (job, как `jobs.go`) |
| `POST /v1/s3/gc/restore?after=<unix>` | аварийный откат: `OpTrashRestore` на все OSD |
| `POST /v1/s3/osds/{id}/drain`, `DELETE /v1/s3/osds/{id}/drain` | начать или отменить вывод OSD (шаг 43) |
| `GET /v1/s3/usage?account=&from=&to=` | учёт (шаг 53) |
| `GET/POST /v1/s3/buckets/{name}/domains`, `DELETE /v1/s3/buckets/{name}/domains/{host}`, `POST …/domains/{host}/verify`, `POST …/domains/{host}/cert` | свой домен на бакет (шаг 65) |
| `/v1/pools` (существующий) | принимает и отдаёт поля §3a |

Ошибки admin API — как существующие (`jsonError`). Ошибки S3 API —
XML-форма AWS: `<Error><Code/><Message/><Resource/><RequestId/></Error>`,
коды из документации AWS буква в букву. Единственный собственный код — 403
`QuotaExceeded` (так же делает Ceph RGW) для лимитов из шага 53.

## 10. Метрики (префикс `unistor_s3_`)

- `requests_total{op,code}`, `request_seconds{op}` (гистограмма), `bytes_in_total`, `bytes_out_total`.
- `segments_unhealthy{bucket_class}`, `repair_queue`, `repair_bytes_total`.
- `range_replica_lag_seq{range}` (топ-N), `range_peering`.
- `piecestore_bytes{osd,state=live|trash}`, `piecestore_compaction_seconds`.
- `gc_trashed_total`, `scrub_corrupt_total`.

Метки без имён бакетов и ключей. Исключение — `bucket_class`: это имя пула, а
не бакета.

## 11. Раскладка сырого устройства

Вынесено в `todos/rawdev/CONTRACT.md` (§1–3): суперблок, журнал, namespaces
`blocks`/`pieces`/`metafs`, `unistorctl osd format`. Слой общий для блока и S3.
`-data-dev` и `-metabase-reserve` определены там же; в §8 выше они
перечислены для полноты, при расхождении действует rawdev.
