# Шаг 03 — состояние ноды и `-init`

После шага одна нода умеет создать кластер: сгенерировать CA и свой
сертификат, поднять raft из одного voter'а, записать себя в реестр, а при
следующем запуске стартовать из `node.json`. Входа других нод ещё нет.

Читать: `CONTRACT.md` разделы 4, 5; `facts.md` F1, F9, F14.

## 1. `pkg/enroll/state.go` — файлы состояния

Пакет `pkg/enroll` по-прежнему не импортирует `pkg/meta` и `cmd/...`.

```go
type Peer struct {
	NodeID    string `json:"node_id"`
	RaftAddr  string `json:"raft_addr"`
	ProxyAddr string `json:"proxy_addr"`
	AdminAddr string `json:"admin_addr"`
	CAHolder  bool   `json:"ca_holder"`
}

type NodeState struct {
	Version   int    `json:"version"`
	Phase     string `json:"phase"` // PhaseInit | PhaseReady
	ClusterID string `json:"cluster_id"`
	NodeID    string `json:"node_id"`
	Name      string `json:"name"`
	RaftAddr  string `json:"raft_addr"`
	ProxyAddr string `json:"proxy_addr"`
	AdminAddr string `json:"admin_addr"`
	Peers     []Peer `json:"peers"`
}

const (
	PhaseInit  = "init"
	PhaseReady = "ready"
)

// Dir — каталог состояния ноды.
type Dir struct{ Path string }

func (d Dir) NodeFile() string // <Path>/node.json
func (d Dir) KeyFile() string  // <Path>/tls/node.key
func (d Dir) CertFile() string // <Path>/tls/node.crt
func (d Dir) CAFile() string   // <Path>/tls/ca.crt
func (d Dir) CAKeyFile() string // <Path>/ca/ca.key

// Load: (nil, nil), если node.json нет.
func (d Dir) Load() (*NodeState, error)
func (d Dir) Save(s *NodeState) error

// LoadOrCreateKey читает tls/node.key или создаёт новый ключ.
func (d Dir) LoadOrCreateKey() (*ecdsa.PrivateKey, error)

// WriteCert пишет tls/node.crt (лист, затем CA) и tls/ca.crt.
func (d Dir) WriteCert(leaf, ca *x509.Certificate) error
func (d Dir) WriteCAKey(k *ecdsa.PrivateKey) error

// LoadCA читает tls/ca.crt и, если есть, ca/ca.key (Key=nil у не-держателя).
func (d Dir) LoadCA() (*CA, error)
```

Права и атомарность — по таблице раздела 5 контракта: каталоги `0700`,
временный файл в том же каталоге, `fsync`, `rename`. `Load` отклоняет
`version != 1` и неизвестный `phase`.

Также в `pkg/enroll` (файл `addrs.go`) — чистые функции:

```go
// AdvertiseAdmin реализует правило admin_addr из CONTRACT раздел 5.
func AdvertiseAdmin(httpAddr, raftAddr string) (string, error)

// CollectSANs собирает SAN по CONTRACT раздел 5: хосты из addrs + extra,
// без неопределённых адресов и дублей, порядок стабильный.
func CollectSANs(addrs []string, extra []string) []string

// ValidName проверяет имя ноды по CONTRACT раздел 1.
func ValidName(name string) bool
```

## 2. `pkg/meta` — доступ к записям

В `pkg/meta/records.go` (типы уже добавлены в шаге 02) — функции по
образцу `PutOSD`/`ListOSDs` в том же файле:

```go
func GetClusterInfo(ctx context.Context, s Store) (ClusterInfo, error)
func CreateClusterInfo(ctx context.Context, s Store, ci ClusterInfo) error // create-only
func GetNode(ctx context.Context, s Store, id string) (NodeInfo, int64, error)
func ListNodes(ctx context.Context, s Store) ([]NodeInfo, error)
func CreateNode(ctx context.Context, s Store, n NodeInfo) error            // create-only
func PutNode(ctx context.Context, s Store, n NodeInfo, casRev int64) error
```

Create-only — `Put` с `casRev = 0` (F1).

## 3. `cmd/unistord/nodestate.go` — режимы

Новый файл. Логика выбора режима — отдельной функцией без побочных
эффектов, чтобы её можно было тестировать:

```go
type nodeMode int

const (
	modeStatic nodeMode = iota
	modeInit
	modeJoin
	modeEnrolled
)

// nodeFlags — значения флагов, участвующих в выборе режима.
type nodeFlags struct {
	stateDir, metaDir                   string
	init                                bool
	join, joinTokenFile                 string
	nodeName, nodeSANs                  string
	raft, raftPeers                     string
	raftProxy, raftProxyPeers           string
	http, adminToken                    string
	tlsCert, tlsKey, tlsCA              string
	tlsSkipVerify                       bool
}

// decideMode применяет таблицу режимов и запреты из CONTRACT раздел 5.
// st — содержимое node.json (nil, если файла нет).
func decideMode(f nodeFlags, st *enroll.NodeState) (nodeMode, error)
```

Правила — буквально по разделу 5: таблица режимов, обязательные и
запрещённые флаги, совпадение `-raft`/`-raft-proxy` с `node.json`.
`-join` в этом шаге распознаётся (`modeJoin`), но выполнение — шаг 05:
в `main` для `modeJoin` пока `logger.Fatalf("-join: not implemented")`.

Функция init:

```go
// runInit выполняет первую половину -init: всё, что делается до открытия
// raft. Идемпотентна: при phase="init" переиспользует уже записанные
// cluster_id, node_id, ключи и CA.
func runInit(d enroll.Dir, f nodeFlags, osdAddrs []string, now time.Time) (*enroll.NodeState, error)
```

Порядок в `runInit` (не менять):

1. `node.json` с `phase="init"` есть → взять `cluster_id`, `node_id` из
   него; иначе сгенерировать оба UUID (`github.com/google/uuid` уже в
   `go.mod`).
2. `LoadOrCreateKey`.
3. CA: если `tls/ca.crt` и `ca/ca.key` есть — загрузить; иначе `NewCA` и
   записать ключ (`WriteCAKey`).
4. Собрать SAN (`CollectSANs`), сделать CSR, `ParseCSR`, `SignNode`,
   `WriteCert`.
5. `Save` c `phase="init"`.

Вторая половина — после открытия raft:

```go
// finishInit записывает cluster/info и nodes/<self> (обе create-only;
// «уже существует» с тем же cluster_id/node_id — не ошибка) и переводит
// node.json в phase="ready".
func finishInit(ctx context.Context, ms meta.Store, d enroll.Dir, st *enroll.NodeState, now time.Time) error
```

Запись своей ноды: `voter=true`, `ca_holder=true`, `status="active"`,
`key_fp`, `sans`, `cert_not_after` — из выпущенного сертификата.

## 4. Подключение в `main.go`

Точечно, новые ветки — только при режиме ≠ `modeStatic`. Статический путь
не меняется ни в одной строке поведения.

1. Объявить флаги раздела 5 рядом с `-raft-*` (`main.go`, блок
   `flag.String`/`flag.Bool` перед `flag.Parse()`).
2. Сразу после разбора флагов и определения `clusterPath`: вычислить
   `stateDir` (по умолчанию `<meta-dir>/node`), `Dir.Load()`,
   `decideMode`. Ошибка → `logger.Fatalf`.
3. `modeInit` → `runInit`. Это должно произойти ДО построения
   `tlsMaterial` (там, где сейчас собирается `tlsconf.Config{…}` перед
   `setupTLS`).
4. Режим ≠ static → `tlsMaterial.CertFile/KeyFile/CAFile` =
   `Dir.CertFile()/KeyFile()/CAFile()`. Остальные поля — как есть.
5. При открытии raft (`meta.OpenRaft(meta.RaftConfig{…})`):
   - `Peers`: для `modeInit` — `[raft_addr]`; для `modeEnrolled` —
     `raft_addr` из `node.json` плюс `raft_addr` всех `peers`;
   - `ProxyPeers` — параллельный список `proxy_addr`;
   - `Join`: `false` только для `modeInit`, иначе `true`.
   Существующие проверки «`-raft` требует `-raft-peers`» и
   «`-raft-proxy` требует `-raft-proxy-peers`» выполнять только в
   статическом режиме.
6. `modeInit`: после открытия raft дождаться лидера и вызвать
   `finishInit`. Ожидание — по образцу существующего повтора boot-записей
   (в `main.go` есть цикл, который повторяет запись, пока meta только для
   чтения; найди его по комментарию про read-only meta и используй тот же
   приём).
7. В лог при старте в режиме ≠ static одной строкой: режим, `cluster_id`,
   `node_id`, имя.

## Тесты

`pkg/enroll/state_test.go`:

| Тест | Что |
|---|---|
| `TestDirSaveLoad` | круговая запись `NodeState`; права файлов и каталогов; `Load` без файла → `nil, nil` |
| `TestDirLoadRejects` | `version: 2`; неизвестный `phase`; битый JSON |
| `TestLoadOrCreateKeyStable` | второй вызов возвращает тот же ключ |
| `TestWriteCertChain` | в `tls/node.crt` два блока: лист, затем CA; `tls.LoadX509KeyPair` читает пару |
| `TestAdvertiseAdmin` | `10.0.0.1:8443` → как есть; `0.0.0.0:8443` + raft `10.0.0.1:9401` → `10.0.0.1:8443`; `:8443` → то же; `[::]:8443` → то же |
| `TestCollectSANs` | дубли, `0.0.0.0`, IPv6 в скобках, имя хоста, extra |
| `TestValidName` | допустимые и недопустимые имена |

`pkg/meta/records_nodes_test.go` (на `DirStore`, `t.TempDir()`):
`TestCreateNodeOnce` (второй `CreateNode` с тем же id — ошибка),
`TestClusterInfoOnce`, `TestListNodes`.

`cmd/unistord/nodestate_test.go`:

| Тест | Что |
|---|---|
| `TestDecideMode` | таблица: каждая строка таблицы режимов; каждый запрещённый флаг даёт ошибку; `-init` вместе с `-join`; несовпадение `-raft` с `node.json`; отсутствие каждого обязательного флага |
| `TestDecideModeIgnoresInitWhenReady` | `phase="ready"` + `-init` → `modeEnrolled` без ошибки |
| `TestRunInitIdempotent` | два вызова подряд: те же `cluster_id`, `node_id`, тот же ключ и тот же CA |
| `TestFinishInit` | на `DirStore`: записи созданы, `node.json` стал `ready`; повторный вызов — без ошибки |

## Ручная проверка (записать вывод в отчёт)

```
D=$(mktemp -d)
GOWORK=off go run ./cmd/unistord -meta-dir $D/meta -state-dir $D/node -init \
  -raft 127.0.0.1:19401 -raft-proxy 127.0.0.1:19501 \
  -http 127.0.0.1:18443 -admin-token test &
sleep 5
curl -sk -H 'Authorization: Bearer test' https://127.0.0.1:18443/v1/status
ls -l $D/node $D/node/tls $D/node/ca
kill %1; wait
# второй запуск теми же флагами — должен подняться без -init-логики
```

Во втором запуске в логе режим `enrolled`, `cluster_id` тот же.

## Не делать

- Не менять поведение при отсутствии новых флагов.
- Не реализовывать `-join` и HTTP API — это шаги 04–05.
- Не трогать `Reload`/перечитывание CA.

## Приёмка

Проверки правила 7 зелёные. Старые тесты `cmd/unistord` проходят без
правок. Ручная проверка выполнена. Коммит: `unistord: состояние ноды и
-init — кластер из одной ноды со встроенным CA`.
