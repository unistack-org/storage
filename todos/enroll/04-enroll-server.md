# Шаг 04 — серверная часть enroll

После шага нода в enroll-режиме выдаёт токены и принимает `POST /v1/enroll`.
Клиент (`-join`) — шаг 05; здесь API проверяется тестами и `curl`.

Читать: `CONTRACT.md` разделы 3, 4, 6, 8; `facts.md` F1, F10–F12, F18.

## 1. `pkg/enroll/service.go` — логика без HTTP

Пакет не импортирует `pkg/meta`. Всё внешнее — интерфейсы на стороне
потребителя:

```go
// Registry — реестр кластера. Реализация поверх meta.Store живёт в
// cmd/unistord.
type Registry interface {
	ClusterID(ctx context.Context) (string, error)
	Nodes(ctx context.Context) ([]Node, error)
	CreateNode(ctx context.Context, n Node) error      // create-only
	UpdateNode(ctx context.Context, n Node) error
	DeleteNode(ctx context.Context, id string) error   // только для отката 7.2
	Token(ctx context.Context, id string) (TokenRecord, int64, error) // rev для CAS
	PutToken(ctx context.Context, t TokenRecord, casRev int64) error  // casRev=0: create-only
	Tokens(ctx context.Context) ([]TokenRecord, error)
	DeleteToken(ctx context.Context, id string) error
}

// Membership — изменение состава raft.
type Membership interface {
	AddLearner(ctx context.Context, raftAddr string) error
	Promote(ctx context.Context, raftAddr string) error
	Remove(ctx context.Context, raftAddr string) error
}

// Node и TokenRecord повторяют поля meta.NodeInfo и meta.EnrollToken
// (CONTRACT раздел 4), с теми же json-тегами.

type Service struct {
	CA   *CA            // Key == nil → нода не держатель CA
	Reg  Registry
	Mem  Membership
	Now  func() time.Time
	NewID func() string // UUID; подменяется в тестах
}

type Request struct {
	Token, CSRPEM, Name, RaftAddr, ProxyAddr, AdminAddr string
}

type Response struct {
	ClusterID, NodeID string
	Voter             bool
	CertPEM, CAPEM    []byte
	CAKeyPEM          []byte // только при Voter
	Peers             []Peer
}

// Error несёт HTTP-статус и код из CONTRACT раздел 6.
type Error struct {
	Status    int
	Code      string
	Msg       string
	CAHolders []string // только для not_ca_holder
}

func (s *Service) Enroll(ctx context.Context, r Request) (*Response, error)
func (s *Service) CreateToken(ctx context.Context, voter bool, ttlSeconds int) (token string, rec TokenRecord, err error)
func (s *Service) RemoveNode(ctx context.Context, nodeID, selfID string, voterCount int) error
func (s *Service) SetVoter(ctx context.Context, nodeID string) error
```

`Enroll` реализует порядок 1–9 из `CONTRACT.md` раздел 6.1 **буквально, в
том же порядке**. К каждому пункту в коде — комментарий с его номером
(`// 6.1 step 4`). Коды ошибок — из контракта.

Замечания:

- Пункт 4: все причины отказа токена дают одну и ту же ошибку
  `401 invalid_token` с одним и тем же текстом.
- Пункт 6: проверка пересечения SAN пропускает loopback и `localhost`.
- Пункт 7.2: при конфликте CAS запись ноды из 7.1 удаляется
  (`DeleteNode`), ответ `401 invalid_token`.
- Повтор (пункт 3, `active`): сертификат выпускается заново с тем же
  `node_id`; `ca_key_pem` отдаётся, если у записи `voter=true`.
- Ошибка `Membership` → `503 no_quorum`; запись ноды и токен при этом уже
  изменены — это нормально: повтор с тем же ключом пойдёт по пункту 3.

`RemoveNode`: отказы `404 not_found`, `409 last_voter`
(`voterCount == 1` и нода — voter), `409 self`. Порядок: сначала
`status="removed"`, потом `Mem.Remove`.

## 2. `cmd/unistord/enroll_api.go` — HTTP

Новый файл. Ничего не добавляется в существующие обработчики.

- Адаптеры `Registry` поверх `meta.Store` (функции из шага 03 +
  аналогичные для токенов в `pkg/meta/records.go`: `GetEnrollToken`,
  `PutEnrollToken`, `ListEnrollTokens`, `DeleteEnrollToken`, `DeleteNode`)
  и `Membership` поверх `*meta.RaftStore.ChangeMember`.
- Помощник ответа об ошибке в формате контракта
  `{"error": "...", "code": "..."}`. Существующий `jsonError` пишет plain
  text (F10) — его не менять и для новых эндпоинтов не использовать.
- Обработчики раздела 6.2 и `POST /v1/enroll`.
- `GET /v1/cluster`: `raft_role` и `leader` — из `RaftStore.Members()`.

Регистрация маршрутов в `newAdminServer` (`cmd/unistord/admin.go`):

- эндпоинты 6.2 — на тот же `mux`, что остальные `/v1/...` (они попадают
  под `bearerGate`);
- `POST /v1/enroll` — на внешний `outer` mux, рядом с `/healthcheck`
  (он вне гейта). В enroll-режиме `-admin-token` обязателен, поэтому
  ветка `if token != ""` выполняется всегда;
- в статическом режиме маршруты раздела 6 не регистрируются вовсе.

`newAdminServer` уже принимает много аргументов. Не добавляй ещё пять:
передай один новый аргумент — указатель на структуру `enrollDeps`
(`nil` в статическом режиме) с полями: `*enroll.Service`, `enroll.Dir`,
`*enroll.NodeState`, `*enroll.Limiter`.

Ограничение частоты `POST /v1/enroll`: ключ — IP из `r.RemoteAddr` через
`net.SplitHostPort` (без порта). Параметры — из контракта.

Тело запроса читать через `io.LimitReader` на 64 КиБ.

## 3. Сборка сервиса в `main.go`

В режимах init/enrolled, после открытия raft и `finishInit`:

- `Dir.LoadCA()` → `enroll.Service{CA: …}`;
- передать `enrollDeps` в `newAdminServer`.

## 4. Авто-повышение

`cmd/unistord/promote.go`: горутина, запускаемая в enroll-режиме.
Правило — `CONTRACT.md` раздел 8, последний абзац. Логику одного прохода
вынести в функцию от интерфейсов (список нод, `Members()`, `LearnerLag`,
`Promote`), чтобы тестировать без raft. Ошибки — в лог, цикл не падает.
Останавливается по `ctx`.

## 5. Предупреждение в `/v1/status`

В `handleStatus`, там, где собираются `warnings` (F18): в enroll-режиме
добавить строку, если число voters чётное:
`raft: even number of voters (N) — add or remove a voter`.

## 6. `unistorctl`

Новый файл `cmd/unistorctl/cluster.go`, по образцу `reload.go`
(`exportFlags`, `exportRequest`, флаги `-http`, `-token`):

```
unistorctl token create [-http URL] [-token T] [-voter] [-ttl 1h]
unistorctl token ls     [-http URL] [-token T]
unistorctl token rm     [-http URL] [-token T] <id>
unistorctl member ls      [-http URL] [-token T]
unistorctl member promote [-http URL] [-token T] <node_id>
unistorctl member rm      [-http URL] [-token T] <node_id>
```

`token create` печатает в stdout ровно одну строку — токен; срок и id — в
stderr. `member ls` — таблица: имя, node_id, raft_addr, voter, raft_role,
leader, ca_holder, status. Добавить `case "token"` и `case "member"` в
`dispatch` (`cmd/unistorctl/main.go`) и строки в `usage`.

## Тесты

`pkg/enroll/service_test.go` — с реестром и membership в памяти (напиши
`fakeRegistry` с CAS-семантикой и `fakeMembership`, который записывает
вызовы):

| Тест | Что |
|---|---|
| `TestEnrollHappy` | новый ключ + токен → нода создана, токен погашен, `AddLearner` вызван с `raft_addr`, сертификат проходит `VerifyIssued` |
| `TestEnrollVoterGetsCAKey` | voter-токен → `CAKeyPEM` есть, `ca_holder=true`; обычный токен → нет |
| `TestEnrollNotCAHolder` | `CA.Key == nil` → 421 со списком держателей |
| `TestEnrollBadCSR` | → 400 `bad_csr`, токен не погашен |
| `TestEnrollTokenRejects` | таблица: неизвестный id; неверный секрет; истёк; уже использован; чужой `ca_fp`; битый формат — везде 401 `invalid_token` с одинаковым `Msg` |
| `TestEnrollValidationKeepsToken` | хост `raft_addr` не в SAN → 400; имя занято → 409; адрес занят → 409; SAN пересекаются → 409; во всех случаях токен НЕ погашен |
| `TestEnrollLoopbackSANsDoNotCollide` | две ноды на `127.0.0.1` с разными портами входят обе |
| `TestEnrollIdempotentSameKey` | повтор с тем же ключом без токена → тот же `node_id`, новый сертификат, токены не тронуты |
| `TestEnrollRemovedNode` | ключ ноды со `status="removed"` → 403 |
| `TestEnrollTokenRace` | два запроса с одним токеном и разными ключами параллельно → ровно один успех, у проигравшего нет записи ноды |
| `TestEnrollOrder` | `fakeRegistry` и `fakeMembership` пишут общий журнал вызовов; журнал равен: создать ноду → погасить токен → AddLearner → обновить ноду |
| `TestCreateTokenTTL` | 0 → 3600; 86400 ок; 86401 и −1 → 400 |
| `TestRemoveNode` | not_found; last_voter; self; успех: сначала `removed`, потом `Remove` |

`cmd/unistord/enroll_api_test.go` — `httptest` поверх реальных
обработчиков, meta — `DirStore`, membership — заглушка:

| Тест | Что |
|---|---|
| `TestEnrollEndpointNoBearer` | `POST /v1/enroll` без `Authorization` доходит до сервиса (не 401 от гейта) |
| `TestTokensEndpointNeedsBearer` | `POST /v1/enroll/tokens` без токена → 401 |
| `TestEnrollRateLimit` | 11-й запрос подряд с одного IP → 429 `rate_limited` |
| `TestErrorBodyShape` | тело ошибки — JSON с полями `error` и `code` |
| `TestClusterEndpoint` | форма ответа `GET /v1/cluster` по контракту |
| `TestStaticModeHasNoEnrollRoutes` | `enrollDeps == nil` → все пути раздела 6 дают 404 |
| `TestSecretsNotInTokenList` | в `GET /v1/enroll/tokens` нет ни секрета, ни `secret_hash` |

`cmd/unistord/promote_test.go`: learner с `voter=true` и лагом 10 →
повышен; лаг 100 → нет; `voter=false` → нет; не лидер → нет; два
кандидата → повышен один за проход.

`cmd/unistorctl/cluster_test.go`: по образцу `export_test.go` —
`token create` печатает одну строку в stdout.

## Ручная проверка (вывод в отчёт)

Поднять ноду как в шаге 03, затем:

```
unistorctl token create -http https://127.0.0.1:18443 -token test -tls-skip-verify
unistorctl token ls ...
unistorctl member ls ...
curl -sk -X POST https://127.0.0.1:18443/v1/enroll -d '{}'   # 400 bad_csr, JSON
```

## Не делать

- Не менять `bearerGate`, `jsonError`, существующие обработчики.
- Не логировать токен, секрет, `ca_key_pem`.
- Не отдавать `ca_key_pem` нодам с `voter=false`.

## Приёмка

Проверки правила 7 зелёные. Коммит: `unistord, unistorctl: enroll API —
токены, вход ноды, состав кластера`.
