# Шаг 02 — `pkg/meta`: изменение состава raft в рантайме

Сейчас состав raft задаётся один раз при `Bootstrap`. Этот шаг добавляет
learner'ов, повышение, удаление и режим «не делать Bootstrap». К демону
ничего не подключается: новое API пока никто не вызывает.

Читать: `CONTRACT.md` раздел 8; `facts.md` F2–F8, F13, F16.
Менять только `pkg/meta/raftstore.go`, `pkg/meta/raftproxy.go`,
`pkg/meta/rafttransport.go` (только если нужно для F13) и тесты.

Перед правкой прочитай целиком функции: `start`, `run`, `handleReady`,
`wireMembership`, `proposeOnce`, `currentStatus`, `RaftMembers`,
`lastConfState` (`raftstore.go`); `startProxy`, `handleProxyApply`,
`proxyForward` (`raftproxy.go`).

## 1. `RaftConfig.Join`

Добавить поле в `RaftConfig`:

```go
// Join: this node joins an existing group. It never bootstraps, even on
// empty storage; it waits to be contacted by the leader.
Join bool
```

В `start()` условие bootstrap `fresh && len(s.cfg.Peers) > 0` дополнить
`&& !s.cfg.Join`. Больше в `start()` ничего не менять.

## 2. Learner'ы в `wireMembership`

Сейчас адрес из `Context` запоминается только для `ConfChangeAddNode`,
а пиры добавляются только из `cs.GetVoters()`.

- Ветку `ConfChangeAddNode && len(Context) > 0` распространить на
  `ConfChangeAddLearnerNode`.
- Вспомогательную `inCS` и финальный цикл `for _, id := range
  cs.GetVoters()` распространить на `cs.GetLearners()`.

Удаление (`ConfChangeRemoveNode`) в `wireMembership` не обрабатывать:
в интерфейсе транспорта нет удаления пира, а raft перестаёт слать сообщения
не-участнику сам.

## 3. `Members()` и `LearnerLag`

```go
type RaftMember struct {
	ID      uint64
	Addr    string
	Leader  bool
	Learner bool // новое поле
}
```

- `RaftMembers()` НЕ менять: он отдаёт только voters и используется в метриках.
- Добавить `Members() []RaftMember`: voters (`Learner=false`), затем
  learners (`Learner=true`), из `lastConfState()`.
- Добавить `LearnerLag(raftAddr string) (lag uint64, ok bool)`.
  `s.node` можно трогать только из горутины `run`. Сделай по образцу
  `statusc`: новый канал запросов, в `run` новый `case`, который берёт
  `s.node.Status()`, находит `Progress[memberID(raftAddr)]` и отвечает.
  `ok=false`, если нода не лидер, участника нет или он не learner.
  `lag = lastIndex − Match` (0, если `Match >= lastIndex`).
  Таймауты ожидания — как в `currentStatus` (2 с).

## 4. `ChangeMember`

Типы `MemberChange`, константы и сигнатура — из `CONTRACT.md` раздел 8.

Соответствие:

| kind | raftpb | Context |
|---|---|---|
| `MemberAddLearner` | `ConfChangeAddLearnerNode` | `[]byte(raftAddr)` |
| `MemberPromote` | `ConfChangeAddNode` | `[]byte(raftAddr)` |
| `MemberRemove` | `ConfChangeRemoveNode` | пусто |

`NodeId = memberID(raftAddr)`. Использовать `raftpb.ConfChange` (V1).

**Идемпотентность.** До предложения посмотреть `lastConfState()`:

- `MemberAddLearner`: участник уже voter или learner → `nil`;
- `MemberPromote`: уже voter → `nil`; не участник → ошибка
  `ErrNotMember` (новая экспортируемая);
- `MemberRemove`: не участник → `nil`.

**Только одно изменение за раз.** etcd-raft молча заменяет второе
предложение пустой записью, пока первое не применено (F6). Поэтому:

1. На лидере все `ChangeMember` сериализуются одним мьютексом
   (`confMu sync.Mutex` в `RaftStore`).
2. Предложение передаётся в `run` через новый канал (по образцу `propc`);
   в `run` новый `case` вызывает `s.node.ProposeConfChange(cc)`.
3. После предложения опрашивать `lastConfState()` раз в 50 мс, пока состав
   не отразит изменение. Нет изменения за 2 с — предложить ещё раз. Всего
   не дольше `raftApplyTimeout`; затем `ErrNoQuorum`.
4. Уважать `ctx` и `s.stopc` (`ErrClosed`).

**Не лидер.** Если `currentStatus()` говорит, что лидер — не эта нода,
переслать лидеру через write-proxy:

- новый обработчик `POST /member` в `startProxy` рядом с `/apply`;
- тело `{"kind": <int>, "addr": "<raft_addr>"}`; ответ
  `{"ok": bool, "error": "<текст>", "leader": "<raft addr>"}`;
- обработчик выполняет изменение, только если сам лидер; иначе отвечает
  `ok=false` с адресом лидера (по образцу `handleProxyApply`);
- клиентская часть — по образцу `proxyForward`: тот же выбор схемы и
  TLS-конфига, тот же таймаут. До 20 попыток с паузой 150 мс, как в `apply`.

Нет лидера → `ErrNoQuorum`. Proxy не настроен, а нода не лидер →
`ErrNotLeader`.

## 5. Proxy-адрес из реестра нод

`proxyForward` и новый клиент `/member` находят адрес лидера в `pr.Peers`.
У ноды, вошедшей через enroll, лидером может стать нода, которой в этой
карте нет.

Вынести поиск в один метод:

```go
// proxyAddrFor returns the write-proxy address of the member whose raft
// address is raftAddr: the static map first, then the node registry.
func (s *RaftStore) proxyAddrFor(raftAddr string) (string, bool)
```

Вторая ступень: пройти по ключам префикса `nodes` в FSM (читать
`s.kvs` под `s.mu.RLock()`), разобрать JSON, вернуть `proxy_addr` записи,
у которой `raft_addr == raftAddr` и `status == "active"`.

Структуру `NodeInfo` и константу `PrefixNodes` добавь в
`pkg/meta/records.go` уже сейчас, ровно по `CONTRACT.md` раздел 4 (вместе с
`ClusterInfo`, `EnrollToken`, `PrefixCluster`, `PrefixEnrollTokens`).
Функций доступа к ним в этом шаге не писать.

Тексты ошибок `proxyForward` про `-raft-proxy-peers` оставить как есть для
случая, когда адрес не найден ни там, ни там.

## Тесты (`pkg/meta/raftmember_test.go`, новый файл)

Строить ноды по образцу `testRaftCluster`. Понадобится помощник, который
добавляет на ту же шину ноду с `Join: true` и пустым `Peers` — напиши его
в тестовом файле. Если шина не позволяет подключить ноду после старта
(F13) — остановись и опиши, что мешает.

| Тест | Сценарий |
|---|---|
| `TestRaftJoinNeverBootstraps` | одна нода с `Join:true` и `Peers=[self]` на пустом хранилище: через 2 с `Leader()==""`, `Members()` пуст |
| `TestRaftAddLearner` | кластер из 1 ноды; новая нода `Join:true`; `ChangeMember(AddLearner)` на лидере; запись, сделанная на лидере, читается на learner'е; `Members()` на обеих показывает learner'а с адресом |
| `TestRaftLearnerWritesViaLeader` | то же + `Put` на learner'е проходит и читается на лидере. Если в тестовой шине нет write-proxy — проверь через `ChangeMember`/`Put`, вызванные на лидере, а пересылку покрой тестом ниже |
| `TestRaftPromote` | learner → `ChangeMember(Promote)` → он в `RaftMembers()`; остановить старого лидера → оставшаяся нода НЕ становится лидером в кластере из двух (кворум 2), затем поднять третью как learner+promote и убедиться, что кластер из трёх переживает остановку одной |
| `TestRaftRemove` | 3 voters, удалить одного: `RaftMembers()` на живых — два; запись проходит |
| `TestRaftChangeMemberIdempotent` | дважды AddLearner, дважды Promote, дважды Remove — без ошибок; Promote не-участника → `ErrNotMember` |
| `TestRaftChangeMemberConcurrent` | два AddLearner разных нод одновременно из двух горутин — оба участника в составе (проверка сериализации из пункта 4) |
| `TestRaftLearnerLag` | на лидере `ok=true` для learner'а; на не-лидере `ok=false`; для voter'а `ok=false` |
| `TestRaftLearnerSurvivesRestart` | learner закрыт и открыт заново на том же хранилище с `Join:true`: остаётся learner'ом, догоняет лог |
| `TestProxyAddrFromRegistry` | в FSM лежит `nodes/<id>` с `raft_addr`/`proxy_addr`: `proxyAddrFor` находит его, когда статическая карта пуста; запись `removed` не находится |
| `TestProxyMemberEndpoint` | `httptest` поверх `handleProxyMember`: на лидере выполняет, на не-лидере отвечает `ok=false` и адресом лидера |

`TestRaftJoinNeverBootstraps` должен падать, если убрать `!s.cfg.Join` из
`start()`; `TestRaftChangeMemberConcurrent` — если убрать мьютекс.
Проверь оба и напиши в отчёте.

## Не делать

- Не менять `memberID`, формат лога, формат снимка.
- Не менять `RaftMembers()` и поведение существующих тестов.
- Не добавлять удаление пира в `wireTransport`.

## Приёмка

Проверки правила 7 зелёные, включая `-race`. Все старые тесты `pkg/meta`
проходят без правок. Коммит: `meta: изменение состава raft в рантайме —
learner, promote, remove, Join`.
