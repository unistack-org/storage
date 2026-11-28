# Шаг 06 — жизненный цикл сертификата и проверка пира

Три части: продление, проверка сертификата пира, удаление ноды. Делай их
тремя коммитами в указанном порядке; между частями — проверки правила 7.

Читать: `CONTRACT.md` разделы 9, 10; `facts.md` F9.

## Часть A — продление

`cmd/unistord/renew.go`:

```go
// needsRenew: true, если до NotAfter меньше enroll.RenewBefore.
func needsRenew(cert *x509.Certificate, now time.Time) bool

// renewOnce выпускает новый сертификат для того же ключа.
// Держатель CA (ca.Key != nil) подписывает локально. Остальные идут по
// admin-адресам держателей: POST /v1/enroll с пустым token.
// holders — admin_addr держателей CA.
func renewOnce(ctx context.Context, d enroll.Dir, st *enroll.NodeState, ca *enroll.CA, holders []string, sans []string, now time.Time) error
```

- Сеть: `enroll.Join` с пустым `Token`; клиент проверяет сервер обычной
  проверкой цепочки по пулу из `tls/ca.crt` (не пином). Клиентский
  сертификат не предъявлять.
- Список держателей: из реестра (`ListNodes`, `ca_holder && active`); если
  meta недоступна или пуста — из `peers` в `node.json`.
- Перебирать держателей по очереди до первого успеха.
- После успеха: `VerifyIssued` → `WriteCert` → вызывающий делает
  `tlsState.Reload()`.
- Локальная подпись у держателя: `NewCSR` → `ParseCSR` → `SignNode` с тем
  же `node_id` и именем; обновить `cert_not_after` в записи ноды (ошибку
  записи — в лог, не fatal).

Подключение в `main.go`:

1. **До открытия raft**, в режиме `modeEnrolled`: если сертификат истёк
   (`now > NotAfter`) — `renewOnce`. Не-держатель при неудаче повторяет
   каждые 30 с с записью в лог; держатель при неудаче — fatal.
2. Фоновая горутина: раз в час `needsRenew` → `renewOnce` →
   `tlsState.Reload()`. Ошибка — в лог, повтор через час.

Существующее предупреждение об истекающем сертификате в `/v1/status`
(`tlsSetup.warnings`) не менять.

Тесты `cmd/unistord/renew_test.go`:

| Тест | Что |
|---|---|
| `TestNeedsRenew` | 11 дней до конца — false; 9 дней — true; истёк — true |
| `TestRenewLocalHolder` | держатель: новый сертификат на тот же ключ и `node_id`, файл обновлён, сеть не использована |
| `TestRenewRemote` | не-держатель против `httptest`-сервера с настоящим `Service.Enroll`: запрос без токена, новый сертификат записан |
| `TestRenewTriesNextHolder` | первый держатель недоступен, второй отвечает |
| `TestRenewRemovedNode` | сервис отвечает 403 → ошибка, старый файл не тронут |

Коммит: `unistord: продление сертификата ноды`.

## Часть B — проверка сертификата пира

### B1. `pkg/tlsconf`

Добавить в `tlsconf.Config` поле:

```go
// VerifyPeer, when set, is called with the verified leaf certificate of
// every peer on the planes listed in VerifyPlanes (after the standard
// chain verification). A non-nil error aborts the handshake.
VerifyPeer   func(leaf *x509.Certificate) error
VerifyPlanes PlaneSet
```

В `Provider.ServerConfigFor(plane)` и `ClientConfigFor(plane)`: если
`VerifyPeer != nil` и плоскость входит в `VerifyPlanes` — выставить
`tls.Config.VerifyConnection`, который берёт `cs.PeerCertificates[0]` и
вызывает `VerifyPeer`. Нет сертификата пира → ошибка. Прочитай, как эти
методы строят конфиг сейчас (`baseServerConfig`, `ClientConfig`), и добавь
хук в одном месте, не дублируя.

`HTTPServerConfigFor` (admin) не трогать.

Тест `pkg/tlsconf/verifypeer_test.go`: TLS-пара клиент-сервер на
`net.Pipe` или localhost: `VerifyPeer` возвращает ошибку → рукопожатие
падает с обеих сторон; плоскость не в `VerifyPlanes` → хук не вызывается;
`VerifyPeer == nil` → поведение как раньше.

### B2. Проверяющая функция

`cmd/unistord/peerverify.go`:

```go
// peerVerifier реализует CONTRACT раздел 9, пункты 1–3.
type peerVerifier struct {
	clusterID string
	lookup    func(nodeID string) (meta.NodeInfo, bool) // чтение из локальной meta
}

func (v *peerVerifier) verify(leaf *x509.Certificate) error
```

Meta открывается позже, чем строится TLS. Поэтому `lookup` — поле,
которое заполняется после открытия raft; до этого `lookup == nil` означает
«записи нет» (пункт 3 контракта: принять). Доступ к полю — через
`atomic.Pointer`.

В `main.go`, в режимах ≠ static: `tlsMaterial.VerifyPeer = v.verify`,
`VerifyPlanes = {data, raft}`.

Тесты `cmd/unistord/peerverify_test.go`: чужой `cluster_id` → отказ; нет
URI SAN → отказ; два URI SAN → отказ; нода `removed` → отказ; нода
`active` → ок; записи нет → ок; `lookup == nil` → ок.

### B3. Привязка `From` в raft-транспорте

`pkg/meta/rafttransport.go`, `readLoop`:

- добавить в `tcpTransport` поле
  `peerID func(cs tls.ConnectionState) (uint64, bool)` и в `RaftConfig` —
  `PeerMemberID func(leaf *x509.Certificate) (uint64, bool)`;
- в `readLoop`, если соединение — `*tls.Conn` и `peerID` задан: один раз
  после рукопожатия определить id пира; для каждого `frameMessage`
  сравнить `m.GetFrom()` с ним; несовпадение или `ok=false` → сообщение
  отбросить (`continue`), соединение не рвать;
- `frameSnapshot` при `ok=false` — тоже отбросить.

В `main.go` функция строится так: `NodeIdentity(leaf)` → `lookup(node_id)`
→ `memberID(raft_addr)`. `memberID` не экспортируется — добавь в
`pkg/meta` экспортируемую обёртку `MemberID(addr string) uint64`.

Тест `pkg/meta/rafttransport_auth_test.go`: два `tcpTransport` с TLS
(сертификаты выпускай через `pkg/enroll` — это тестовая зависимость,
допустимо только в `_test.go`): сообщение с верным `From` доходит; с
чужим `From` — нет; при `peerID == nil` доходит любое (старое поведение).

Коммит: `tlsconf, meta, unistord: проверка сертификата пира в enroll-режиме`.

## Часть C — удаление ноды

Серверная логика `RemoveNode` уже есть (шаг 04). Здесь — поведение самой
удалённой ноды и проверка целиком.

- Удалённая нода продолжает работать, но её соединения отклоняются
  (часть B). В её логе раз в минуту:
  `node removed from cluster <cluster_id>; stop this daemon`. Определяется
  так: своя запись в локальной meta имеет `status="removed"`.
- `/v1/status` удалённой ноды содержит предупреждение с тем же текстом.
- Продление для удалённой ноды прекращается после первого ответа 403.

Дополнить сквозной тест шага 05 (новая функция в том же файле):

1. кластер из трёх voters + четвёртая нода D (не voter);
2. `unistorctl member rm <D>` → `GET /v1/cluster` показывает D как
   `removed`, `raft_role="none"`;
3. в течение 90 с в выводе D появляется строка `node removed from cluster`;
4. `unistorctl member rm` единственного оставшегося voter'а в кластере из
   одной ноды → ошибка `last_voter` (отдельный мини-сценарий на одной ноде);
5. `unistorctl member rm` той ноды, к которой обращён запрос → `self`.

Коммит: `unistord: поведение удалённой ноды`.

## Не делать

- Не включать `VerifyPeer` в статическом режиме.
- Не трогать admin-плоскость и NBD.
- Не рвать raft-соединение при несовпадении `From`: только отбрасывать
  сообщение (иначе нода, чья запись ещё не доехала, зациклит переподключения).
- Не реализовывать ротацию CA и список отзыва.

## Приёмка

Проверки правила 7 зелёные после каждой части. Сквозные тесты шага 05 и
части C проходят с `-count=3`. `TestClientZeroAllocGate` (`pkg/client`)
зелёный: `VerifyConnection` работает только на рукопожатии.
