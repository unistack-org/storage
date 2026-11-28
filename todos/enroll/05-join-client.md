# Шаг 05 — `-join`: вход ноды в кластер

После шага вторая и следующие ноды входят в кластер одной командой.

Читать: `CONTRACT.md` разделы 5, 6.1, 7; `facts.md` F14.

## 1. `pkg/enroll/client.go`

```go
type JoinParams struct {
	URL       string // -join, https://host:port
	Token     string // содержимое -join-token-file; "" при продлении
	Name      string
	RaftAddr  string
	ProxyAddr string
	AdminAddr string
	SANs      []string
}

// Join выполняет POST /v1/enroll.
// clientFor возвращает HTTP-клиент для сервера с данным хостом: он решает,
// как проверять сервер — пином при первом входе, пулом из tls/ca.crt при
// продлении (шаг 06).
// При ответе 421 not_ca_holder Join повторяет запрос по адресам из
// ca_holders (каждый один раз, https://<admin_addr>), вызывая clientFor
// с хостом нового адреса.
func Join(ctx context.Context, clientFor func(host string) *http.Client, key *ecdsa.PrivateKey, p JoinParams) (*JoinResult, error)

type JoinResult struct {
	ClusterID, NodeID string
	Voter             bool
	CertPEM, CAPEM    []byte
	CAKeyPEM          []byte
	Peers             []Peer
}
```

Требования:

- URL обязан иметь схему `https`; иначе ошибка до сети.
- Тело ответа читать через `io.LimitReader` на 1 МиБ.
- Ответ не `200` → ошибка с кодом и текстом из тела
  (`enroll: <code>: <error>`); токен в текст ошибки не попадает.
- При первом входе `clientFor` возвращает клиент с
  `PinnedTLSConfig(token.CAFP, host, time.Now)`.
- Таймаут одного запроса 30 с.

## 2. `cmd/unistord/nodestate.go` — `runJoin`

```go
// runJoin выполняет -join до открытия raft. Идемпотентна: ключ
// переиспользуется, повтор после сбоя идёт по ветке «известный ключ».
func runJoin(ctx context.Context, d enroll.Dir, f nodeFlags, osdAddrs []string, now time.Time) (*enroll.NodeState, error)
```

Порядок (не менять):

1. Прочитать `-join-token-file`, `ParseToken`. Файла нет или формат
   неверный → ошибка.
2. `LoadOrCreateKey`.
3. `AdvertiseAdmin`, `CollectSANs`, `NewCSR`.
4. `enroll.Join` с пином по `ca_fp` из токена.
   Сеть недоступна → повторять каждые 5 с, пока жив `ctx`, с записью в лог
   (без токена). Ответы `4xx` — fatal без повтора.
5. `VerifyIssued`. Несовпадение — ничего не писать, ошибка.
6. `WriteCert`; если пришёл `ca_key_pem` — `WriteCAKey`.
7. `Save` с `phase="ready"` и `peers` из ответа. Это последняя операция.

Сбой между шагами 4 и 7 безопасен: при следующем запуске `node.json` нет,
ключ тот же, сервер отвечает по ветке повтора (токен уже погашен — это
нормально, он не проверяется для известного ключа).

Файл токена демон не удаляет.

## 3. Подключение в `main.go`

- Заменить заглушку `-join: not implemented` из шага 03 вызовом `runJoin`
  — в том же месте, где вызывается `runInit` (до построения `tlsMaterial`).
- Дальше нода идёт по пути `modeEnrolled`: `Peers`/`ProxyPeers` из
  `node.json`, `Join: true`.
- Boot-записи (QoS-классы, crush map, регистрация OSD) у вошедшей ноды
  начнут проходить, когда лидер добавит её learner'ом и она получит лог.
  Существующий повтор при read-only meta это уже покрывает; убедись в
  ручной проверке ниже, что нода не падает по таймауту, пока ждёт.

## Тесты

`pkg/enroll/client_test.go` — против `httptest.NewUnstartedServer` с
TLS-цепочкой «лист + CA», обработчик — настоящий `Service.Enroll` с
реестром в памяти из тестов шага 04:

| Тест | Что |
|---|---|
| `TestJoinHappy` | результат проходит `VerifyIssued`; в реестре появилась нода |
| `TestJoinWrongPin` | токен с чужим `ca_fp` → ошибка TLS, сервис не вызван |
| `TestJoinRejectsHTTP` | URL `http://…` → ошибка без обращения к сети |
| `TestJoinFollowsCAHolders` | первый сервер отвечает 421 со списком, второй (держатель) выдаёт сертификат |
| `TestJoinErrorHasCodeNoToken` | ответ 401 → в тексте ошибки есть `invalid_token` и нет строки токена |

`cmd/unistord/nodestate_test.go`:

| Тест | Что |
|---|---|
| `TestRunJoinWritesState` | после `runJoin` есть `node.json` (`ready`), `tls/*`; у voter-токена есть `ca/ca.key`, у обычного — нет |
| `TestRunJoinResumesAfterCrash` | имитация сбоя: первый прогон прерван после ответа сервера (удалить `node.json` и `tls/node.crt`, оставить ключ) → второй прогон с уже погашенным токеном успешен, `node_id` тот же |
| `TestRunJoinBadIssuedCert` | сервер вернул сертификат на чужой ключ → ошибка, `node.json` не создан |

**Сквозной тест** `cmd/unistord/enroll_e2e_test.go`:

- пропускается при `testing.Short()`;
- в `TestMain` или в самом тесте собирает бинарь: `go build -o
  <tmp>/unistord ./cmd/unistord` и `unistorctl` (переменная окружения
  `GOWORK=off`);
- три процесса на `127.0.0.1` с разными портами, каждый со своим
  `-meta-dir`/`-state-dir` в `t.TempDir()`:
  1. нода A с `-init`; дождаться `GET /v1/cluster` = 200;
  2. `unistorctl token create -voter` дважды → два токена;
  3. ноды B и C с `-join` и своими токенами;
  4. ждать до 60 с: `GET /v1/cluster` на A показывает три ноды с
     `raft_role="voter"`;
  5. создать QoS-класс через admin API на C (`PUT /v1/qos/classes/e2e`) —
     запись через не-лидера; прочитать его на A;
  6. остановить A (SIGTERM); в течение 30 с на B или C `GET /v1/status`
     показывает лидера; запись через B проходит;
  7. повторно использовать первый токен четвёртой нодой → процесс
     завершается с ошибкой, в выводе `invalid_token`.
- Порты выбирать через `net.Listen("tcp","127.0.0.1:0")` + закрытие.
- Процессы завершать в `t.Cleanup`; вывод каждого — в `t.Log` при провале.

Если F14 показал, что такой тест уже есть в другом виде — используй его
приёмы запуска; если запуск процесса из теста на macOS невозможен по
причине, которую ты не можешь устранить, — остановись и опиши её.

## Ручная проверка (вывод в отчёт)

Три терминала, три каталога, как в сквозном тесте, плюс на ноде B
`-data-dir <dir>`: убедиться, что OSD ноды B регистрируется
(`GET /v1/osds` на A) после входа.

## Не делать

- Не принимать `-join` по `http://`.
- Не добавлять флаг «пропустить проверку отпечатка».
- Не писать токен в лог и в `node.json`.

## Приёмка

Проверки правила 7 зелёные; сквозной тест проходит три раза подряд
(`-count=3`). Коммит: `unistord: -join — вход ноды в кластер по токену`.
