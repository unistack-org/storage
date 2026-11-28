# CONTRACT — enroll стораджа

Единственный источник истины. Менять только по решению пользователя.
Копия разделов 6–7 лежит в
`/Users/vtolstov/Projects/unistack/unistack/todos/storage-enroll/CONTRACT.md`;
при любой правке здесь её надо обновить.

## 1. Термины и идентификаторы

| Что | Формат | Откуда |
|---|---|---|
| `cluster_id` | UUID v4, строка в нижнем регистре | создаётся при `-init` |
| `node_id` | UUID v4 | при `-init` — сама нода; при enroll — сервер |
| имя ноды | `[a-z0-9][a-z0-9.-]{0,62}` | `-node-name`, по умолчанию `os.Hostname()` в нижнем регистре |
| raft member id | `memberID(raft_addr)` из `pkg/meta/raftstore.go` | НЕ меняется |
| `key_fp` | hex(sha256(DER PKIX публичного ключа)) | из CSR |
| `ca_fp` | hex(sha256(DER сертификата CA)) | из сертификата CA |

Роли в raft: **voter** и **learner**. Любая нода — участник raft. Learner
получает реплику meta и пишет через существующий write-proxy.

Держатель CA (**CA holder**) — нода, у которой есть файл `ca/ca.key`.

## 2. Криптография

- Все ключи — ECDSA P-256. Приватные ключи на диске — PEM `PRIVATE KEY`
  (PKCS#8). Сертификаты — PEM `CERTIFICATE`. CSR — PEM `CERTIFICATE REQUEST`.
- Сертификат CA: `CN=unistor-ca <cluster_id>`, self-signed, `IsCA=true`,
  `MaxPathLen=0`, `KeyUsage=CertSign|CRLSign`, срок 10 лет.
- Сертификат ноды:
  - `CN=<имя ноды>`;
  - URI SAN ровно один: `unistor://<cluster_id>/node/<node_id>`;
  - IP и DNS SAN — из CSR, без изменений;
  - `KeyUsage=DigitalSignature`, `ExtKeyUsage=ServerAuth,ClientAuth`;
  - `NotBefore = now − 5 мин`, `NotAfter = now + 30 дней`;
  - серийный номер — 128 случайных бит.
- Продление начинается, когда до `NotAfter` меньше 10 дней.
- CSR обязан иметь верную собственную подпись (доказательство владения
  ключом) и ключ ECDSA P-256. Subject и URI SAN из CSR игнорируются.

## 3. Токен

Строка из четырёх частей через точку, без пробелов:

```
ust1.<id>.<secret>.<ca_fp>
```

- `ust1` — версия формата.
- `<id>` — 8 случайных байт, hex, 16 символов.
- `<secret>` — 32 случайных байта, base64url без `=`, 43 символа.
- `<ca_fp>` — 64 hex-символа.

Токен одноразовый. TTL по умолчанию 3600 с, максимум 86400 с.
В meta хранится только `sha256(secret)`, сам секрет — никогда.

## 4. Meta: префиксы и записи

Константы добавляются в `pkg/meta/records.go` рядом с существующими.
Значения — JSON. Ключ без `/`.

| Константа | Префикс | Ключ | Значение |
|---|---|---|---|
| `PrefixCluster` | `cluster` | `info` | `ClusterInfo` |
| `PrefixNodes` | `nodes` | `<node_id>` | `NodeInfo` |
| `PrefixEnrollTokens` | `enrolltokens` | `<id токена>` | `EnrollToken` |

```go
type ClusterInfo struct {
	ClusterID string `json:"cluster_id"`
	CACertPEM string `json:"ca_cert_pem"`
	CreatedAt int64  `json:"created_at"` // unix seconds
}

type NodeInfo struct {
	ID           string   `json:"id"`
	Name         string   `json:"name"`
	RaftAddr     string   `json:"raft_addr"`
	ProxyAddr    string   `json:"proxy_addr"`
	AdminAddr    string   `json:"admin_addr"`
	SANs         []string `json:"sans"`           // IP и DNS из сертификата
	KeyFP        string   `json:"key_fp"`
	Voter        bool     `json:"voter"`          // желаемая роль, не фактическая
	CAHolder     bool     `json:"ca_holder"`
	Status       string   `json:"status"`         // "active" | "removed"
	CertNotAfter int64    `json:"cert_not_after"` // unix seconds
	JoinedAt     int64    `json:"joined_at"`
}

type EnrollToken struct {
	ID         string `json:"id"`
	SecretHash string `json:"secret_hash"` // hex(sha256(secret))
	Voter      bool   `json:"voter"`
	CreatedAt  int64  `json:"created_at"`
	ExpiresAt  int64  `json:"expires_at"`
	UsedAt     int64  `json:"used_at,omitempty"`
	UsedBy     string `json:"used_by,omitempty"` // node_id
}
```

Запись ноды со `status="removed"` не удаляется никогда (это надгробие:
по ней отклоняются соединения удалённой ноды).

Приватный ключ CA в meta не попадает ни в каком виде.

## 5. Состояние на ноде

Каталог `-state-dir` (по умолчанию `<meta-dir>/node`), права `0700`.

| Файл | Права | Что |
|---|---|---|
| `node.json` | 0600 | см. ниже |
| `tls/node.key` | 0600 | ключ ноды |
| `tls/node.crt` | 0644 | сертификат ноды, за ним сертификат CA (цепочка в одном файле) |
| `tls/ca.crt` | 0644 | сертификат CA |
| `ca/ca.key` | 0600 | ключ CA, только у держателей |

Каждый файл пишется через временный файл в том же каталоге + `rename`.

```json
{
  "version": 1,
  "phase": "ready",
  "cluster_id": "…",
  "node_id": "…",
  "name": "…",
  "raft_addr": "10.0.0.2:9401",
  "proxy_addr": "10.0.0.2:9501",
  "admin_addr": "10.0.0.2:8443",
  "peers": [
    {"node_id": "…", "raft_addr": "…", "proxy_addr": "…", "admin_addr": "…", "ca_holder": true}
  ]
}
```

- `phase`: `"init"` — `-init` начат, но не завершён; `"ready"` — нода в кластере.
- `peers` — подсказка для первого старта и для продления сертификата;
  собственной ноды в списке нет.
- `node.json` — точка фиксации. Есть `node.json` с `phase="ready"` → флаги
  `-init`, `-join`, `-join-token-file` игнорируются (в лог одна строка).

**Режимы демона**

| Условие | Режим |
|---|---|
| `node.json` нет, нет `-init` и `-join` | статический (как сейчас) |
| `-init` и `node.json` нет или `phase="init"` | init |
| `-join` и `node.json` нет | join |
| `node.json` c `phase="ready"` | enroll-режим |

В режимах init / join / enroll:

- обязательны `-meta-dir`, `-raft`, `-raft-proxy`, `-http`, `-admin-token`;
- запрещены (fatal при старте): `-raft-peers`, `-raft-proxy-peers`,
  `-tls-cert`, `-tls-key`, `-tls-ca`, `-tls-skip-verify`, одновременно
  `-init` и `-join`;
- TLS-материал берётся из `<state-dir>/tls/`;
- `-raft`, `-raft-proxy` должны совпадать с `raft_addr`, `proxy_addr` из
  `node.json` (иначе fatal: «смена адреса = remove + join»);
- `RaftConfig.Join=true` всегда, кроме самого прогона init
  (`phase="init"`). Нода в enroll-режиме никогда не вызывает `Bootstrap`.

**Новые флаги `unistord`**

| Флаг | Значение |
|---|---|
| `-state-dir` | каталог состояния ноды |
| `-init` | создать новый кластер на этой ноде |
| `-join` | URL admin API любой ноды кластера, `https://host:port` |
| `-join-token-file` | файл с токеном (одна строка) |
| `-node-name` | имя ноды |
| `-node-sans` | доп. SAN через запятую (IP или DNS) |

**Объявляемые адреса.** `raft_addr` = `-raft`, `proxy_addr` = `-raft-proxy`.
`admin_addr` = `-http`, если хост в нём задан и это не `0.0.0.0`/`::`;
иначе хост из `-raft` + порт из `-http`.

**SAN в CSR** = хосты из `raft_addr`, `proxy_addr`, `admin_addr`, хосты
адресов всех `-osd`/`-data-dir` (data и ctrl) + `-node-sans`. Неопределённые
адреса (`0.0.0.0`, `::`, пустой хост) пропускаются. Без дублей.

## 6. HTTP API

Все ответы — JSON. Ошибка: `{"error": "<текст>", "code": "<код>"}`.

### 6.1 `POST /v1/enroll` — без bearer-токена

Ограничение частоты: по IP клиента (без порта), 1 запрос в 2 с, burst 10;
сверх — `429 rate_limited`.

Запрос:

```json
{
  "token": "ust1.…",
  "csr_pem": "-----BEGIN CERTIFICATE REQUEST-----…",
  "name": "node2",
  "raft_addr": "10.0.0.2:9401",
  "proxy_addr": "10.0.0.2:9501",
  "admin_addr": "10.0.0.2:8443"
}
```

`token` может быть пустым только при повторе с уже известным ключом.

Ответ `200`:

```json
{
  "cluster_id": "…",
  "node_id": "…",
  "voter": false,
  "cert_pem": "…",
  "ca_pem": "…",
  "ca_key_pem": "…",
  "peers": [
    {"node_id": "…", "raft_addr": "…", "proxy_addr": "…", "admin_addr": "…", "ca_holder": true}
  ]
}
```

`ca_key_pem` присутствует только когда нода записана с `voter=true`.
`peers` — все ноды со `status="active"`, кроме самой запрашивающей.

**Порядок действий сервера (менять нельзя):**

1. Нет файла `ca/ca.key` → `421 not_ca_holder`, тело дополнительно содержит
   `"ca_holders": ["<admin_addr>", …]` (ноды с `ca_holder=true`, `active`).
2. Разобрать CSR, проверить подпись и тип ключа → иначе `400 bad_csr`.
   Вычислить `key_fp`.
3. Найти ноду с таким `key_fp`.
   - `status="active"` → **повтор**: токен не нужен и не трогается;
     `name`/адреса из запроса должны совпасть с записью (иначе
     `409 addr_in_use`); перейти к шагу 8.
   - `status="removed"` → `403 node_removed`.
4. Ключ неизвестен. Проверить токен: формат, `ca_fp` равен отпечатку CA
   кластера, запись существует, `sha256(secret)` совпадает (сравнение за
   постоянное время), не истёк, `used_at == 0`. Любой сбой →
   `401 invalid_token` (один код на все случаи, без уточнения причины).
5. Проверить запрос: имя по формату; `raft_addr`, `proxy_addr`,
   `admin_addr` — `host:port` с определённым хостом; хост каждого из трёх
   есть среди SAN в CSR → иначе `400 bad_request`.
6. Проверить конфликты с нодами `active`: совпало имя → `409 name_in_use`;
   совпал любой из трёх адресов или пересеклись SAN → `409 addr_in_use`.
   Loopback-адреса (`127.0.0.0/8`, `::1`) и имя `localhost` в проверке
   пересечения SAN не участвуют.
7. Записать, строго в этом порядке:
   1. `nodes/<node_id>` — create-only (новый `node_id`, `voter` из токена,
      `ca_holder` = `voter`, `status="active"`);
   2. токен — CAS по ревизии, прочитанной на шаге 4: `used_at`, `used_by`.
      Конфликт CAS → удалить запись ноды из 7.1 и вернуть
      `401 invalid_token`.
8. `ChangeMember(MemberAddLearner, raft_addr)` — идемпотентно.
9. Подписать сертификат, обновить `cert_not_after` в записи ноды, ответить.

Отказ на шагах 2–6 не расходует токен.

Прочие коды: `503 no_quorum` — meta только для чтения.

### 6.2 Эндпоинты под bearer-токеном

| Метод и путь | Тело запроса | Ответ |
|---|---|---|
| `POST /v1/enroll/tokens` | `{"voter": bool, "ttl_seconds": int}` | `{"token","id","voter","expires_at"}` |
| `GET /v1/enroll/tokens` | — | `{"tokens":[{"id","voter","created_at","expires_at","used_at","used_by"}]}` |
| `DELETE /v1/enroll/tokens/{id}` | — | `204` |
| `GET /v1/cluster` | — | см. ниже |
| `POST /v1/cluster/members/{node_id}/promote` | — | `204` |
| `DELETE /v1/cluster/members/{node_id}` | — | `204` |

`ttl_seconds`: 0 или отсутствует → 3600; вне `1..86400` → `400 bad_request`.
Секрет токена отдаётся ровно один раз — в ответе на создание.

`GET /v1/cluster`:

```json
{
  "cluster_id": "…",
  "ca_fingerprint": "…",
  "ca_pem": "…",
  "nodes": [
    {
      "node_id": "…", "name": "…",
      "raft_addr": "…", "proxy_addr": "…", "admin_addr": "…",
      "voter": true,
      "raft_role": "voter",
      "leader": false,
      "ca_holder": true,
      "status": "active",
      "cert_not_after": 1790000000
    }
  ]
}
```

`raft_role`: `"voter"` | `"learner"` | `"none"` — фактическое состояние из
ConfState; `voter` — желаемое из реестра.

`promote`: ставит `voter=true` в записи ноды; фактическое повышение делает
фоновый цикл (раздел 8). Ключ CA при этом ноде не передаётся.

`DELETE …/members/{node_id}`: `status="removed"` → `ChangeMember(MemberRemove)`.
Отказы: `404 not_found`; `409 last_voter` — нода единственный voter;
`409 self` — удаление ноды, на которую пришёл запрос.

В статическом режиме все эндпоинты раздела 6 отвечают `404 not_found`.

## 7. Проверка кластера joiner'ом

Joiner подключается к `-join` по HTTPS со своей проверкой вместо системной:

1. сервер прислал цепочку; последний сертификат цепочки — CA;
2. `hex(sha256(DER CA)) == ca_fp` из токена, иначе отказ;
3. листовой сертификат подписан этим CA и действителен по времени;
4. хост из URL `-join` есть среди IP/DNS SAN листового сертификата.

После ответа `200` joiner сверяет: `sha256(DER(ca_pem)) == ca_fp`,
`cert_pem` подписан этим CA и содержит его публичный ключ. Несовпадение —
ничего не записывать, fatal.

Чтобы шаг 1 работал, admin-плоскость в enroll-режиме отдаёт цепочку
«сертификат ноды + сертификат CA».

## 8. Членство в raft

```go
type MemberChange int

const (
	MemberAddLearner MemberChange = iota + 1
	MemberPromote
	MemberRemove
)

// ChangeMember меняет состав raft. Идемпотентна. На не-лидере пересылает
// запрос лидеру через write-proxy (POST /member).
func (s *RaftStore) ChangeMember(ctx context.Context, kind MemberChange, raftAddr string) error

// Members — voters и learners; RaftMembers() остаётся как был (только voters).
func (s *RaftStore) Members() []RaftMember // RaftMember получает поле Learner bool

// LearnerLag — отставание learner'а в записях лога; ok=false, если эта нода
// не лидер или адрес не learner.
func (s *RaftStore) LearnerLag(raftAddr string) (lag uint64, ok bool)
```

`RaftConfig` получает поле `Join bool`: при `true` `Bootstrap` не вызывается
никогда.

Авто-повышение: цикл раз в 5 с на каждой ноде, действует только на лидере.
Для каждой ноды `active` с `voter=true`, которая сейчас learner и у которой
`LearnerLag <= 16`, вызывает `ChangeMember(MemberPromote, raft_addr)`.
За один проход — не больше одного повышения.

## 9. Проверка сертификата пира (шаг 06)

В enroll-режиме на плоскостях `data` и `raft` (сервер и клиент) после
стандартной проверки цепочки:

1. у листового сертификата ровно один URI SAN вида
   `unistor://<cluster_id>/node/<node_id>`, `cluster_id` равен своему —
   иначе отказ;
2. запись `nodes/<node_id>` есть и `status="removed"` → отказ;
3. записи нет → соединение принимается (нода только что вошла, реплика
   meta ещё не догнала).

На raft-транспорте дополнительно: поле `From` каждого входящего сообщения
должно равняться `memberID(raft_addr)` ноды из сертификата соединения.
Несовпадение или неизвестная нода → сообщение отбрасывается.

Admin-плоскость этими проверками не затрагивается.

## 10. Продление

- Раз в час и при старте: если до `NotAfter` меньше 10 дней (или
  сертификат истёк) — новый CSR с тем же ключом.
- Держатель CA подписывает сам, локально, без сети.
- Остальные: `POST /v1/enroll` с пустым `token` на `admin_addr` держателей
  CA (из реестра, при недоступной meta — из `peers` в `node.json`);
  сервер проверяется по `tls/ca.crt`. Клиентский сертификат не требуется.
- Новый сертификат пишется атомарно, затем `tlsSetup.Reload()`.
- При старте с истёкшим сертификатом продление выполняется ДО открытия raft.
