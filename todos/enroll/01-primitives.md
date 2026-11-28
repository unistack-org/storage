# Шаг 01 — `pkg/enroll`: примитивы

Новый пакет без зависимостей от остального репозитория. Только стандартная
библиотека. Ничего не подключается к демону — этот шаг не меняет поведение.

Читать: `CONTRACT.md` разделы 1, 2, 3, 7.

## Файлы

Создать `pkg/enroll/` с файлами ниже. Сигнатуры — ровно такие.

### `token.go`

```go
// Token — разобранный токен ust1.<id>.<secret>.<ca_fp>.
type Token struct {
	ID     string
	Secret string
	CAFP   string
}

func NewToken(caFP string) (Token, error) // случайные id и secret
func ParseToken(s string) (Token, error)  // строгая проверка формата
func (t Token) String() string
func (t Token) SecretHash() string        // hex(sha256(secret))

// SecretMatches сравнивает за постоянное время (crypto/subtle).
func SecretMatches(secret, wantHash string) bool
```

`ParseToken` обрезает пробелы и перевод строки по краям и отклоняет: не 4
части, версию не `ust1`, неверную длину или алфавит любой части.

### `keys.go`

```go
func GenerateKey() (*ecdsa.PrivateKey, error)            // P-256
func MarshalKeyPEM(k *ecdsa.PrivateKey) ([]byte, error)  // PKCS#8, "PRIVATE KEY"
func ParseKeyPEM(b []byte) (*ecdsa.PrivateKey, error)
func KeyFingerprint(pub crypto.PublicKey) (string, error) // hex(sha256(PKIX DER))
func CertFingerprint(c *x509.Certificate) string          // hex(sha256(c.Raw))
func ParseCertPEM(b []byte) (*x509.Certificate, error)    // ровно один блок CERTIFICATE
func MarshalCertPEM(c *x509.Certificate) []byte
```

### `csr.go`

```go
// NewCSR строит CSR: CN=name, sans — IP или DNS (IP определяется net.ParseIP).
func NewCSR(key *ecdsa.PrivateKey, name string, sans []string) ([]byte, error) // PEM

// ParsedCSR — проверенный CSR.
type ParsedCSR struct {
	PublicKey *ecdsa.PublicKey
	KeyFP     string
	IPs       []net.IP
	DNSNames  []string
}

// ParseCSR проверяет подпись CSR и тип ключа (ECDSA P-256).
func ParseCSR(pemBytes []byte) (*ParsedCSR, error)

// SANs возвращает IP и DNS одной отсортированной строковой срезкой.
func (c *ParsedCSR) SANs() []string
```

### `ca.go`

```go
type CA struct {
	Cert *x509.Certificate
	Key  *ecdsa.PrivateKey // nil, если нода не держатель CA
}

func NewCA(clusterID string, now time.Time) (*CA, error)

// NodeURI возвращает "unistor://<cluster_id>/node/<node_id>".
func NodeURI(clusterID, nodeID string) string

// ParseNodeURI разбирает URI SAN; ok=false на любом другом виде.
func ParseNodeURI(u *url.URL) (clusterID, nodeID string, ok bool)

// SignNode выпускает сертификат ноды по CONTRACT раздел 2.
func (ca *CA) SignNode(csr *ParsedCSR, name, clusterID, nodeID string, now time.Time) (*x509.Certificate, error)

// NodeIdentity достаёт cluster_id и node_id из сертификата: требуется ровно
// один URI SAN нужного вида.
func NodeIdentity(c *x509.Certificate) (clusterID, nodeID string, err error)
```

Срок, KeyUsage, EKU, серийный номер — по разделу 2 контракта. Константы
`NodeCertTTL = 30 * 24 * time.Hour`, `RenewBefore = 10 * 24 * time.Hour`,
`CACertTTL = 10 * 365 * 24 * time.Hour` — экспортируемые.

### `pin.go`

```go
// PinnedTLSConfig — клиентский tls.Config для первого обращения joiner'а:
// системная проверка отключена (InsecureSkipVerify=true) и заменена
// VerifyPeerCertificate по CONTRACT раздел 7, пункты 1–4.
// host — хост из URL -join.
func PinnedTLSConfig(caFP, host string, now func() time.Time) *tls.Config

// VerifyIssued проверяет ответ enroll: ca_pem соответствует caFP, cert_pem
// подписан этим CA и содержит публичный ключ key.
func VerifyIssued(caPEM, certPEM []byte, caFP string, key *ecdsa.PrivateKey, now time.Time) (ca, cert *x509.Certificate, err error)
```

В `PinnedTLSConfig` `MinVersion = tls.VersionTLS12`. Проверка в
`VerifyPeerCertificate`: `rawCerts` должно быть не меньше двух; последний —
CA с отпечатком `caFP`; лист проверяется `x509.Certificate.Verify` с пулом из
этого одного CA и `DNSName`/IP = `host` (для IP-хоста сравнивать с
`cert.IPAddresses`, для имени — `VerifyHostname`).

### `limiter.go`

```go
// Limiter — ограничитель частоты по ключу (IP клиента): rate событий в
// секунду, burst. Потокобезопасен. Записи старше минуты удаляются.
type Limiter struct{ /* … */ }

func NewLimiter(rate float64, burst int, now func() time.Time) *Limiter
func (l *Limiter) Allow(key string) bool
```

## Тесты (`pkg/enroll/*_test.go`)

Файлы без суффикса `_linux`: идут на любой ОС.

| Тест | Что проверяет |
|---|---|
| `TestTokenRoundTrip` | `NewToken` → `String` → `ParseToken` даёт те же поля; длины частей 16/43/64 |
| `TestParseTokenRejects` | таблица плохих строк: 3 части, 5 частей, версия `ust2`, короткий id, `=` в секрете, не-hex в `ca_fp`, пустая строка |
| `TestSecretMatches` | верный секрет — true, отличающийся на символ — false |
| `TestCSRRoundTrip` | `NewCSR` → `ParseCSR`: отпечаток равен `KeyFingerprint` ключа, IP и DNS разложены верно |
| `TestParseCSRRejects` | испорченная подпись; ключ RSA; ключ Ed25519; мусор вместо PEM |
| `TestSignNode` | поля сертификата по разделу 2: CN, один URI SAN, SAN из CSR, EKU, срок 30 дней ±1 мин, цепочка проверяется пулом из CA |
| `TestSignNodeIgnoresCSRSubject` | CSR с CN=`evil` → в сертификате CN = переданное имя |
| `TestNodeIdentity` | верный URI; нет URI; два URI; чужая схема — три ошибки |
| `TestPinnedTLS` | `httptest` TLS-сервер с цепочкой «лист + CA»: верный отпечаток — запрос проходит; неверный — ошибка; сервер без CA в цепочке — ошибка; хост не в SAN — ошибка; лист подписан другим CA — ошибка |
| `TestVerifyIssued` | верный ответ; чужой CA; сертификат на чужой ключ |
| `TestLimiter` | burst 3: три `Allow` true, четвёртый false; после сдвига часов снова true; разные ключи независимы |

Для `TestPinnedTLS` часы передавай через параметр `now`, в `Limiter` —
тоже: тесты не спят.

## Не делать

- Не импортировать `pkg/meta`, `pkg/tlsconf`, `cmd/...`.
- Не добавлять Ed25519 и RSA «на будущее».
- Не писать файлы на диск в этом пакете (кроме `t.TempDir()` в тестах).

## Приёмка

Проверки правила 7 зелёные. `go list -deps ./pkg/enroll | grep unistack-org`
показывает только сам `pkg/enroll`. Коммит: `enroll: примитивы — токен, CSR,
CA, пин`.
