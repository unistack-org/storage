# 11. `pkg/xts` — обёртка go-encryptions/xts (data path)

**Статус:** todo | **Зависит от:** 01 | **Блокирует:** 12, 21 | **Оценка:** 3

## Цель

Создать пакет `pkg/xts` (чистый Go, `CGO_ENABLED=0`) — тонкая обёртка над
`github.com/go-encryptions/xts` (A3), которая шифрует/расшифровывает **4K-сектора
виртуального диска** AES-XTS (plain64) с правильным tweak и без лишних аллокаций.
Это **единственный** пакет, который знает про алгоритм; `pkg/client` вызывает его
через узкий интерфейс.

## Скоуп / вне скоупа

**В скоупе:**
- `Cipher` (обёртка `xts.Cipher`), создание из DEK (64 B для AES-256-XTS).
- Шифрование/расшифровка **одного 4K-сектора** и **батча последовательных 4K-секторов**.
- Тweak = логический номер 4K-сектора = `offset/4096 + iv_tweak` (A2).
- In-place (dst == src) и zero-alloc (буферы из buffer pool).
- Метрика/алерт деградации (fallback без AES-NI) — Q21.

**Вне скоупа:**
- Детекция нулей/спарса (на уровне клиента, A6) — нули сюда **не** приходят.
- Шифрование metadata (только data, Q10).
- AEAD/аутентификация (Q3, вне скоупа v1).
- Управление ключами (это 13).

## Дизайн

### Интерфейс

```go
package xts

// Cipher — обёртка над xts.Cipher (go-encryptions/xts).
// Создаётся один раз на volume (DEK + iv_tweak), переиспользуется.
type Cipher struct { /* c *xts.Cipher; ivTweak uint64 */ }

// New — создаёт cipher из DEK.
//   key: 64 B для AES-256-XTS (конкатенация двух 32B AES-ключей) или
//        32 B для AES-128-XTS. ivTweak: сдвиг tweak (v1 = 0).
func New(key []byte, ivTweak uint64) (*Cipher, error)

// EncryptSector — шифрует ОДИН 4K-сектор in-place.
//   offset: байтовый офсет сектора в виртуальном диске (кратен 4096).
//   buf: ровно 4096 B (целые блоки по 16 B).
func (c *Cipher) EncryptSector(buf []byte, offset int64) error

// DecryptSector — расшифровывает ОДИН 4K-сектор in-place.
func (c *Cipher) DecryptSector(buf []byte, offset int64) error

// EncryptSectors — шифрует батч N последовательных 4K-секторов in-place.
//   offset: офсет ПЕРВОГО сектора; len(buf) = N*4096.
//   Использует xts.EncryptSectors (батчированный tweak) — быстрее per-sector.
func (c *Cipher) EncryptSectors(buf []byte, offset int64) error

// DecryptSectors — расшифровывает батч N последовательных 4K-секторов in-place.
func (c *Cipher) DecryptSectors(buf []byte, offset int64) error
```

### Tweak (критично, A2)

```
tweak(сектор) = offset/4096 + ivTweak
```
- `offset` — **байтовый офсет сектора в виртуальном диске**, НЕ позиция внутри
  объекта/чанка. Один 4 MiB объект = 1024 сектора; если объект начинается с
  `objectIndex*4MiB`, его первый сектор имеет tweak `objectIndex*1024 + ivTweak`.
- **Обязательное условие прозрачности** для EC/rebalance/clone: tweak зависит только
  от логической позиции в диске, а не от расположения объекта в SDS.

### Псевдокод (внутренности)

```
EncryptSectors(buf, offset):
    n = len(buf)/4096
    firstSector = offset/4096 + ivTweak
    c.c.EncryptSectors(buf, buf, 4096, firstSector)   // in-place, батч
```

### Buffer pool / zero-alloc (Q9)

- `pkg/client` передаёт буферы из пула 4K-страниц (writeback) или выделенного
  буфера; `pkg/xts` **не аллоцирует** (in-place, dst == src).
- Буферы — целые блоки по 16 B, ≥1 блок (требование go-encryptions/xts).
- 4096 B = 256 блоков — всегда валидно.

### Fallback без AES-NI (Q21)

- go-encryptions/xts: amd64 (AES-NI) + arm64 (ARMv8 AES+NEON) asm;
  riscv64/loong64/ppc64le/s390x — per-block fallback (тот же результат, медленнее).
- Метрика `xts_fallback_total` (счётчик вызовов на fallback-архитектурах) + алерт
  деградации. На amd64/arm64 fallback не ожидается.

## Шаги

- [ ] `go.mod`: добавить `github.com/go-encryptions/xts` (v0.3.2, проверить latest).
- [ ] Реализовать `Cipher`, `New` (валидация размера ключа: 32/48/64 B).
- [ ] Реализовать `EncryptSector`/`DecryptSector` (один 4K-сектор, in-place).
- [ ] Реализовать `EncryptSectors`/`DecryptSectors` (батч, `EncryptSectors` API).
- [ ] Тweak: `offset/4096 + ivTweak`; проверить на границе объекта (1024-й сектор).
- [ ] Метрика fallback (Q21).
- [ ] Unit-тесты: векторы IEEE 1619 / FIPS 181 (см. 22), round-trip, батч vs per-sector.

## Критерии приёмки

- `EncryptSectors` → `DecryptSectors` round-trip: данные восстанавливаются идентично.
- Tweak: сектор с `offset` шифруется tweak'ом `offset/4096 + ivTweak` (проверить
  на границе объекта: сектор 0 и сектор 1023 одного объекта дают разные ciphertext).
- In-place: `dst == src` работает (нет аллокаций, `testing.AllocsPerRun` = 0).
- Батч == per-sector: `EncryptSectors` на N секторах == N × `EncryptSector` (по
  ciphertext) — подтверждает корректность батчированного tweak.
- Векторы IEEE 1619 / FIPS 181 проходят (см. 22).

## Тесты

- `TestRoundTrip`: encrypt→decrypt, сравнение.
- `TestTweakBoundary`: tweak на границе объекта (сектор 0 vs 1023).
- `TestBatchEqualsPerSector`: батч == поштучно (ciphertext-равенство).
- `TestAllocsZero`: `testing.AllocsPerRun` на hot path = 0.
- `TestKnownVectors`: IEEE 1619 / FIPS 181 (векторы — в 22).
- `TestKeySizeValidation`: неверный размер ключа → ошибка.

## Риски и открытые вопросы

- **Tweak-коллизия** — если tweak зависит от позиции в объекте (а не в диске),
  EC/rebalance/clone сломают прозрачность. Критично проверить (A2, 22).
- **Q1 (AES-128 vs 256)** — влияет на размер DEK (32 vs 64 B). Дефолт AES-256.
- **Q21 (fallback)** — метрика/алерт; на amd64/arm64 не ожидается.
- **go-encryptions/xts API** — сверить сигнатуры `EncryptSectors` на v0.3.2
  (порядок аргументов dst/src/sectorSize/firstSector) на момент реализации.
