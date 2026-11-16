# 10. `pkg/luks2` — чистый Go read/write LUKS2-заголовка

**Статус:** todo | **Зависит от:** 01 | **Блокирует:** 12, 13, 20 | **Оценка:** 4

## Цель

Создать пакет `pkg/luks2` (чистый Go, `CGO_ENABLED=0`), который **пишет** и **читает**
LUKS2-заголовок (binary header + JSON area) по спецификации cryptsetup, чтобы:
- payload был бит-совместим с `cryptsetup open --header <hdr>` (`aes-xts-plain64`,
  `sector_size=4096`);
- заголовок можно было хранить detached (в control-plane meta DB) и использовать для
  interop-тестов и export/backup.

**Важно:** клиент (`pkg/client`) **не использует** этот пакет для шифрования — он получает
DEK + параметры напрямую из control plane (A5). `pkg/luks2` нужен control plane (создание/
хранение заголовка) и interop-тестам (20).

## Скоуп / вне скоупа

**В скоупе:**
- Write: бинарный заголовок + JSON area (keyslots, segments, digests, config), AF-split,
  checksum, detached (payload offset = 0).
- Read: парсинг + валидация (magic, version, checksum, JSON, segments, keyslots).
- AF-split/merge (anti-forensic) для keyslot key.
- Argon2id (через `golang.org/x/crypto/argon2`).

**Вне скоупа:**
- Шифрование данных (это `pkg/xts`, задача 11).
- LUKS1 (только LUKS2).
- AEAD/аутентификация данных (Q3, вне скоупа v1).
- Использование клиентом (клиент не парсит заголовок).

## Дизайн

### Бинарный заголовок (4096 B, один сектор)

> **ВНИМАНИЕ:** точные офсеты **обязательно** сверить с LUKS2 spec
> (`docs/on-disk-format-luks2.pdf`, Figure 2) и исходниками cryptsetup на момент
> реализации. Ниже — раскладка по spec (все поля **big-endian**).

```
Offset  Size  Field
0       6     magic "LUKS\xba\xbe" (primary) / "SKUL\xba\xbe" (secondary)
6       2     version (uint16) = 2
8       8     hdr_size   (uint64) // размер binary+JSON, байты (см. Table 1)
16      8     seqid      (uint64) // sequence id, 0 для v1
24      48    label
72      32    csum_alg   // "sha256"
104     64    salt
168     40    uuid
208     48    subsystem
256     8     hdr_offset (uint64) // офсет от начала устройства, байты
264     184   _padding
448     64    csum       // SHA-256 (binary header [csum обнулено] + JSON area)
512     3584  _padding4096 (7 × 512 B, zero)
```

Итого **4096 B** (один сектор; реально используется 512 B, остальное padding).

### Размер заголовка (A8: 3 keyslots, размер зависит от шифра)

`hdr_size` (binary + JSON) — только значения из **Table 1** spec. **Выбрано
`hdr_size = 65536` (64 KiB)**:
- Заголовок хранится **дважды** (primary + secondary): `2 × 64 KiB = 128 KiB`.
- Keyslot-область = `3 × (DEK_size × 4000)` байт (округление до 512 B).

**[GOTCHA] AF stripe = 4000 (хардкод cryptsetup).** cryptsetup использует
**константу `LUKS_STRIPES = 4000`** (`lib/luks1/luks.h`) в `AF_split`/`AF_merge`/
`AF_split_sectors` — **не** поле `af.stripes` из JSON (оно пишется при alloc и
показывается в dump, но при open cryptsetup читает только `af.hash`). Поэтому
размер keyslot-области **нельзя** произвольно уменьшать (4 stripe × 32 KiB =
128 KiB — **несовместимо** с cryptsetup):

| Шифр | DEK | keyslot (DEK × 4000) | 3 keyslots | Итого (2×hdr + 3×keyslot) |
|---|---|---|---|---|
| **AES-256-XTS** | 64 B | 256 000 B = **250 KiB** | 750 KiB | **878 KiB** |
| **AES-128-XTS** | 32 B | 128 000 B = **125 KiB** | 375 KiB | **503 KiB** (≈ 512 KiB) |

Цель 512 KiB (решение пользователя) достигается при **AES-128-XTS** (~503 KiB);
при AES-256-XTS заголовок = 878 KiB. Заголовок detached (в meta DB), выравнивание
под erase-блоки SSD/SD не требуется.

### JSON area (обязательные поля)

```json
{
  "luks2": {
    "version": "2.0.0",
    "label": "<volume-name>",
    "uuid": "<uuid>",
    "segments": [
      {
        "offset": 0,
        "size": "<data-size>",
        "digest": "sha256",
        "flags": ["active"],
        "data": { "offset": 0, "size": "<data-size>" },
        "encryption": {
          "cipher": "aes-xts-plain64",
          "cipher_mode": "xts",
          "key_size": 512,
          "hash": "sha256",
          "pbkdf": {
            "memory": 1048576, "iterations": 4, "parallelism": 4,
            "hash": "sha256", "type": "argon2id"
          },
          "sector_size": 4096,
          "iv_offset": 0,
          "flags": []
        }
      }
    ],
    "keyslots": [
      {
        "af": {
          "type": "luks1",
          "hash": "sha256",
          "stripes": 4000
        },
        "kdf": {
          "type": "argon2id",
          "memory": 1048576, "time": 4, "cpus": 4,
          "salt": "<base64 32 B>"
        },
        "area": {
          "type": "raw",
          "offset": 131072, "size": 256000,
          "encryption": "aes-xts-plain64",
          "key_size": 64
        },
        "key_size": 64,
        "type": "luks2"
      },
      { "...": "keyslot 2 (аналогично, area.offset = 387072)" },
      { "...": "keyslot 3 (аналогично, area.offset = 643072)" }
    ],
    "digests": [
      { "algorithm": "sha256", "value": "<data-digest>", "all": true }
    ],
    "config": { "flags": [] }
  }
}
```

**Как формируется `segments[0]` (наш случай):**
- `data.offset = 0` — **detached header**: payload начинается с байта 0 data-устройства
  (заголовок не на data-устройстве, а отдельно в meta DB).
- `encryption.cipher = "aes-xts-plain64"`, `sector_size = 4096`.
- `encryption.key_size = 512` (биты) для AES-256-XTS (64 B DEK); 256 для AES-128-XTS.
- `encryption.iv_offset = <iv_tweak>` — это наш **iv_tweak**: tweak = `offset/4096 + iv_offset`.
  Для v1 `iv_offset = 0` (tweak = чистый номер 4K-сектора), если не нужен сдвиг.
- `pbkdf` — Argon2id с фиксированными параметрами (Q4: m=1GiB, t=4, p=4).

### AF-split / merge (anti-forensic)

Ключевой материал keyslot (DEK) разбивается на **4000 stripe** (хардкод cryptsetup,
`LUKS_STRIPES`), чтобы компрометация одного stripe не раскрывала весь ключ.
Размер keyslot-области = `DEK_size × 4000` байт (округление до 512 B):
**250 KiB** (AES-256) / **125 KiB** (AES-128).

**Offsets keyslot-области** (от начала устройства, пример для AES-256, 250 KiB/keyslot):
```
keyslot area start = 128 KiB (после 2×hdr_size = 2×64 KiB)
keyslot 0: offset 128 KiB,  size 250 KiB
keyslot 1: offset 378 KiB,  size 250 KiB
keyslot 2: offset 628 KiB,  size 250 KiB
```
(Каждый keyslot-объект в JSON хранит `area.offset`/`area.size` от начала устройства;
валидация — что offset+size внутри keyslot-области. Для AES-128: 125 KiB/keyslot,
offsets 128 / 253 / 378 KiB.)

**Split (write)** — по `lib/luks1/af.c` (cryptsetup):
```
bufblock = 0
for i in 0..4000-2:                    // 4000 stripe, LUKS_STRIPES
    rnd_i = random(DEK_size)           // криптографический случайный блок
    bufblock = diffuse(rnd_i XOR bufblock)   // diffuse = H(iv=i || data) по блокам
    dst[i] = rnd_i
dst[3999] = DEK XOR bufblock           // последний stripe вычисляется
```

**Merge (read):**
```
bufblock = 0
for i in 0..4000-2:
    bufblock = diffuse(src[i] XOR bufblock)
DEK = src[3999] XOR bufblock
```

**[GOTCHA] `diffuse` = прямой hash с IV, НЕ HMAC.** `diffuse` (af.c) делит блок на
подблоки по `digest_size` (32 B для sha256) и для каждого считает
`H(iv_be32(i) || block)` (прямой SHA-256, **не** HMAC). Критично для interop с
cryptsetup — при ошибке cryptsetup не сможет восстановить ключ.

### Checksum

`checksum = SHA-256(binary_header[checksum-поле обнулено] + json_area)`.
При write: вычислить SHA-256 по бинарному заголовку (с нулевым checksum-полем) + JSON,
записать в checksum-поле. При read: пересчитать и сравнить.

### Что cryptsetup проверяет при open

1. Magic `"LUKS\xba\xbe"` + version = 2.
2. Checksum (SHA-256) совпадает.
3. JSON-область парсится, структура валидна.
4. `segments[0].encryption` валиден (cipher, sector_size, key_size).
5. Keyslots валидны: AF-merge восстанавливает ключ, PBKDF (Argon2id) сходится.
6. Data digest (если `all: true`) совпадает с реальными данными.

### Известные грабли

- **[GOTCHA] AF `diffuse` = прямой hash с IV, не HMAC** (см. выше).
- **[GOTCHA] AF stripe = 4000 (хардкод cryptsetup)** — `LUKS_STRIPES = 4000`
  (`lib/luks1/luks.h`); `af.stripes` из JSON при open **не читается** (только
  `af.hash`). Писать в JSON `stripes: 4000` и использовать 4000 stripe в
  AF-split/merge. Нестандартное число stripe (4/1000) → cryptsetup не откроет.
- **[GOTCHA] Размер keyslot = DEK_size × 4000** (округление до 512 B): 250 KiB
  (AES-256) / 125 KiB (AES-128). Не 128 KiB.
- **[GOTCHA] Две копии заголовка** — LUKS2 хранит заголовок **дважды** (primary +
  secondary, magic `LUKS\xba\xbe` / `SKUL\xba\xbe`). Пишем **обе** копии (по 64 KiB,
  итого 128 KiB) и держим в синхроне (одинаковый JSON, одинаковый checksum).
- **Argon2id память** — m=1GiB требует 1 GiB RAM на keyslot-операцию; в CI/тесты
  использовать уменьшенные параметры (отдельный тестовый профиль).
- **`sector_size=4096`** — QEMU `luks`-драйвер сейчас LUKS1/512; LUKS2/4096 — известное
  ограничение (не требование, A4).

## Шаги

- [ ] Создать `pkg/luks2/` (package `luks2`), `go.mod` — добавить `golang.org/x/crypto`
      (argon2, pbkdf2).
- [ ] Определить структуры: `Header` (бинарный), `JSONArea`, `Segment`, `KeySlot`,
      `Digest`, `Config`, `PBKDF`, `Encryption`.
- [ ] Реализовать `WriteHeader(w io.Writer, h *Header) error`:
      - бинарный заголовок (4096 B) + JSON area (60 KiB, hdr_size=64 KiB);
      - AF-split для keyslot key;
      - Argon2id (pbkdf);
      - checksum (SHA-256);
      - detached: `data.offset = 0`.
- [ ] Реализовать `ReadHeader(r io.Reader) (*Header, error)`:
      - парсинг бинарного + JSON;
      - валидация magic/version/checksum;
      - AF-merge для keyslot key.
- [ ] Реализовать AF-split/merge (`afSplit`, `afMerge`) с **прямым hash** (не HMAC).
- [ ] Реализовать Argon2id-обёртку (через `x/crypto/argon2`).
- [ ] Unit-тесты: round-trip (write→read), checksum, AF-split/merge, валидация.
- [ ] Сверить бинарную раскладку с LUKS2 spec + исходниками cryptsetup (зафиксировать
      commit spec в PR).

## Критерии приёмки

- `WriteHeader` → `ReadHeader` round-trip: все поля восстанавливаются идентично.
- Checksum: повреждение любого байта → `ReadHeader` возвращает ошибку.
- AF-split/merge: round-trip восстанавливает исходный key material.
- **Interop (критично, см. 20):** `cryptsetup open --header <наш-hdr> <payload>` успешно
  открывает наш payload (AES-256-XTS, plain64, 4096).
- JSON-область валидна по схеме LUKS2 (проверить `cryptsetup isLuks` / `dump`).
- `sector_size=4096`, `cipher=aes-xts-plain64`, `iv_offset` = iv_tweak.
- Detached: `data.offset = 0`.
- **Размер заголовка** (A8): `hdr_size=65536`, 2×hdr (128 KiB) + 3×keyslot
  (`DEK_size × 4000`): **878 KiB** (AES-256) / **503 KiB** (AES-128).
- **3 keyslots** (A8): каждый `DEK_size × 4000` (250 KiB / 125 KiB), AF **4000 stripe**.

## Тесты

- `TestHeaderRoundTrip`: write→read, сравнение всех полей.
- `TestChecksumDetectsCorruption`: повреждение байта → ошибка.
- `TestAFSplitMerge`: round-trip key material.
- `TestArgon2id`: сверка с известным вектором (x/crypto/argon2 test vector).
- `TestDetachedOffset`: `data.offset == 0`.
- `TestSectorSize4096`: `encryption.sector_size == 4096`.
- Interop-тесты — в задаче 20 (требуют cryptsetup/losetup, privileged CI).

## Риски и открытые вопросы

- **Точная бинарная раскладка** — обязательна сверка с spec (офсеты могут отличаться).
  Если раскладка неверна — cryptsetup не откроет payload (критично для interop).
- **AF stripe = 4000 (хардкод cryptsetup)** — `LUKS_STRIPES = 4000`; `af.stripes` из
  JSON при open не читается. Писать 4000 и использовать 4000 stripe в AF-split/merge.
  Нестандартное число stripe → cryptsetup не откроет (зафиксировать в 20).
- **Argon2id m=1GiB** — тяжёлый для CI; нужен тестовый профиль с уменьшенными параметрами.
- **Q1 (AES-128 vs 256)** — влияет на `key_size` (256 vs 512 бит) **и на размер
  заголовка** (A8: 503 KiB vs 878 KiB). Дефолт AES-256.
- **Q5 (3 keyslots)** — решено (A8): 3 keyslots × `DEK_size × 4000`
  (250 KiB / 125 KiB), AF 4000 stripe.
