# 13. Control plane: DEK/KEK, detached header, DEK API, аудит

**Статус:** todo | **Зависит от:** 01, 10 | **Блокирует:** 14, 16 | **Оценка:** 5

> **Границы репо:** SaaS control plane с «zone» и KMS — **не в этом репо**.
> В этом репо: node-level control plane = `cmd/unistord` + `api/openapi.yaml`,
> meta = `pkg/meta` (dir-backed, etcd-подобный). Задача описывает **контракт**
> (API, схемы, форматы) и ту часть, что живёт в этом репо; реализация SaaS-части —
> в её репо по этому контракту.

## Цель

Реализовать управление ключами: генерация per-disk DEK, envelope-обёртка KEK'ом из
KMS, хранение **detached LUKS2-заголовка** (A4), API выдачи развёрнутого DEK клиенту
(A5), аудит (Q18). Клиент **не парсит** LUKS2 — ему дают готовый DEK + параметры.

## Скоуп / вне скоупа

**В скоупе (контракт + часть в этом репо):**
- DEK: per-disk, 32 B (AES-128-XTS) или 64 B (AES-256-XTS) (Q1).
- Envelope: KEK из KMS оборачивает DEK (Vault-style, Q15); DEK хранится **только
  в зашифрованном виде** (wrapped).
- Detached LUKS2-заголовок (A4): хранится в control-plane meta DB (Q16),
  версионирование, бэкап.
- DEK API: клиент получает **развёрнутый** DEK + параметры (cipher, sector_size,
  iv_tweak) — A5.
- Аудит: open / key-issue / rotation; **никогда** не логировать значения ключей (Q18).

**Вне скоупа:**
- Rотация (16).
- Настройки zone/volume (14).
- LUKS2-парсер на клиенте (клиент не парсит, A5).

## Дизайн

### Модель ключей (envelope)

```
KMS (KEK)  ──wrap/unwrap──►  DEK (per-disk, 32/64 B)
                                  │
                                  ▼
                    wrapped DEK (в meta DB, зашифрован)
                                  │
                    (при open) unwrap → DEK в памяти compute-ноды
                                  │
                                  ▼
                    client: xts.New(DEK, ivTweak)  → шифрование data
```

- **KEK** живёт в KMS, никогда не покидает его (только wrap/unwrap операции).
- **DEK** — per-disk; в покое — только wrapped (в meta DB); в работе — в памяти
  compute-ноды (кэш, Q17).
- **DEK ≠ KEK**: DEK шифрует данные (AES-XTS), KEK шифрует DEK (envelope).

### Хранение (meta DB, Q16)

```
VolumeEncryption {
    volumeID     string
    enabled      bool
    algorithm    "aes-256-xts" | "aes-128-xts"   // Q1
    sectorSize   uint32   // 4096 (Q7)
    ivTweak      uint64   // v1 = 0
    dekWrapped   []byte   // DEK, обёрнутый KEK (KMS)
    dekVersion   uint32   // версия DEK (для ротации, 16)
    header       []byte   // detached LUKS2 header (878/503 KiB, A8)
    headerVersion uint32
    createdAt    time.Time
    rotatedAt    time.Time
}
```

- Хранится в control-plane meta DB (SaaS) — **не** в `pkg/meta` (dir-backed,
  node-level). `pkg/meta`/`VolumeSpec` (records.go:67) получает **ссылку/флаг**
  на шифрование, а не сами ключи.
- Версионирование: `dekVersion`/`headerVersion` — для ротации (16) и бэкапа.
- Бэкап: meta DB бэкапится; wrapped DEK в бэкапе безопасен (без KEK не раскрыть).

### DEK API (контракт, A5)

```
// Control plane → client (при OpenVolume):
GetDEK(volumeID) → {
    dek        []byte   // развёрнутый DEK (32/64 B)
    algorithm  string
    sectorSize uint32
    ivTweak    uint64
}
```

- Клиент получает **готовый** DEK + параметры — **не парсит LUKS2** (A5).
- LUKS2-заголовок нужен для **interop** (cryptsetup/QEMU, 20) и export (15),
  а не для data path.
- **TTL/кэш (Q17):** DEK кэшируется в памяти compute-ноды на время жизни volume;
  при KMS-outage — fail-closed (volume не открывается, I/O → ошибка).

### Аудит (Q18)

- События: `volume.open` (DEK unwrap), `key.issue` (новый DEK), `key.rotate` (16).
- **Запрещено логировать:** значения DEK/KEK, plaintext, ciphertext.
- Логировать: volumeID, timestamp, actor, результат (ok/err), версию DEK.

## Шаги

- [ ] Определить схему `VolumeEncryption` (контракт для SaaS meta DB).
- [ ] `VolumeSpec` (pkg/meta/records.go:67): добавить флаг/ссылку на шифрование
      (не сами ключи).
- [ ] `api/openapi.yaml`: эндпоинты DEK API (GetDEK) + схемы.
- [ ] `cmd/unistord`: node-level часть (вызов DEK API, кэш DEK в памяти).
- [ ] Envelope: wrap/unwrap DEK через KMS (интерфейс KMS — Q15).
- [ ] Хранение detached LUKS2-заголовка (878/503 KiB, A8) в meta DB (Q16).
- [ ] Аудит: события + запрет логирования ключей (Q18).
- [ ] Fail-closed: KMS-outage → volume не открывается (Q17).

## Критерии приёмки

- DEK генерируется per-disk (32/64 B), хранится **только wrapped** (в meta DB).
- `GetDEK` возвращает развёрнутый DEK + параметры; клиент шифрует data (round-trip
  через 12).
- Detached LUKS2-заголовок (878/503 KiB) хранится в meta DB, версионирован, в бэкапе.
- Аудит: события open/key-issue/rotation пишутся; значения ключей **не** в логах.
- Fail-closed: KMS-down → volume не открывается, I/O → ошибка.
- DEK кэшируется в памяти (Q17); повторный open не запрашивает KMS заново (пока кэш жив).

## Тесты

- `TestDEKGeneration`: per-disk DEK, корректный размер (32/64 B).
- `TestEnvelopeWrapUnwrap`: wrap → unwrap = исходный DEK; без KEK не раскрыть.
- `TestGetDEKAPI`: контракт (DEK + параметры), round-trip с 12.
- `TestHeaderStorage`: detached header (878/503 KiB) сохраняется/читается, версионирован.
- `TestAuditNoKeyLeak`: логи не содержат значений DEK/KEK/plaintext.
- `TestFailClosedKMSDown`: KMS-down → open → ошибка.
- `TestDEKCache`: повторный open использует кэш (нет повторного запроса к KMS).

## Риски и открытые вопросы

- **Q15 (KMS)** — **критично для старта**: без выбора KMS (интерфейс, auth
  compute-ноды) не финализируется. Дефолт: Vault-style envelope.
- **Q16 (хранилище заголовка)** — **критично для старта**: без схемы (таблица,
  размер, версионирование, бэкап) не финализируется. Дефолт: control-plane meta DB.
- **Q17 (DEK API)** — TTL/кэш/restart/KMS-outage. Дефолт: open+кэш, fail-closed.
- **Q18 (аудит)** — события + запрет логирования. Дефолт: open/key-issue/rotation.
- **Разделение репо** — SaaS-часть (KMS, meta DB) вне этого репо; здесь только
  контракт + node-level. Координация с командой SaaS.
