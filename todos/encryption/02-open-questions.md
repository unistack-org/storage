# 02. Открытые вопросы

**Статус:** todo | **Зависит от:** 01 | **Блокирует:** 13, 14, 20 | **Оценка:** 0

Один сгруппированный список вопросов. У каждого: **дефолт** (принимается при отсутствии
ответа) и **влияние** (какую задачу блокирует/меняет). Ответы фиксируются в
[01-decisions.md](01-decisions.md).

## Crypto / формат

| # | Вопрос | Дефолт | Влияние |
|---|--------|--------|---------|
| Q1 | AES-128-XTS (32 B DEK) или AES-256-XTS (64 B DEK)? | AES-256-XTS | 10, 11, 13 |
| Q2 | Алгоритм/размер ключа — per-zone настройка? | да, дефолт AES-256 | 14 |
| Q3 | Data authentication (AEAD) в v1? | вне скоупа v1 | 11, 22 |
| Q4 | Argon2id: фиксированные параметры или benchmark? | фиксированные (m=1GiB,t=4,p=4) | 10 |
| Q5 | Поддержка нескольких keyslots? | да, **3 keyslots** (A8, 878/503 KiB) | 10, 16 |
| Q6 | Ротация: KEK re-wrap или DEK re-encryption в v1? | только KEK re-wrap | 16 |

## IO path

| # | Вопрос | Дефолт | Влияние |
|---|--------|--------|---------|
| Q7 | Логический/физический блок зашифрованного тома? | 4096/4096 (без RMW) | 12 |
| Q8 | Sparse/zero detection + discard/write_zeroes? | детекция до шифрования | 12 |
| Q9 | Мультипоточность / in-place / buffer pool? | in-place, pool 4K, zero-alloc | 11, 12 |
| Q10 | Шифровать metadata или только data? | только data | 12, 13 |

## Snapshots / clones / migration / backup

| # | Вопрос | Дефолт | Влияние |
|---|--------|--------|---------|
| Q11 | Clone: DEK родителя или свой? | наследовать родителя | 15 |
| Q12 | Live-migration: передача DEK, окно двух хостов? | через control plane, оба в памяти | 15 |
| Q13 | Export: payload+header или только внутренний? | payload + detached header | 15 |
| Q14 | Online conversion или только новые тома? | только новые тома | 12, 15 |

## Keys / control plane

| # | Вопрос | Дефолт | Влияние |
|---|--------|--------|---------|
| Q15 | Какой KMS + интерфейс + auth compute-ноды? | Vault-style envelope | 13 |
| Q16 | Detached header: таблица/размер/версионирование/бэкап? | control-plane meta DB, версионирование | 13 |
| Q17 | DEK API: контракт/TTL/restart/KMS-outage? | open+кэш, fail-closed | 13 |
| Q18 | Аудит: события + что запрещено логировать? | open/key-issue/rotation; не логировать ключи | 13 |

## Testing / infra

| # | Вопрос | Дефолт | Влияние |
|---|--------|--------|---------|
| Q19 | CI: Linux с root/cryptsetup/losetup/QEMU, privileged? | да, privileged-контейнер | 20 |
| Q20 | amd64-only или +arm64? | amd64 + arm64 | 11, 21 |
| Q21 | Fallback без AES-NI + alert деградации? | per-block fallback + метрика | 11, 21 |
| Q22 | Perf targets? | ≤5% 4K random, ≤10% seq | 21 |

## Product

| # | Вопрос | Дефолт | Влияние |
|---|--------|--------|---------|
| Q23 | Zone-only toggle или per-volume override? | zone-level toggle (v1) | 14 |
| Q24 | User-facing badge / алгоритм / дата ротации? | да, бейдж + алгоритм + дата | 14 |

## Критичные для старта (требуют ответа пользователя)

- **Q15 (KMS)** — без выбора KMS не финализируется 13 (интерфейс, auth).
- **Q16 (хранилище заголовка)** — без схемы не финализируется 13.
- **Q19 (CI privileged)** — без решения не запускаются interop-тесты (20).

Остальные закрываются дефолтами из [01-decisions.md](01-decisions.md).
