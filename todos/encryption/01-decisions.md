# 01. Решения (ADR)

**Статус:** todo | **Зависит от:** — | **Блокирует:** 10–16, 20–22 | **Оценка:** 0

Все решения по клиентскому шифрованию. Пометка `[ON-DISK]` = влияет на on-disk формат
payload/заголовка, **неизменяемо после релиза**. Ссылки на спецификации — с версиями.

## Спецификации (ссылки + версии)

- **LUKS2 On-Disk Format** (cryptsetup):
  `https://gitlab.com/cryptsetup/cryptsetup/-/raw/master/docs/on-disk-format-luks2.pdf`
  (PDF; LUKS2, binary header 4096 B + JSON area, keyslots, segments, digests, Argon2id, AF-split, checksum).
  Версия: master (проверить актуальность на момент реализации; зафиксировать commit в PR).
  **ВНИМАНИЕ:** путь `Documentation/OnDiskFormat-2.md` — неверный (404); актуальный путь — `docs/on-disk-format-luks2.pdf`.
- **go-encryptions/xts** (чистый Go, asm AES-NI/ARMv8, drop-in для `x/crypto/xts`):
  `https://github.com/go-encryptions/xts` — **v0.3.2** (проверить latest на момент реализации).
  API: `NewCipher(aes.NewCipher, key)` (key = конкатенация двух AES-ключей, 32/48/64 B);
  `Encrypt/Decrypt(dst, src, sectorNum)` (один сектор 512/4096 B, sectorNum = tweak);
  `EncryptSectors/DecryptSectors(dst, src, sectorSize, firstSector)` (батч последовательных
  секторов, батчированный tweak). amd64 (AES-NI) + arm64 (ARMv8 AES+NEON) asm;
  riscv64/loong64/ppc64le/s390x — per-block fallback (тот же результат, медленнее).
  Буферы — целые блоки по 16 B, ≥1 блок.
- **AES-XTS** (IEEE 1619): `https://csrc.nist.gov/pubs/legacy/fips/181/final` (XTS-AES).
  Тестовые векторы — из IEEE 1619 / FIPS 181.

## Принятые решения (не оспаривать, реализовывать)

### A1. Где шифруем `[ON-DISK]`
Шифрование — **в клиентской библиотеке на compute-ноде, один раз, до репликации и EC**.
Репликация/EC оперируют шифротекстом, ничего не знают о шифровании.
**Нет** dm-crypt, **нет** QEMU `luks`-драйвера в основной цепи.

### A2. Алгоритм и tweak `[ON-DISK]`
**AES-XTS**, tweak-режим **`plain64`**, **сектор шифрования 4096 B**.
Tweak = **логический номер 4K-сектора виртуального диска** = `offset/4096 + iv_tweak`,
**НЕ** позиция внутри объекта/чанка/строки. Обязательное условие прозрачности
для EC/rebalance/clone.

### A3. Data path
`github.com/go-encryptions/xts` (чистый Go, asm). **Не** `x/crypto/xts` (медленно).

### A4. On-disk формат `[ON-DISK]`
**LUKS2-совместимый payload с detached header.** Payload бит-совместим с
`cryptsetup open --header <hdr>` (`aes-xts-plain64`, `sector_size=4096`) и с QEMU
blockdev `luks`+`header=`. **Известное ограничение (не требование):** текущий QEMU
`luks`-драйвер — LUKS1/512; LUKS2/4096 — зафиксировать как ограничение, не блокировать.
**LUKS2-заголовок пишем сами в чистом Go** (свой пакет) по спецификации cryptsetup
(binary header + JSON area, keyslots, segments, digests, Argon2id, AF-split, checksum).
Существующие Go-библиотеки — только как референс/для read-тестов, **не** как write-зависимость.
**Заголовок хранится в control-plane meta DB (detached); SDS хранит только payload.**

### A5. Ключи
Per-disk **DEK** (случайный; 32 B для AES-128-XTS или 64 B для AES-256-XTS — см. Q1).
DEK обёрнут **zone KEK из KMS** (Vault/KMIP/Barbican/свой — уточнить, Q7).
Control plane выдаёт клиенту **уже развёрнутый DEK + параметры** (cipher, sector_size,
iv_tweak); клиенту **не нужен** LUKS-парсер и **не нужно** парсить заголовок.

### A6. Нули/спарс
Детекция нулей/спарса и «невыделенный объект = нули» — **на уровне клиента, до шифрования**.
**Нули никогда не шифруются/не расшифровываются.**

### A7. Сжатие/дедуп
Шифрование делает сжатие/дедуп в SDS бесполезным — **принято**. Если в бэкенде есть
inline-сжатие — **отключить** для зашифрованных томов (отметить в задачах).

### A8. Размер заголовка и число keyslots `[ON-DISK]`
**3 keyslots под пароли** (не 16 MiB по умолчанию). Размер заголовка **зависит от шифра**
(DEK_size): cryptsetup использует **хардкод `LUKS_STRIPES = 4000`** для AF-split/merge
(НЕ `af.stripes` из JSON — см. `lib/luks1/luks.h`, `lib/luks2/luks2_keyslot_luks2.c`).
Раскладка (детали в 10):
- `hdr_size = 65536` (64 KiB) = бинарный 4096 B + JSON-область 60 KiB (Table 1 spec).
- Заголовок хранится **дважды** (primary + secondary): `2 × 64 KiB = 128 KiB`.
- Каждый keyslot: AF-split `luks1`, **4000 stripe**, размер = `DEK_size × 4000` байт
  (округление до 512 B):
  - **AES-256-XTS (64 B DEK):** 64 × 4000 = **250 KiB** на keyslot.
  - **AES-128-XTS (32 B DEK):** 32 × 4000 = **125 KiB** на keyslot.
- Итого (3 keyslots):
  - **AES-256-XTS:** `128 (2×hdr) + 3×250 = 878 KiB`.
  - **AES-128-XTS:** `128 (2×hdr) + 3×125 = 503 KiB` (≈ 512 KiB).
**Цель 512 KiB** (решение пользователя) достигается при **AES-128-XTS** (~503 KiB);
при AES-256-XTS заголовок = 878 KiB. Заголовок detached (в meta DB, не на data-устройстве),
выравнивание под erase-блоки SSD/SD **не требуется** (см. ответ по выравниванию).

## Ответы на вопросы (дефолты, принимаются при отсутствии ответа)

### Crypto / формат
- **Q1. AES-128 vs AES-256** → дефолт **AES-256-XTS** (64 B DEK, заголовок 878 KiB);
  **AES-128-XTS** (32 B DEK, заголовок ~503 KiB ≈ 512 KiB). Выбор влияет на размер
  заголовка (A8). Per-zone переопределение — Q14.
- **Q2. Per-zone setting** → да, алгоритм/размер ключа — настройка zone (дефолт AES-256-XTS).
- **Q3. Data authentication / AEAD** → **вне скоупа v1** (XTS без аутентификации; целостность
  данных — отдельная фаза).
- **Q4. Argon2id параметры** → **фиксированные** (m=1 GiB, t=4, p=4) для v1; benchmark — фаза 2.
- **Q5. Несколько keyslots** → **да, 3 keyslots под пароли** (A8). Размер keyslot =
  `DEK_size × 4000` (250 KiB для AES-256 / 125 KiB для AES-128); AF **4000 stripe**
  (хардкод cryptsetup, не 4/1000).
- **Q6. Ротация: KEK re-wrap vs DEK re-encryption** → v1 = **только KEK re-wrap**
  (DEK не меняется, переобёртывается новым KEK); DEK re-encryption — фаза 2.

### IO path
- **Q7. Логический/физический блок** → **4096/4096** для зашифрованных томов (избежать RMW).
- **Q8. Sparse/zero detection + discard/write_zeroes** → детекция нулей до шифрования;
  discard/write_zeroes пробивают дыры до шифрования (A6).
- **Q9. Мультипоточность клиента / goroutines / in-place / buffer pool** → шифрование
  in-place в writeback/выделенном буфере; buffer pool для 4K-страниц; без лишних аллокаций
  (zero-alloc gates).
- **Q10. Шифровать metadata или только data** → **только data** (metadata — в доверенном meta DB).

### Snapshots / clones / migration / backup
- **Q11. Clone: наследовать DEK родителя или свой** → v1 = **наследовать DEK родителя**.
- **Q12. Live-migration: передача DEK + окно двух хостов** → DEK передаётся через control plane;
  окно двух хостов — оба держат развёрнутый DEK в памяти (см. 15).
- **Q13. Export: payload+header или только внутренний** → **payload + detached header**.
- **Q14. Online conversion vs только новые тома** → v1 = **только новые тома** (без online-конверсии).

### Keys / control plane
- **Q15. Какой KMS + интерфейс + auth compute-ноды** → дефолт **Vault-style envelope**;
  уточнить (см. 02, открытые).
- **Q16. Detached header: таблица/размер/версионирование/бэкап** → control-plane meta DB,
  версионирование, бэкап (см. 13).
- **Q17. DEK visibility API: контракт/TTL/restart/KMS-outage fail-closed** → DEK выдаётся при
  open, кэшируется в памяти; **fail-closed** при сбое KMS (см. 13).
- **Q18. Аудит: события + что запрещено логировать** → аудит open/key-issue/rotation;
  **никогда не логировать значения ключей** (см. 13).

### Testing / infra
- **Q19. CI: Linux с root/cryptsetup/losetup/QEMU, privileged container** → да, добавить
  privileged-контейнер с cryptsetup/losetup/QEMU (см. 20).
- **Q20. amd64-only или +arm64** → **amd64 + arm64** (asm для обоих; fallback без AES-NI).
- **Q21. Fallback без AES-NI + alert деградации** → per-block fallback + метрика/алерт деградации.
- **Q22. Perf targets** → **≤5% 4K random**, **≤10% sequential** (см. 21).

### Product
- **Q23. Zone-only toggle vs per-volume override** → v1 = **zone-level toggle**
  (per-volume override — фаза 2).
- **Q24. User-facing badge / алгоритм / дата ротации** → да, бейдж + алгоритм + дата ротации.

## Открытые (требуют ответа пользователя)

См. [02-open-questions.md](02-open-questions.md). Критичные для старта: Q15 (KMS),
Q16 (хранилище заголовка), Q19 (CI privileged).
