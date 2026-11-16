# 20. Interop-тесты: cryptsetup, QEMU, AF 4000 stripe

**Статус:** todo | **Зависит от:** 10, 12 | **Блокирует:** 30 | **Оценка:** 3

> **Инфраструктура (Q19):** нужны Linux-контейнеры в CI с root + `cryptsetup` +
> `losetup` + QEMU, `--privileged`. **Критично для старта** — без решения не
> запускаются. Дефолт: privileged-контейнер / отдельный job.

## Цель

Доказать **побитовую совместимость** (A4): наш payload + detached header
открывается `cryptsetup open --header`, а том, созданный cryptsetup'ом, читается
нашим клиентом. Зафиксировать известные ограничения QEMU (LUKS1/512).
**Обязательно проверить AF 4000 stripe** (наш AF-split/merge обязан совпадать с
хардкодом cryptsetup `LUKS_STRIPES = 4000` — см. 10, «Известные грабли»).

## Скоуп / вне скоупа

**В скоупе:**
- Наш payload + header → `cryptsetup open --header` → данные читаются,
  `sha256sum` совпадает.
- Cryptsetup-том (создан `cryptsetup luksFormat`) → наш клиент читает.
- **AF 4000 stripe** (A8: `DEK_size × 4000` на keyslot, как у cryptsetup) —
  cryptsetup открывает наш header (наш AF-split/merge побитово совместим).
- QEMU blockdev `luks` + `header=` — зафиксировать ограничение LUKS1/512.
- Заголовок 878 KiB (AES-256) / 503 KiB (AES-128), 3 keyslots (A8) —
  cryptsetup видит все 3 keyslots.

**Вне скоупа:**
- AEAD (Q3).
- LUKS1-совместимость (мы пишем LUKS2; QEMU-ограничение — зафиксировать, не чинить).

## Дизайн

### Тестовая матрица

| # | Сценарий | Инструмент | Ожидание |
|---|----------|-----------|----------|
| T1 | Наш payload+header → open | `cryptsetup open --header hdr dev s` | открывается, данные читаются |
| T2 | `sha256sum` данных | `dd` + `sha256sum` | совпадает с plaintext |
| T3 | Cryptsetup-том → наш клиент | `luksFormat` + наш read | читается |
| T4 | **AF 4000 stripe** | `cryptsetup open` наш header | открывается (AF совместим) |
| T5 | 3 keyslots (A8) | `cryptsetup status` / open по каждому | все 3 работают |
| T6 | Размер заголовка (A8) | `cryptsetup isLuks` / `dump` | LUKS2, hdr_size=65536, 3 keyslots |
| T7 | QEMU `luks` + `header=` | QEMU blockdev | LUKS1/512 ограничение (зафиксировать) |
| T8 | `sector_size=4096` | `cryptsetup status` | sector size 4096 |
| T9 | `iv_tweak` | `cryptsetup status` | iv_tweak совпадает |

### AF 4000 stripe (критично, A8)

- Наш keyslot: AF `luks1`, **4000 stripe**, размер = `DEK_size × 4000`
  (250 KiB для AES-256 / 125 KiB для AES-128) — **как у cryptsetup**
  (`LUKS_STRIPES = 4000`, хардкод; `af.stripes` из JSON при open не читается).
- **Проверка:** наш AF-split/merge побитово совместим с `AF_split`/`AF_merge`
  cryptsetup (`lib/luks1/af.c`): `diffuse` = прямой hash с IV (не HMAC),
  N−1 случайных stripe XOR-цепочкой, последний = DEK XOR накопленный.
- **Если cryptsetup не открывает:** искать расхождение в AF (diffuse/IV/порядок
  stripe) или в раскладке keyslot-области (offset/size в JSON) — это баг нашего
  кода, а не ограничение формата.
- **Результат фиксируется в 01-decisions.md** после теста.

### QEMU-ограничение (зафиксировать, не чинить)

- QEMU blockdev `luks` + `header=` пока поддерживает **LUKS1 / 512-byte sector**.
- Наш формат: **LUKS2 / 4096-byte sector** → QEMU-драйвер **не откроет**.
- Зафиксировать как **известное ограничение** (не требование v1): основной путь —
  наш клиент (A1), QEMU `luks` — не в основном пути.
- В docs (30) и 01-decisions.md: «QEMU luks-драйвер: LUKS1/512, наш формат LUKS2/4096 —
  несовместим, использовать наш клиент».

### CI (Q19)

- Linux-контейнер: `cryptsetup`, `losetup`, `dd`, `sha256sum`, QEMU.
- `--privileged` (losetup, loop devices) или отдельный job.
- Запуск: T1–T9; артефакты: логи cryptsetup, sha256sum.

## Шаги

- [ ] CI: privileged-контейнер с cryptsetup/losetup/QEMU (Q19).
- [ ] T1: наш payload+header → `cryptsetup open --header`.
- [ ] T2: `sha256sum` данных совпадает.
- [ ] T3: cryptsetup-том → наш клиент читает.
- [ ] T4: **AF 4000 stripe** — cryptsetup открывает наш header (AF совместим).
- [ ] T5: 3 keyslots (A8) — все открывают.
- [ ] T6: hdr_size=65536, 3 keyslots (A8); размер 878/503 KiB по шифру.
- [ ] T7: QEMU `luks` + `header=` — зафиксировать LUKS1/512 ограничение.
- [ ] T8/T9: `sector_size=4096`, `iv_tweak` — совпадают.
- [ ] Зафиксировать результаты в 01-decisions.md (AF 4000, QEMU).

## Критерии приёмки

- T1: `cryptsetup open --header hdr dev` открывается; данные читаются.
- T2: `sha256sum` plaintext == `sha256sum` (через cryptsetup).
- T3: том, созданный cryptsetup'ом, читается нашим клиентом.
- T4: **AF 4000 stripe** — cryptsetup открывает наш header (AF совместим).
- T5: все 3 keyslots (A8) открывают том.
- T6: `cryptsetup isLuks` → LUKS2; `dump` → hdr_size=65536, 3 keyslots.
- T7: QEMU-ограничение (LUKS1/512) зафиксировано в 01-decisions.md + docs.
- T8/T9: `sector_size=4096`, `iv_tweak` — совпадают с нашими.

## Тесты

- `TestCryptsetupOpenOurHeader` (T1, T2): наш payload+header → cryptsetup.
- `TestOurClientReadsCryptsetupVolume` (T3): cryptsetup-том → наш клиент.
- `TestAFStripes4000` (T4): AF 4000 stripe — cryptsetup открывает наш header.
- `TestThreeKeySlots` (T5): 3 keyslots (A8).
- `TestHeaderSize` (T6): hdr_size=65536, 3 keyslots.
- `TestQEMULimitation` (T7): LUKS1/512 (зафиксировать).
- `TestSectorSizeAndIVTweak` (T8, T9): 4096, iv_tweak.

## Риски и открытые вопросы

- **Q19 (CI privileged)** — **критично для старта**: без root/cryptsetup/losetup/
  QEMU не запускаются. Дефолт: privileged-контейнер.
- **AF 4000 stripe (A8)** — **главный риск**: наш AF-split/merge обязан совпадать
  с хардкодом cryptsetup (`LUKS_STRIPES = 4000`, `diffuse` = прямой hash с IV).
  Если cryptsetup не открывает — искать расхождение в AF/раскладке (баг нашего
  кода, а не ограничение формата).
- **QEMU LUKS1/512** — зафиксировать как ограничение (не чинить); основной путь —
  наш клиент (A1).
- **Версии cryptsetup** — поведение может отличаться между версиями; фиксировать
  версию в CI (сверить с 01-decisions.md).
