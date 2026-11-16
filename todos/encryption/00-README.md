# Клиентское шифрование виртуальных дисков — план работ

**Статус:** todo | **Зависит от:** — | **Блокирует:** 10–16, 20–22, 30 | **Оценка:** 0 (обзор)

## Цель

Разложить на атомарные задачи (1–5 дней каждая) реализацию **клиентского шифрования
виртуальных дисков** в нашей SDS (Ceph-подобная, Go, `CGO_ENABLED=0`): шифрование
AES-XTS выполняется **один раз в клиентской библиотеке на compute-ноде**, до репликации
и EC; репликация/EC оперируют шифротекстом и ничего не знают о шифровании.

## Модель угроз

- **Недоверено:** хранилище (OSD, диски, бэкапы, оператор SDS).
- **Доверено:** compute-нода (клиентская библиотека) и control plane (SaaS).
- **Вне скоупа v1:** защита root-on-compute-node (SEV-SNP/TDX) — отдельный tier, не трогаем.

## Архитектура (цель)

```mermaid
flowchart LR
  subgraph CN["Compute-нода (доверено)"]
    QEMU["QEMU / guest"] --> FE["frontend: NBD / vduse / vhost-user-blk"]
    FE --> CL["pkg/client (Volume)"]
    CL --> ENC["pkg/xts (AES-XTS, plain64, 4K)"]
    ENC --> CL
  end
  subgraph CP["Control plane (доверено)"]
    ZS["zone settings: disk encryption"]
    KMS["KMS (KEK)"]
    MDB["meta DB: detached LUKS2 header + wrapped DEK"]
  end
  subgraph SDS["SDS (недоверено)"]
    OSD["OSD: ciphertext objects, репликация + EC"]
  end
  CL -- "ciphertext (sdsnet)" --> OSD
  ZS --> KMS
  KMS --> MDB
  MDB -- "unwrapped DEK + params" --> CL
```

Ключевые факты о текущем коде (Step 0, проверено по репо):

- **Клиент** — `pkg/client/client.go`: `Cluster` + `Volume`. Точка вставки:
  `ReadAt`/`readChunk` (1773/1809), `WriteAt`/`writeChunk`/`quorumWrite` (1962/2002/2211),
  `WriteZeroes` (2375), `OpenVolume` (1219, загрузка spec из meta).
- **Объекты** — плоский диапазон **4 MiB** (`pkg/object`, `SizeShift=22`), OID = индекс.
  Один объект = **1024 × 4K сектора** — шифровальный слой дробит объект на 4K-сектора.
- **Дырки/нули** — на уровне store: отсутствующий объект = нули; `WriteZeroes(sparse)`
  бьёт реальную дыру (fallocate) или zero-fill; у клиента есть `alloc`-битмап (1 бит/объект).
  **Детекция нулей — на уровне клиента, до шифрования; нули никогда не шифруются.**
- **Фронтенды** — `pkg/nbd` (Backend: Size/ReadAt/WriteAt/Flush/Trim/WriteZeroes),
  `pkg/vduse`, `pkg/vub`. Guest I/O — 4 KiB выровнено для всех трёх.
- **Writeback** — `pkg/client/writeback.go`, страницы 4 KiB, opt-in (`Cluster.SetWriteback`).
- **Meta** — `pkg/meta` (dir-backed, etcd-подобный интерфейс). `VolumeSpec` (records.go:67) —
  сюда добавляются поля шифрования.
- **Не в этом репо** (указываем явно, не предполагаем): EC (только `todos/plan-ec.md`),
  SaaS control plane с «zone», live migration. Node-level control plane = `cmd/unistord`
  + `api/openapi.yaml`.

## Файлы плана

| Файл | Задача | Оценка |
|------|--------|--------|
| [01-decisions.md](01-decisions.md) | ADR: все решения + ссылки/версии спецификаций | 0 |
| [02-open-questions.md](02-open-questions.md) | Открытые вопросы + риски + кто/когда закрывает | 0 |
| [10-pkg-luks2-header.md](10-pkg-luks2-header.md) | `pkg/luks2`: чистый Go read/write LUKS2-заголовка | 4 |
| [11-pkg-xts-datapath.md](11-pkg-xts-datapath.md) | `pkg/xts`: обёртка go-encryptions/xts, tweak, zero-alloc | 3 |
| [12-client-io-integration.md](12-client-io-integration.md) | Встраивание в IO-путь клиента | 5 |
| [13-control-plane-keys.md](13-control-plane-keys.md) | DEK/KEK, detached header, DEK API, аудит | 5 |
| [14-zone-settings-api.md](14-zone-settings-api.md) | Настройки zone/volume, UI/API, миграция схемы | 3 |
| [15-snapshot-clone-migration.md](15-snapshot-clone-migration.md) | Снапшоты/клоны/миграция/бэкап | 4 |
| [16-rotation.md](16-rotation.md) | KEK re-wrap, passphrase, (опц.) DEK-ротация | 3 |
| [20-interop-tests.md](20-interop-tests.md) | Interop-тесты с cryptsetup, лимитация QEMU | 3 |
| [21-benchmarks.md](21-benchmarks.md) | Бенчмарки XTS + e2e fio, пороги, CI-регрессия | 3 |
| [22-security-review.md](22-security-review.md) | Чек-лист безопасности | 2 |
| [30-docs-and-rollout.md](30-docs-and-rollout.md) | Документация, feature flag, phased rollout | 2 |

## Порядок и критический путь

```mermaid
flowchart TD
  D[01 decisions] --> L[10 luks2-header]
  D --> X[11 xts-datapath]
  L --> I[12 client-io]
  X --> I
  D --> K[13 control-plane-keys]
  K --> Z[14 zone-settings]
  I --> S[15 snapshot/clone/migration]
  K --> R[16 rotation]
  I --> T[20 interop]
  X --> B[21 benchmarks]
  I --> SEC[22 security-review]
  SEC --> DOC[30 docs/rollout]
```

**Критический путь:** 01 → 10 → 11 → 12 → 22 → 30. Параллельно: 13 → 14, 16, 20, 21.

## Правила

- Язык: русский, кратко, без воды.
- Код в задачах = только сигнатуры интерфейсов + псевдокод, без реализации.
- Решения, влияющие на on-disk формат, помечены `[ON-DISK]` (неизменяемо после релиза).
- Не выдумывать имена пакетов/функций нашего кода — если не уверен, вопрос в 02.
- Спецификации (LUKS2, go-encryptions/xts) — ссылки + версии в [01-decisions.md](01-decisions.md).
