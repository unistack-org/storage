# 21. Бенчмарки: XTS-микробенчмарки, e2e fio, пороги, CI-регрессия

**Статус:** todo | **Зависит от:** 11, 12 | **Блокирует:** 30 | **Оценка:** 3

> **Платформы (Q20):** amd64 + arm64. **Fallback (Q21):** per-block fallback +
> метрика деградации. **Пороги (Q22):** ≤5% 4K random, ≤10% sequential.

## Цель

Измерить производительность шифрования: **микробенчмарки XTS** (MB/s на ядро,
amd64/arm64, с/без AES-NI) и **e2e fio на VM** (encrypted vs plain). Установить
целевые пороги (Q22) и **регресс-тест в CI** (не дать деградации вырасти).

## Скоуп / вне скоупа

**В скоупе:**
- Микробенчмарки `pkg/xts`: MB/s на ядро, 4K-сектора, батч vs per-sector.
- Платформы: amd64 (AES-NI) + arm64 (ARMv8 AES+NEON); fallback без AES-NI (Q21).
- E2E fio на VM: encrypted vs plain, 4K random + sequential.
- Целевые пороги (Q22): ≤5% 4K random, ≤10% sequential (деградация).
- Регресс-тест в CI: порог деградации, алерт при превышении.

**Вне скоупа:**
- Оптимизация (только измерение; оптимизация — по результатам).
- Бенчмарки LUKS2-header (не data path).

## Дизайн

### Микробенчмарки (Go `testing.B`)

```
BenchmarkXTS/4K/PerSector    — 1 × 4K-сектор (EncryptSector)
BenchmarkXTS/4K/Batch1024    — 1024 × 4K (EncryptSectors, = 1 объект 4 MiB)
BenchmarkXTS/4K/Batch64      — 64 × 4K
BenchmarkXTS/Decrypt/...     — аналог для Decrypt
```

- Метрика: **MB/s на ядро** (`b.SetBytes`, `GOMAXPROCS`).
- Платформы: amd64 (AES-NI), arm64 (ARMv8), fallback (без AES-NI, Q21).
- Сравнение: батч vs per-sector (батч должен быть быстрее — общий tweak-расчёт).

### E2E fio (на VM, через наш клиент)

```
fio --rw=randrw --rwmixread=70 --bs=4k --iodepth=32 --numjobs=4 \
    --runtime=60 --time_based --filename=/dev/<volume>
fio --rw=read  --bs=1m --iodepth=16 --numjobs=2 ...   # sequential
fio --rw=write --bs=1m --iodepth=16 --numjobs=2 ...
```

- **encrypted vs plain** (два тома: зашифрованный и нет, те же параметры).
- Метрики: IOPS (4K random), throughput (seq MB/s), latency p50/p99.
- **Деградация** = (plain − encrypted) / plain.

### Целевые пороги (Q22)

| Метрика | Порог (деградация) |
|---------|--------------------|
| 4K random IOPS | ≤5% |
| Sequential throughput | ≤10% |
| Latency p99 (4K) | ≤10% (ориентир) |

- При превышении — **регресс-тест в CI падает** (алерт).

### CI-регрессия

- Job: микробенчмарки (amd64/arm64) + сравнение с baseline (JSON).
- Порог: деградация > порога (Q22) → fail.
- Baseline: зафиксированный JSON (обновляется осознанно, с пометкой).
- Fallback-платформа (Q21): отдельный запуск, метрика деградации (ожидается выше).

## Шаги

- [ ] Микробенчмарки `pkg/xts`: `BenchmarkXTS/*` (per-sector, батч, encrypt/decrypt).
- [ ] Запуск на amd64 (AES-NI) + arm64 (ARMv8); fallback (Q21).
- [ ] E2E fio: encrypted vs plain (4K random, seq read/write).
- [ ] Расчёт деградации; сравнение с порогами (Q22).
- [ ] CI: job бенчмарков + baseline JSON + порог (fail при превышении).
- [ ] Метрика деградации (fallback, Q21).
- [ ] Отчёт: MB/s на ядро, IOPS, latency, деградация (в 30/docs).

## Критерии приёмки

- Микробенчмарки: MB/s на ядро измерены (amd64/arm64/fallback); батч ≥ per-sector.
- E2E fio: encrypted vs plain — деградация **≤5% 4K random, ≤10% seq** (Q22).
- Latency p99 (4K): деградация ≤10% (ориентир).
- CI-регрессия: job падает при превышении порога; baseline JSON зафиксирован.
- Fallback (Q21): деградация измерена, метрика/алерт работает.
- Отчёт с числами (MB/s, IOPS, latency, деградация) — в docs (30).

## Тесты

- `BenchmarkXTS/4K/PerSector`, `BenchmarkXTS/4K/Batch1024`, `.../Decrypt/*`.
- `TestCIRegression`: деградация ≤ порога (Q22) (на baseline).
- `TestFallbackMetric`: fallback-платформа → метрика деградации (Q21).
- E2E: fio-скрипты (encrypted vs plain), парсинг IOPS/throughput/latency.

## Риски и открытые вопросы

- **Q22 (пороги)** — ≤5% 4K random, ≤10% seq; если не достигается — оптимизация
  (батч, buffer pool, параллелизм) или пересмотр порогов.
- **Q20 (платформы)** — amd64 + arm64; fallback (Q21) без AES-NI — медленнее.
- **Q21 (fallback)** — per-block fallback + алерт; на amd64/arm64 не ожидается.
- **E2E-инфраструктура** — нужны VM + fio в CI (Q19, privileged); стоимость/время.
- **Baseline-дрейф** — baseline JSON обновляется осознанно; иначе ложные регрессии.
