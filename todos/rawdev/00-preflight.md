# Шаг 00 — подготовка: факты, стенд, эталон, микробенч

Код продукта не меняется.

## 1. Ветка

`git status --short` должен быть чистым (чужие изменения — к пользователю).
Затем `git switch -c feat/rawdev`. Проверки из правил — зелёные.

## 2. Сверка фактов → `todos/rawdev/facts.md`

| № | Утверждение |
|---|---|
| F1 | `pkg/store` `files` (кэш `*os.File`) никогда не вытесняется: один fd на открытый объект |
| F2 | `syncPass` делает fsync каждого грязного файла последовательно; `FsyncBatch` по умолчанию 0 (`cmd/unistord/main.go`) |
| F3 | `journalAppend`: копирует данные трижды и делает fsync под `j.mu` каждого писателя; настоящего group commit нет. Отметь: `todos/plan-ec.md` §1.8 п.4 утверждает обратное |
| F4 | В режиме журнала `Sync()` вызывает `applyPass(true)`: drain, fsync всех объектов, truncate |
| F5 | `WriteAt` берёт глобальный `s.mu.Lock()` на каждой записи |
| F6 | `directAlign = 512`, логический размер блока устройства не учитывается |
| F7 | `pkg/iouring`: только READ/WRITE(_FIXED); нет FSYNC, rw_flags, DISCARD, linked ops |
| F8 | Семантика для потребителей: отсутствие объекта → `ErrNoSuchObject`; `Stat` = размер; `StatInfo` = `st_blocks*512`; `Remove` идемпотентен; `ErrNoSpace`; `Usage` логический. Кто от чего зависит (osd, nbd StoreBackend, vacuum, recovery) |
| F9 | `Lookup()` возвращает `*os.File` и используется в NBD-trim (`pkg/nbd/store_backend.go`). На devstore его нет, путь нужно заменить на `WriteZeroes` |
| F10 | Снапшоты: на OSD CoW нет, поколение = новый OID-диапазон. **Проверь подозрение:** частичная запись в живое поколение тома со снапшотом читает нетронутые байты объекта как нули, а не как данные снапшота (нет copy-up). Напиши тест, который это показывает или опровергает. Если подтвердится — **остановись и сообщи пользователю**: это баг текущего кода, не rawdev |
| F11 | `Load` разбирает имена `Sscanf("%016x")`. Проверь, не попадает ли файл `device` (и `id`, `uuid`) в индекс как OID (0xde…). Если попадает — сообщи пользователю |
| F12 | `MinFreeBytes` в проде никем не задаётся |
| F13 | `ProbeDisk` (atomic_linux.go) читает `atomic_write_unit_max/min` через mountinfo. На блочном устройстве путь другой: `/sys/block/<dev>/queue/atomic_write_*` |
| F14 | Где в профиле randwrite уходит CPU (`todos/claude-speedup/results/*/prof`): доля `pkg/store` против транспорта |
| F15 | `/sys/block/<dev>/queue/write_cache` («write back»/«write through»), `fua`, `logical_block_size`, `physical_block_size`, `discard_max_bytes`; `nvme id-ctrl` (`vwc`, `awupf`, `oncs`) на дисках стенда |

## 3. Стенд

`todos/claude-speedup/results/2026-11-28-10-recheck` показывает NVMe-таймауты
и MCE в каждом прогоне. Такие цифры **не являются эталоном**.

1. Сверься с `todos/hardware/unibench-mce.md`. Если стенд не исправлен —
   напиши пользователю и не снимай эталон.
2. На исправном стенде сними эталон по `todos/claude-speedup/METHOD.md`
   (тот же бюджет M) для текущего `pkg/store` в двух режимах: `-commit none
   -direct -preallocate` (как бенч) и `-commit journal`. Результаты —
   `todos/rawdev/results/00-baseline/`.

## 4. Микробенч стора (код только в `cmd/sdsbench` или `tests/`)

Добавь режим `sdsbench store` (или отдельный `cmd/storebench`), который бьёт
`sdsnet.Backend` напрямую, без сети. Это аналог `fio_blockstore` у Vitastor.
- Задания: 4K randwrite QD1/QD32/QD128, 4K randread, 128K/1M seq write/read,
  каждую N-ю операцию `Sync`.
- Метрики: IOPS, p50/p99/p99.9, CPU ядер, байты на устройство (WA по
  `/proc/diskstats`).

Это единственная правка кода в шаге, отдельным коммитом. Эталон текущего
`pkg/store` на нём — тоже в `results/00-baseline/`.

## Приёмка

`facts.md`, эталоны (кластерный и микробенч) и коммиты. По F10/F11 при
подтверждении — сообщение пользователю до шага 01.
