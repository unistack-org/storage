# Шаг 00 — подготовка: rebase и сверка ABI

Код не исправляется. Цель — актуальная база и подтверждённые факты о ядре.

## 1. Rebase

Ветка основана на `df20ad1869ac` (14.11), до всех шагов `claude-speedup`;
`cmd/unistord/exports.go`, `main.go`, `cmd/unistorctl/export.go` на master
с тех пор сильно менялись (добавлен `nbd-netlink`, `-local-direct-call`,
грейсфул shutdown VDUSE).

1. `git -C /Users/vtolstov/storage-ublk status --short` — пусто.
2. Rebase `feat/ublk-export` на текущий `master`. Конфликты решай так, чтобы
   ublk встал рядом с `nbd-netlink` по тому же образцу (менеджер в
   `exportHub`, admin-эндпоинты, `unistorctl export -type`). Чужой код не
   переписывать.
3. Проверки из правила 5 README — зелёные.
4. Если конфликт неочевиден (непонятно, чьё поведение сохранять) —
   остановись и опиши его пользователю.

## 2. Сверка ABI с ядром стенда

Ревью утверждает факты о ядре по памяти. Подтверди каждый по исходникам
ТОЙ версии, что на стенде (`ssh unibench uname -r`; на момент ревью
7.2.11-200.fc44). Источники: `include/uapi/linux/ublk_cmd.h`,
`drivers/block/ublk_drv.c`, `include/uapi/asm-generic/ioctl.h`
(на стенде может быть `/usr/include/linux/ublk_cmd.h`; иначе — git.kernel.org
по тегу версии).

Запиши в `todos/ublk/abi-facts.md` таблицу «утверждение → файл:строка →
подтверждено / опровергнуто / как на самом деле»:

| № | Утверждение |
|---|---|
| A1 | Раскладка ioctl: `dir<<30 \| size<<16 \| type<<8 \| nr`. `UBLK_U_CMD_ADD_DEV` = `_IOWR('u', 0x04, struct ublksrv_ctrl_cmd)` = `0xC0207504`; `UBLK_U_IO_FETCH_REQ` = `0xC0107520`, `UBLK_U_IO_COMMIT_AND_FETCH_REQ` = `0xC0107521` |
| A2 | Коды с `_IOC_TYPE == 0` ядро принимает только при `CONFIG_BLKDEV_UBLK_LEGACY_OPCODES=y`, иначе `-EOPNOTSUPP`. Какое значение в конфиге ядра стенда (`grep UBLK /boot/config-$(uname -r)`) |
| A3 | `ADD_DEV`: ядро возвращает `-EINVAL`, если `header->dev_id != info.dev_id`; после успеха копирует заполненный `dev_info` (с назначенным `dev_id`) обратно по `addr` |
| A4 | Все управляющие команды, кроме `ADD_DEV`, находят устройство по `header->dev_id` |
| A5 | Бит 0 в `ublksrv_ctrl_dev_info.flags` — `UBLK_F_SUPPORT_ZERO_COPY`; read-only задаётся только через `ublk_param_basic.attrs & UBLK_ATTR_READ_ONLY` |
| A6 | `/dev/ublkcN` допускает одно открытие (`UB_STATE_OPEN`, второе — `-EBUSY`); все очереди работают через один fd |
| A7 | mmap командного буфера: смещение `UBLKSRV_CMD_BUF_OFFSET + q_id * round_up(UBLK_MAX_QUEUE_DEPTH * sizeof(struct ublksrv_io_desc), PAGE_SIZE)`, длина строго `round_up(queue_depth * sizeof(desc), PAGE_SIZE)`, иначе `-EINVAL` |
| A8 | Без `UBLK_F_USER_COPY`/zero-copy ядро копирует ровно `nr_sectors*512` байт в/из буфера `addr`; `result` в COMMIT — число обработанных байт |
| A9 | `UBLK_F_UPDATE_SIZE` и `UBLK_U_CMD_UPDATE_SIZE` есть в ядре стенда; как ядро ведёт себя с неизвестными битами флагов (маскирует или отказывает) |
| A10 | FETCH и COMMIT_AND_FETCH для тега должны идти из одной задачи (или что изменилось с `UBLK_F_PER_IO_DAEMON`) |
| A11 | `UBLK_IO_RES_ABORT` = `-ENODEV`; какие ещё отрицательные результаты CQE возможны у FETCH/COMMIT |

Приёмка: ветка на master, проверки зелёные, `abi-facts.md` заполнен. Если
что-то из A1–A11 опровергнуто — напиши пользователю до начала шагов 01–02:
соответствующие пункты этих шагов надо пересмотреть.
