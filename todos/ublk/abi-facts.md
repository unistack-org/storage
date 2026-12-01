# Сверка ABI с ядром стенда

Ядро стенда: `7.2.11-200.fc44.x86_64` (Fedora 44, backport; upstream-тег `v7.2`).
Источники:
- `/usr/include/linux/ublk_cmd.h` на стенде (C-проба `/tmp/ublk_abi.c` — фактические значения ioctl и размеры структур).
- `drivers/block/ublk_drv.c` (v7.2, git.kernel.org) — логика диспетчеризации.
- Конфиг ядра: `CONFIG_BLK_DEV_UBLK=m`, `CONFIG_BLKDEV_UBLK_LEGACY_OPCODES=y`, `CONFIG_IO_URING=y`.

## Таблица

| № | Утверждение | Файл:строка | Статус |
|---|---|---|---|
| A1 | Раскладка ioctl `dir<<30\|size<<16\|type<<8\|nr`; `ADD_DEV=0xC0207504`, `FETCH_REQ=0xC0107520`, `COMMIT_AND_FETCH=0xC0107521` | `ublk_cmd.h` (C-проба); `ublk_drv.c:3065` (гейт), `:3380`/`:5781` (диспетчеризация по `_IOC_NR`) | **Подтверждено.** Значения в заголовке верны. Ядро диспетчеризует **только по `_IOC_NR`** (низкие 8 бит) и не смотрит size/dir. |
| A2 | Коды с `_IOC_TYPE==0` принимаются только при `LEGACY_OPCODES=y`, иначе `-EOPNOTSUPP` | `ublk_drv.c:3065` (`ublk_check_cmd_op`); конфиг стенда | **Подтверждено.** Гейт принимает `_IOC_TYPE` `'u'` (0x75) **или `0`** (legacy). На стенде `LEGACY_OPCODES=y` → оба варианта работают. |
| A3 | `ADD_DEV`: `-EINVAL`, если `header->dev_id != info.dev_id`; после успеха копирует заполненный `dev_info` обратно по `addr` | `ublk_drv.c:4724` (проверка), `:4828` (`copy_to_user(argp, &ub->dev_info, ...)`) | **Подтверждено.** |
| A4 | Все управляющие команды, кроме `ADD_DEV`, находят устройство по `header->dev_id` | `ublk_drv.c:5781` (`if (_IOC_NR(cmd_op) != UBLK_CMD_ADD_DEV) { ub = ublk_get_device_from_id(header.dev_id); ... }`) | **Подтверждено.** |
| A5 | Бит 0 в `flags` — `UBLK_F_SUPPORT_ZERO_COPY`; read-only только через `ublk_param_basic.attrs & UBLK_ATTR_READ_ONLY` | `ublk_cmd.h` (`UBLK_F_SUPPORT_ZERO_COPY = 1ULL<<0`); `ublk_drv.c:888` (`if (p->attrs & UBLK_ATTR_READ_ONLY)`) | **Подтверждено.** |
| A6 | `/dev/ublkcN` — одно открытие (`UB_STATE_OPEN`, второе `-EBUSY`); все очереди через один fd | `ublk_drv.c:2397` (`test_and_set_bit(UB_STATE_OPEN, &ub->state) → -EBUSY`) | **Подтверждено.** |
| A7 | mmap командного буфера: смещение `UBLKSRV_CMD_BUF_OFFSET + q_id*round_up(UBLK_MAX_QUEUE_DEPTH*sizeof(desc), PAGE)`, длина строго `round_up(queue_depth*sizeof(desc), PAGE)`, иначе `-EINVAL` | `ublk_drv.c:2637` (`max_sz = ublk_max_cmd_buf_size()`), `:2663` (`if (sz != ublk_queue_cmd_buf_size(ub)) return -EINVAL`), `:1245-1257` (формулы) | **Подтверждено.** |
| A8 | Без zero-copy ядро копирует ровно `nr_sectors*512` байт в/из буфера `addr`; `result` в COMMIT — число обработанных байт | `ublk_drv.c:1460` (`ublk_map_io`, `import_ubuf(..., rq_bytes, ...)`), `:1484` (`ublk_unmap_io`), `:1588` (`io->res = unmapped_bytes`) | **Подтверждено.** `rq_bytes = nr_sectors*512`; `result` = обработанные байты. |
| A9 | `UBLK_F_UPDATE_SIZE` и `UBLK_U_CMD_UPDATE_SIZE` есть; неизвестные биты флагов маскируются (не отказ) | `ublk_drv.c:83` (`UBLK_F_UPDATE_SIZE` в `UBLK_F_ALL`), `:4782` (`ub->dev_info.flags &= UBLK_F_ALL`), `:5708`/`:5828` (`UBLK_CMD_UPDATE_SIZE`) | **Подтверждено.** Неизвестные биты **маскируются** (`&= UBLK_F_ALL`), отказа нет. |
| A10 | FETCH и COMMIT_AND_FETCH для тега — из одной задачи (или что изменилось с `UBLK_F_PER_IO_DAEMON`) | `ublk_drv.c:3281` (`WRITE_ONCE(io->task, get_task_struct(current))` в `__ublk_fetch`), `:3414` (`if (READ_ONCE(io->task) != current) goto out`) | **Подтверждено.** COMMIT требует `io->task == current` (тот же таск, что FETCH). `PER_IO_DAEMON` влияет на доставку CQE, а не снимает требование одного таска для COMMIT. |
| A11 | `UBLK_IO_RES_ABORT = -ENODEV`; какие ещё отрицательные результаты CQE возможны у FETCH/COMMIT | `ublk_cmd.h` (`UBLK_IO_RES_ABORT = -ENODEV` = -19); `ublk_drv.c:2791` (`io_uring_cmd_done(cmd, UBLK_IO_RES_ABORT, ...)`), `:1558`/`:2679` (`io->res = -EIO`) | **Подтверждено.** `ABORT = -ENODEV`. Также возможны `-EIO` (сбой READ без данных, `:1558`; `:2679`). |

## Ключевой вывод: наши коды в `pkg/ublk/abi_linux.go`

**Код функционально корректен на стенде**, но использует **нестандартную кодировку** и содержит **один мёртвый баг**.

Наши константы декодируются стандартными `_IOC_TYPE` (биты 8-15) / `_IOC_NR` (биты 0-7):

| Команда | Наш код | `_IOC_NR` | `_IOC_TYPE` | Стандарт (план) |
|---|---|---|---|---|
| ADD_DEV | `0xC7580004` | **0x04** ✓ | **0x00** (legacy) | `0xC0207504` (type 0x75) |
| FETCH_REQ | `0xC7540020` | **0x20** ✓ | **0x00** (legacy) | `0xC0107520` (type 0x75) |
| COMMIT_AND_FETCH | `0xC7540021` | **0x21** ✓ | **0x00** (legacy) | `0xC0107521` (type 0x75) |
| GET_FEATURES | `0x87580013` | 0x13 | **0x00** (legacy) | `0x80207513` (type 0x75) |

- **NR совпадает** в обеих кодировках, а ядро диспетчеризует только по NR.
- Наш `type=0` (legacy) **принимается** гейтом на стенде (`LEGACY_OPCODES=y`).
- Комментарий в коде (`dir<<30 | type<<20 | size<<14 | nr`, type `'u'`) **вводит в заблуждение**: 0x75 попадает в биты 20-29, а не в позицию `_IOC_TYPE` (биты 8-15), поэтому ядро видит `type=0x00`, а не `0x75`.

**Две реальные проблемы:**

1. **Портативность.** Наши `type=0` коды будут **отклонены** (`-EOPNOTSUPP`) на ядре **без** `LEGACY_OPCODES`. Стандартные `type='u'` значения работают и там, и здесь.
2. **GET_FEATURES — точное совпадение.** `ublk_drv.c:5776` сравнивает `cmd_op == UBLK_U_CMD_GET_FEATURES` **полным 32-битным значением** (не по NR). Наш `0x87580013` ≠ `0x80207513`, поэтому GET_FEATURES не попадёт в ранний return и упадёт в switch, где NR=0x13 не имеет case → `-EOPNOTSUPP`. **Однако** `ublkUCmdGetFeatures` **определён, но нигде не используется** (grep по `pkg/ublk/` и `cmd/`) — это **мёртвый код**, не живой баг.

**Вывод для шагов 01–02:** код работает на стенде, но при переносе/рефакторинге стоит привести коды к стандартной кодировке `type='u'` (и поправить/убрать мёртвый `ublkUCmdGetFeatures`). Это не блокирует шаги 01–02, но стоит учесть.
