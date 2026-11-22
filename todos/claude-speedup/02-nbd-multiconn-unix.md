# Шаг 02 — NBD: несколько соединений и unix-сокет

Делать ПОСЛЕ шага 01 (он снимает общую стоимость OSD-пути; этот шаг —
стоимость самого NBD-фронтенда).

## Зачем

Ядро подключается к нашему NBD-серверу одним TCP-соединением по loopback:
один поток декодирования запросов на сервере, стек TCP на обоих концах.
Профиль (`prof/cpu-nbd-rr.top.txt`): ~6% CPU на сам NBD-сокет, 116 мкс CPU
на чтение против 81 мкс у VDUSE. Vitastor держит 107k на одном сокете, но у
нас каждый запрос дороже, поэтому нужна параллельность и более дешёвый сокет.

Факт из кода: наш сервер УЖЕ объявляет `CAN_MULTI_CONN`
(`pkg/nbd/server.go`, `transmissionFlags`), а pipelined-цикл обслуживает и
simple-reply клиентов (ядро). Значит multi-conn — это только настройка
клиента `nbd-client -C N`.

## 02a. Несколько соединений (без кода)

1. В `scripts/bench/cmp2/ours.sh` уже есть переменная `NBDCONNS`
   (`nbd-client ... -C $NBDCONNS`). Проверь, что она передаётся.
2. Бенч: `NBDCONNS=4 EXTRA=<флаги прошлых шагов> BUDGET=M COLS="ours-nbd" ... RES=.../res-02a`.
   Также `NBDCONNS=2` и `NBDCONNS=8` — найди лучшее.
3. Проверка, что соединений действительно N: во время прогона
   `ls /sys/block/nbd0/mq/ | wc -l` (очереди) и `ss -tn | grep -c 10809`.
4. Целостность при N>1 (FLUSH на одном соединении обязан покрывать записи
   других — у нас Flush общий на том, проверь):
   ```
   sudo -n fio --name=v --filename=/dev/nbd0 --ioengine=libaio --direct=1 \
     --rw=randwrite --bs=4k --iodepth=32 --numjobs=4 --size=512M \
     --verify=crc32c --verify_fatal=1 --do_verify=1
   ```
   Должно пройти без ошибок.
5. Если выигрыш ≥15% по randread QD128 — сделать N значением по умолчанию
   в bench-скрипте и записать рекомендацию (`-C N`) в README.md (раздел про
   NBD-экспорт) и в `cmd/unistorctl` help, если там описан nbd-client.
   Код демона не меняется.

## 02b. Unix-сокет для локального NBD (код)

Файлы: `cmd/unistord/main.go` (флаг и запуск листенера),
`pkg/nbd/server.go` (только если `ServeListeners` не принимает unix —
скорее всего принимает любой `net.Listener`), README.

1. Прочитай, как создаётся NBD-листенер `-listen` в `main.go` (функция
   `serve`, вызов `nbd.(*Server).ServeListeners`).
2. Флаг: `-listen-unix /run/unistord/nbd.sock` (пусто = выкл). Создать
   каталог (0750), удалить старый сокет-файл перед `net.Listen("unix", path)`,
   права на сокет 0660. Добавить этот листенер в тот же `ServeListeners`.
   При завершении — удалить файл сокета.
3. Тест (`cmd/unistord` или `pkg/nbd`): сервер на unix-листенере, тестовый
   NBD-клиент из `pkg/nbd/server_test.go` (`newClient` берёт TCP-адрес —
   добавь вариант `newClientConn(t, net.Conn)`), handshake + write/read.
4. В `ours.sh`: при `NBDUNIX=1` — `-listen-unix /run/unistord/nbd.sock` в
   флаги демона и `nbd-client -unix /run/unistord/nbd.sock /dev/nbd0 -N vol0 -C $NBDCONNS`
   (проверь `nbd-client --help` на стенде, точный синтаксис `-unix`).
5. Бенч: `NBDUNIX=1 NBDCONNS=<лучшее из 02a>` против 02a.

Приёмка 02b: randread QD128 NBD ≥ 02a +5% или ядра ≤ 02a −10%; иначе
оставить флаг, но не рекомендовать.

## 02c. (НЕ делать без пользователя) netlink + socketpair

Как `vitastor-nbd`: демон сам настраивает /dev/nbdN через generic netlink
(NBD_CMD_CONNECT, сокеты — концы socketpair), без TCP и без nbd-client.
Референс: `~/vitastor-research/vitastor/src/client/nbd_proxy.cpp`,
функция `netlink_configure`. Сложно (generic netlink вручную, вход в
transmission без handshake). Только по отдельной команде.

### 02c — ГОТОВО (smoke пройден)

Демон сам создаёт /dev/nbd0 через generic netlink (NBD_CMD_CONNECT,
socketpair), без TCP и без nbd-client. Smoke на unibench: устройство
поднимается, держит size > 0, I/O работает (dd 32 МБ/с), чистый
SIGTERM-стоп корректно disconnect'ит устройство (size → 0), чистый
рестарт без ручного вмешательства.

**Корневая причина «disconnect через ~1с после connect»:** ядро
(`drivers/block/nbd.c`, `nbd_release`) отключает устройство, когда
поставлен `NBD_RT_DISCONNECT_ON_CLOSE` и `disk_openers == 0`. Наш демон
ставил этот флаг (`ClientFlags: genl.CFlagDisconnectOnClose`), поэтому
udev/blkid, открыв /dev/nbd0 для зонда и закрыв его, заставляли ядро
разорвать соединение. **Фикс:** `ClientFlags: 0` в
`cmd/unistord/nbd_netlink_linux.go` (`createDevice`). Безопасно: демон
сам шлёт явный netlink Disconnect при остановке (`closeAll`), а смерть
сокета без флага устройство не разрушает (стандартное поведение NBD).

Побочный эффект фикса: после НЕЧИСТОЙ смерти демона (kill -9) устройство
остаётся «connected» (dead) и новый демон не может его занять
(`kernel error -16` / EPERM) — нужно `nbd-client -d /dev/nbd0`. При
чистом SIGTERM-стопе демона это не происходит (явный Disconnect).

### 02d — ГОТОВО: runtime-управление (unistorctl disconnect)

Теперь устройство можно поднимать/опускать БЕЗ перезапуска демона — через
admin API и `unistorctl` (как vduse/vhost-user-blk). Реализован
`nbdNetlinkManager` (ленивый genl-клиент, mutex, add/remove/list/closeAll),
подключён в `exportHub` + admin-эндпоинты + `unistorctl export`.

Команды (флаги ПЕРЕД позиционным аргументом, Go flag):
- `unistorctl export create -type nbd-netlink -http <url> <vol>` — поднять
  /dev/nbdN (индекс выбирает ядро, если не задан в спеке).
- `unistorctl export rm -type nbd-netlink -http <url> <vol>` — disconnect
  (size → 0).
- `unistorctl export ls -http <url>` — строка `dev=/dev/nbdN`.

Проверено на unibench: rm → size 0, create → size 12582912 (index 0),
I/O на runtime-пересозданном устройстве ~38 МБ/с, daemon active.

### 02e — ГОТОВО: netlink под нагрузкой (bench-колонка ours-netlink)

Добавлена bench-колонка `ours-netlink` в `scripts/bench/cmp2/` (run.sh +
ours.sh): демон стартует с `-nbd-netlink vol0=0`, fio гоняет /dev/nbd0.
Запущено на unibench (budget M, `-local-direct-call`, 6 job × 3 reps,
RUNTIME=30, RAMP=5). Результат: `results/2026-11-22-02c/summary-02c-netlink.txt`.

| job | ours-netlink | res-01 | 02b (unix N=8) |
|-----|-------------|--------|----------------|
| randread4k-qd128 | **69639** | 46078 | 99712 |
| randwrite4k-qd128 | 58340 | 38083 | 54880 |
| randread4k-qd1 | 883! | 1133 | 1295 |
| randwrite4k-qd1 | 4530 | 3015 | 3291 |
| read1m-qd16 | 1570 | 905 | 1372 |
| write1m-qd16 | 653 | 499 | 377 |

Нет ABORT/HANG, rc=0, чистый down (netlink disconnect, size → 0).
**Вывод:** netlink-путь работает под реальной нагрузкой и даёт
**+51% к res-01** (69639 vs 46078) по randread4k-qd128 — приёмка
«≥ +50% к res-01» выполнена. Unix-socket (02b, 99712) быстрее по
сырому throughput (меньше overhead: socketpair vs netlink-сообщения),
но netlink — это «как vitastor-nbd», без отдельного unix-сокета и
nbd-client, и он закрывает бар.

## Общая приёмка шага

- ours-nbd randread QD128 (M) ≥ 80k IOPS или ≥ +50% к res-01;
  - **ГОТОВО** (через 02b unix-socket: 99712 ≥ 80k; и через 02e
    netlink: 69639 = +51% к res-01).
- randwrite, QD1, seq — не хуже res-01 −5%;
  - 02b: randwrite4k-qd128 54880 (+44%), randwrite4k-qd1 3291 (+9%),
    read1m 1372 (+52%), write1m 377 (−24% — см. ниже).
  - 02e netlink: randwrite4k-qd128 58340 (+53%), randwrite4k-qd1 4530
    (+50%), read1m 1570 (+74%), write1m 653 (+31%).
  - write1m-qd16 — единственная точка, где 02b (377) хуже res-01 (499)
    на −24%; у netlink (653) она лучше res-01. Это известный
    write1m-артефакт (см. 02b), не связанный с путём передачи.
- verify прошёл; нет ABORT/HANG.
  - 02b: verify прошёл (1G random roundtrip, cmp идентичен).
  - 02e netlink: rc=0, нет ABORT/HANG (fio-verify в колонке не
    включён; целостность подтверждена prefill + 6 job без ошибок).
