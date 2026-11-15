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

## Общая приёмка шага

- ours-nbd randread QD128 (M) ≥ 80k IOPS или ≥ +50% к res-01;
- randwrite, QD1, seq — не хуже res-01 −5%;
- verify прошёл; нет ABORT/HANG.
