# METHOD — как мерить скорость, CPU и память (стенд unibench)

Все цифры сравниваются ТОЛЬКО с эталоном `results/2026-11-16-baseline/`,
снятым этим же методом. Другие способы замера (load_ab.sh, ручной fio без
бюджета) не годятся для сравнения.

## Стенд

- Доступ: `ssh unibench` (алиас в ~/.ssh/config локальной машины).
- 2×EPYC 7282, NUMA0 = CPU 0-15,32-47 (оба NVMe на NUMA0), NUMA1 = 16-31,48-63.
- Данные нашего демона: `/mnt/sdsdata/bench/{meta,osd0,osd1,osd2,map.txt}`
  (3 OSD, rep 3, 64 PG, том vol0 6 ГБ). Не удалять, не трогать руками.
- LLM-контейнеры (sglang на CPU 4-5, ollama на 0-3) — НЕ трогать.
- SELinux Enforcing: systemd не запускает бинарь из /home. Наш бинарь для
  бенча ставится в `/usr/local/bin/unistord-cmp` (`sudo -n install` +
  `sudo -n restorecon`).
- Скрипты замера — в репозитории `scripts/bench/cmp2/`, на стенде копия в
  `~/bench/cmp2/`. Перед замером синхронизируй:
  `scp scripts/bench/cmp2/* unibench:~/bench/cmp2/`.

## Бюджет ресурсов (как в проде)

Каждый стек целиком запирается в systemd-слайс с жёстким cpuset и памятью
(`common.sh`, функция `slice_setup`):
- M: CPU 8-15,40-47 (8 физ. ядер), MemoryMax=8G, NUMA0, GOMAXPROCS=16;
- S: CPU 12-15,44-47 (4 физ. ядра), GOMAXPROCS=8.
fio (нагрузка) — на CPU 6-7,38-39, вне бюджета.
Проверка, что ограничение работает: файл `ours-affinity-*.txt` в каталоге
результатов (Cpus_allowed_list должен совпадать с бюджетом).

## Как собрать и поставить бинарь

Локально, из корня репозитория:
```
GOWORK=off GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath \
  -ldflags="-s -w -X github.com/unistack-org/storage/internal/buildinfo.Version=$(git describe --tags --always --dirty) -X github.com/unistack-org/storage/internal/buildinfo.Commit=$(git rev-parse HEAD)" \
  -o /tmp/unistord-step ./cmd/unistord
scp /tmp/unistord-step unibench:~/bench/cmp2/unistord
ssh unibench 'sudo -n install -m 0755 ~/bench/cmp2/unistord /usr/local/bin/unistord-cmp && sudo -n restorecon /usr/local/bin/unistord-cmp'
```
Если шагу нужен новый флаг демона — добавь его в `scripts/bench/cmp2/ours.sh`
(переменная `EXTRA` в командной строке unistord-cmp), закоммить вместе с
шагом и скопируй на стенд.

## Замер скорости и CPU (основной)

1. Убедись, что стенд свободен: `ssh unibench 'pgrep -af "run.sh|fio|prof.sh"'`
   — пусто. Иначе жди.
2. Запусти (отвязано от ssh, переживает обрыв связи):
   ```
   ssh unibench 'cd ~/bench/cmp2 && (BUDGET=M COLS="ours-nbd ours-vduse" RUNTIME=30 RAMP=5 REPS=3 RES=/home/vtolstov/bench/res-<шаг> bash run.sh) > ~/bench/res-<шаг>.log 2>&1 < /dev/null & disown; echo started' </dev/null
   ```
   Флаги шага передаются переменными окружения ПЕРЕД `bash run.sh` (их
   читает `ours.sh`, он же используется `prof.sh`):
   - `EXTRA="-local-direct-call"` — доп. флаги демона;
   - `NBDCONNS=4` — число соединений `nbd-client -C` (по умолчанию 1);
   - `QUEUES=4` — `-vduse-queues` (по умолчанию 4).
   Пример: `(EXTRA="-local-direct-call" NBDCONNS=4 BUDGET=M COLS="ours-nbd ours-vduse" ... bash run.sh)`.
   В отчёте всегда указывай, с какими переменными мерил.
   ~25 минут. Конец — строка `ALL DONE` в `~/bench/res-<шаг>.log`.
   Если в логе `ABORTED` / `HANG` — смотри «Если завис» ниже.
3. Таблица: `ssh unibench 'cd ~/bench/cmp2 && python3 -I summary.py /home/vtolstov/bench/res-<шаг>'`.
   Столбцы на каждое задание: IOPS (для 1m — MB/s), p99 в мкс, cores
   (ядра слайса за время задания), IOPS/core. `!` — разброс трёх повторов >20%
   (такое задание повтори или не делай по нему выводов).
4. Сравни с `results/2026-11-16-baseline/summary-S.txt` (там обе секции M и S).
   Критерии — в файле шага и в правиле 10 README.
5. Сохрани результат в репозиторий:
   `todos/claude-speedup/results/<дата>-<шаг>/` — `summary-*.txt` и `env-*.txt`
   (`scp 'unibench:~/bench/res-<шаг>/summary-*.txt' ...`).
6. Для шагов, влияющих на малый бюджет, повтори с `BUDGET=S`.

## Замер памяти

- Пик памяти слайса за весь прогон — строка `mem_peak=` в конце
  `summary-*.txt` (байты). Сравнивай с эталоном: ours-nbd 964 МБ,
  ours-vduse 1634 МБ (M).
- Детально по типам нагрузки — профилировщик (ниже): `status-*.txt`
  (VmRSS/VmHWM), `smaps-*.txt` (Anonymous = куча Go + mmap),
  `heap-*.prof` (живые объекты по местам аллокации).

## Профили CPU/heap (чтобы понять, ЧТО изменилось)

```
ssh unibench 'cd ~/bench/cmp2 && P=/home/vtolstov/bench/prof-<шаг> BUDGET=M bash prof.sh > ~/bench/prof-<шаг>.log 2>&1 < /dev/null & disown' </dev/null
```
~5 минут, конец — `PROF-DONE` в логе. Скачай и сравни с эталоном:
```
mkdir -p /tmp/p && scp 'unibench:~/bench/prof-<шаг>/*' /tmp/p/
B=todos/claude-speedup/results/2026-11-16-baseline/prof
go tool pprof -top -nodecount=30 /tmp/p/cpu-vduse-rr.prof
go tool pprof -top -diff_base=$B/cpu-vduse-rr.prof /tmp/p/cpu-vduse-rr.prof | head -40
go tool pprof -sample_index=inuse_space -top /tmp/p/heap-vduse-rw.prof | head -25
grep -E "VmRSS|VmHWM" /tmp/p/status-*.txt
```
В отчёт: топ-10 CPU до/после и RSS по типам нагрузки до/после.

## Безопасность стенда (VDUSE может повесить ядро)

- НИКОГДА не останавливай демон, пока на /dev/vda идёт I/O. Порядок
  остановки (делает `ours.sh down vduse`): fio завершён → `vdpa dev del` →
  стоп юнита.
- Если fio не закончился за runtime+60с, скрипт сам ставит `ABORT`, снимает
  goroutine-дамп/ps/dmesg в `<res>/<бюджет>/<колонка>/hang/` и ничего не
  трогает. Ты: НЕ убивай демон `kill -9`, не делай `vdpa dev del`, пришли
  пользователю содержимое `hang/` и жди.
- Процессы в D-state (`ps -eo pid,stat,cmd | awk '$2 ~ /D/'`) — стоп,
  пользователю. Перезагрузка только с разрешения пользователя (он знает как).
- После своего замера стенд оставь чистым: `systemctl list-units --all 'bench-*' 'vit-*'`
  без активных юнитов (`sudo -n systemctl reset-failed 'vit-*'`), без D-state.

## Сравнение с Vitastor (только если просит пользователь)

`COLS="vit3-nbd vit8-nbd"` для M (`vit3-nbd vit4-nbd` для S) — тот же
run.sh. Vitastor поднимается из `/usr/local/bin/vitastor-cmp` (уже
установлен), данные в `/mnt/sdsdata/vitastor-cmp`, сносятся после прогона.
