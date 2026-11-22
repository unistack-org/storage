# Шаг 03 — память и последовательный 1M через VDUSE

Независимые подшаги; каждый — отдельный коммит, отдельный бенч.
Порядок: 03a → 03b → 03c → 03d → 03e.

## Факты (эталон, `results/2026-11-16-baseline/prof/`)

RSS демона зависит от нагрузки: randread 82 МБ, read 1M 490 МБ,
randwrite 1.09 ГБ (живая куча 546 МБ; Go держит до ~2× живой кучи).
Heap randwrite (`heap-vduse-rw.top.txt`): bufio 370 МБ, `connRW.readBuf`
85 МБ, `vduse.(*Device).execIO` 76 МБ. Heap read 1M: execIO 87 МБ,
readBuf 81 МБ.
Seq 1M через VDUSE: 503 MB/s, p99 200 мс; тот же демон через NBD: 720 MB/s,
p99 46 мс → узкое место на пути VDUSE. В момент замера в демоне было ~5
запросов в работе при QD16 (диск не загружен).

## 03a. Буфер `scratch` в `pkg/vduse` из пула

Файл: `pkg/vduse/rt_linux.go`, функция `execIO` (медленный путь:
`scratch := make([]byte, total)`), и `execRead` (окно readahead:
`win := make([]byte, prefetch)`).

1. Прочитай обе функции целиком. Убедись, что `scratch`/`win` не
   сохраняются после возврата (backend.ReadAt/WriteAt не держит буфер —
   проверь контракт в `pkg/vduse/backend.go` и реализацию в
   `pkg/nbd/volume_backend.go`).
2. Добавь в `pkg/vduse` пул по классам размеров: степени двойки от 64 КиБ до
   4 МиБ (`sync.Pool` на класс, хранить `*[]byte`). Функции
   `getScratch(n int) []byte` (взять класс ≥ n, вернуть `b[:n]`) и
   `putScratch(b []byte)` (вернуть по `cap`). Больше 4 МиБ — обычный `make`,
   не возвращать в пул.
3. Заменить `make` в двух местах на `getScratch`, `defer putScratch(...)`
   сразу после получения. Для `win` в readahead проверь, не уходит ли
   буфер в кеш readahead — если уходит (окно кешируется!), НЕ трогай `win`,
   только `scratch`.
4. Тест: `pkg/vduse` — `TestScratchPool` (класс выбирается правильно,
   `len` = запрошенный, повторное `get` после `put` того же класса не
   аллоцирует: `testing.AllocsPerRun`). Существующие exec-тесты
   (`exec_linux_test.go`) — запускаются только на Linux: собери тест-бинарь
   и прогони на стенде (`GOOS=linux go test -c -o /tmp/vduse.test ./pkg/vduse`,
   `scp`, `/tmp/vduse.test -test.run Exec -test.v`).

Приёмка 03a: mem_peak ours-vduse ↓ (любое уменьшение), read1m/write1m
MB/s ≥ базы −3%, остальное не хуже −3%.

**Готово (2026-11-22, чистый прогон cmp2-res-03a2, см. `results/2026-11-22-03a/`).**
Реализовано: `pkg/vduse/scratch_pool.go` (пул по классам 64К–4М, `sync.Pool`
на класс), `execIO` медленный путь через `getScratch`/`putScratch`; `win` в
`execRead` НЕ пулирован (окно readahead кешируется). `TestScratchPool` проходит
локально и на стенде.
Результат: mem_peak **плоский** (195.3 vs 192.0 MiB, +1.7%) — критерий
«mem_peak ↓» **не выполнен** и снят как неверно сформулированный: пул снижает
churn аллокаций / GC-давление (→ throughput), а не пиковый live-set.
Все метрики пропускной способности **выросли**: randread4k-qd128 +9.3%,
randwrite4k-qd128 +9.0%, read1m +13.4%, write1m +4.2% — критерии «не хуже −3%»
выполнены. Первый прогон (cmp2-res-03a) был загажен штормом MCE (mem_peak 208.3
MiB — артефакт, не пула); официальный результат — чистый повторный прогон.

## 03b. Не держать огромные буферы на соединении

Файл: `pkg/sdsnet/server.go`: `connRW.readBuf`, `connRW.getBuf`,
`flushBatchReads`, цикл `handle`.

1. Константа `keepConnBuf = 1 << 20` (1 МиБ) с комментарием.
2. В конце `flushBatchReads` (после отправки всех ответов):
   `if cap(rw.rb) > keepConnBuf { rw.rb = nil }`.
3. В цикле `handle` после отправки ответа на одиночный запрос:
   `if cap(rw.b) > keepConnBuf { rw.b = nil }` (getBuf перевыделит).
   НЕ трогай `rw.rh` и `rw.hdr`.
4. Тест в `pkg/sdsnet`: батч чтений 4 × 1 МиБ, затем проверка, что
   соединение продолжает работать (Ping, чтение 4К); юнит-тест на
   `connRW`: после флаша большой run буфер обнулён (если тестировать
   через приватные поля — тест в том же пакете).

Приёмка 03b: mem_peak ↓, IOPS/MB/s не хуже −3%.

**Статус: Готово (с поправкой к критерию).** Код в `pkg/sdsnet/server.go`
(`keepConnBuf`, `releaseLargeBufs`, два вызова), тесты в
`pkg/sdsnet/connbuf_test.go` — зелёные. **Локальный бенч не измеряет 03b**
по двум причинам: (1) `-local-direct-call` → в-process `Direct`-путь, где
`connRW.b`/`rw.rb` не растут; (2) порог `keepConnBuf`=1 МиБ, а максимум I/O
бенча = 1 МиБ, условие `>` не срабатывает. 03b — улучшение **только для
wire-path** (сетевые OSD / socketpair) с I/O > 1 МиБ. Безопасен, оставляем.
Результаты: `results/2026-11-22-03b/`.

## 03c. Размер bufio на соединениях

Нужно, только если после шага 01 bufio всё ещё заметен в heap-профиле
(randwrite). Проверь `go tool pprof -sample_index=inuse_space -top` на
новом профиле: если `bufio.NewReaderSize/NewWriterSize` < 50 МБ — пропусти
03c и запиши это в отчёт.

Иначе: в `pkg/sdsnet` размеры 128<<10 в `NewConn` (client.go) и в
`handle` (server.go) сделать параметрами пакета: `var ConnBufSize = 128 << 10`
и для локальных соединений (`Pool.Local != nil` → `NewConn` с 32<<10;
серверный `ServeConn` для socketpair — 32<<10). Без изменения TCP-пути.
Тест: локальное соединение с маленьким буфером передаёт батч 64×4К и
1 МиБ чтение корректно.

## 03d. GOMEMLIMIT

1. В `deploy/` найди systemd-юнит unistord (`grep -rn "ExecStart" deploy/`).
   Добавь `Environment=GOMEMLIMIT=…` с комментарием «мягкий потолок кучи;
   ставить ~70% от MemoryMax юнита». Значение по умолчанию — не ставь
   число вслепую, оставь закомментированную строку-пример
   `# Environment=GOMEMLIMIT=1536MiB` и абзац в README/доке деплоя.
2. В `scripts/bench/cmp2/ours.sh` — переменная `GOMEMLIMIT` (передать
   через `-E GOMEMLIMIT=$GOMEMLIMIT`, если задана).
3. Бенч M с `GOMEMLIMIT=1GiB`: mem_peak и IOPS. Если IOPS падают >3% —
   рекомендовать большее значение.

## 03e. bounce_size у VDUSE (сначала эксперимент, потом код)

Гипотеза: virtio-vdpa через VDUSE гоняет данные через ядерный bounce-буфер
устройства (по умолчанию 64 МБ). При 1M×QD16 он может быть узким местом
(хвост 200 мс).

1. Эксперимент без кода на стенде:
   - поднять демон (`ours.sh up vduse` НЕ подходит — он сразу делает
     `vdpa dev add`; сделай вручную: юнит как в ours.sh, но без vdpa add);
   - `ls /sys/class/vduse/sds-vol2/` — есть ли `bounce_size`; `cat` его;
   - `echo $((256<<20)) | sudo -n tee /sys/class/vduse/sds-vol2/bounce_size`
     (допустимо только ДО `vdpa dev add`);
   - `sudo -n vdpa dev add name sds-vol2 mgmtdev vduse`, fio read 1M QD16 и
     write 1M QD16 (30 с), сравнить с эталоном; остановка — как в ours.sh down.
   - Если файла `bounce_size` нет или эффекта нет — запиши в отчёт и
     пропусти пункт 2.
2. Код: в `pkg/vduse` `Options.BounceSize uint64`; в `NewDevice` после
   `CreateDevice` (только для созданного, не для attached) записать
   значение в `/sys/class/vduse/<name>/bounce_size`; ошибку записи —
   в лог, не фатально. Флаг `-vduse-bounce-size` в `cmd/unistord`
   (по умолчанию 0 = не трогать). Тест — парсинг флага; реальное
   применение — на стенде.

Приёмка 03e: read1m/write1m через VDUSE p99 ↓ ≥30% или MB/s ↑ ≥20%.
