# Шаг 01 — прямой вызов локальных OSD (без сокета и протокола)

## Зачем (по профилю)

В одном процессе unistord клиент (VDUSE/NBD) и OSD живут вместе, но каждый
запрос к OSD сейчас: сериализуется в протокол sdsnet → пишется в AF_UNIX
socketpair (bufio 128 КиБ) → читается горутиной сервера → парсится →
исполняется → ответ обратно тем же путём. Это ~19% CPU (syscall read/write),
большая часть из ~20% планировщика (переходы между горутинами), memmove и
370 МБ памяти (bufio на каждом конце каждого соединения, до 64 соединений
на OSD). Vitastor так сделать не может (OSD — отдельные процессы), это наше
преимущество.

Идея: если OSD локальный, клиентский `sdsnet.Pool` вызывает серверную
логику (`admit` → `throttle` → `readInto`/`dispatchMut` → метрики) прямой
функцией, данные читаются сразу в буфер вызывающего. Протокол, фенсинг по
эпохе, QoS и метрики — те же функции, что и на проводе. Батчер чтений для
локального OSD не нужен (он экономит syscall'ы, которых больше нет).

## Файлы (только эти)

- `pkg/sdsnet/direct.go` — НОВЫЙ (тип Direct и вызов).
- `pkg/sdsnet/direct_test.go` — НОВЫЙ.
- `pkg/sdsnet/client.go` — поле `Pool.Direct` и ветка в методах Pool.
- `pkg/client/client.go` — `Cluster.SetLocalDirect`, установка в `pool()`,
  обход батчера в `readChunk`.
- `pkg/client/` — тест (новый файл `localdirect_test.go`).
- `cmd/unistord/main.go` — флаг и подключение (рядом с `SetLocalDial`).
- `scripts/bench/cmp2/ours.sh` — только если нужно (флаг идёт через `EXTRA`).

## Что прочитать перед началом

1. `pkg/sdsnet/server.go`: `handle` (как сервер ищет backend: `s.lookup(name)`,
   limits: `s.Limits(name)`), `throttle`, `dispatch`, `admit`, `readInto`,
   `dispatchMut`, `statusFromErr`, поля `Server` (Metrics, Aggregate,
   draining, minEpoch).
2. `pkg/sdsnet/client.go`: методы `Conn.do`, `Conn.op`, `Conn.Read`, `Write`,
   `WriteZeroes`, `Trim`, `Sync`, `Remove`, `Stat`, `StatInfo`, `StatDisk`,
   `Ping`; методы `Pool.*` (Read/Write/WriteZeroes/Sync/Remove/Stat/StatInfo/
   StatDisk/Ping/Batch/BatchEach); счётчики `pp.inflight`, `pp.ops`, `pp.epoch`.
   ВАЖНО: какие ошибки возвращает каждый метод Conn при каждом статусе —
   Direct обязан возвращать ТЕ ЖЕ (тип `*Error` с теми же Op/Status/Value,
   те же `exists=false` для NotFound в Stat/StatInfo и т.п.).
3. `pkg/client/client.go`: `Cluster.pool` (~стр. 678, как ставится
   `pp.Local` из `c.localDial`), `SetLocalDial`, `readChunk` (вызов
   `v.batchRead`), `replicaWrite`.
4. `cmd/unistord/main.go`: `clusterBoot`, блок local-direct (`dial := func(osdID int32)`,
   `d.Server()`), тип `localDirect`, места где вызывается `SetLocalDial`
   (cl, bootCl, admin.cluster(), reloadCl).

## Реализация

### A. `pkg/sdsnet/direct.go`

```go
// Direct is an in-process call path into a Server: the same admission,
// QoS, epoch fencing, dispatch and metrics as a wire request, without the
// socket, framing or a serving goroutine. Reads land straight in the
// caller's buffer.
type Direct struct {
	s       *Server
	backend Backend
	limits  *qos.Pair
}

// Direct resolves export like a handshake does (lookup + Limits).
func (s *Server) Direct(export string) (*Direct, error)

// Do executes one request. For OpRead, out must be len(h.Length) and
// receives the data; resp.Value is the byte count. payload is the OpWrite
// data. It never retains out or payload after returning.
func (d *Direct) Do(ctx context.Context, h *ReqHeader, payload, out []byte) RespHeader
```
Тело `Do` повторяет то, что делает цикл `handle` для одного запроса:
1. если `d.s.draining.Load()` → вернуть `RespHeader{Status: StatusIO}`
   (клиент воспримет как ошибку OSD и пойдёт на другую реплику);
2. `if d.s.Aggregate != nil || d.limits != nil` → `status, proceed, alive := d.s.throttle(ctx, d.limits, h)`;
   `!alive` → `RespHeader{Status: StatusIO}`; `!proceed` → `RespHeader{Seq: h.Seq, Status: status}`;
3. `start := time.Now()`;
4. `if resp, ok := d.s.admit(h); !ok` → результат = resp;
   иначе `OpPing` → OK; `OpRead` → `d.s.readInto(ctx, d.backend, h, out[:h.Length])`;
   остальное → `d.s.dispatchMut(ctx, d.backend, h, payload, &rw)`, где `rw`
   — локальная переменная `connRW{}` (нужна только OpStatFS; для StatFS
   вернуть данные: см. ниже);
5. метрики как в `handle`: `if m := d.s.Metrics; m != nil && m.Request != nil { m.Request(h.Op, resp.Status, bin, bout, time.Since(start)) }`;
6. вернуть resp.

OpStatFS отдаёт 24 байта в `out` от `dispatchMut` — Do должен скопировать
их в `out` вызывающего (`copy(out, data)`), сигнатура: возвращай
`(RespHeader, int)` где int = длина данных, если так проще. Выбери одно и
напиши комментарий.

Ничего не менять в `handle`/`dispatch`/`readInto` (кроме, если нужно,
превращения закрытого куска в общую функцию — без изменения поведения).

### B. `pkg/sdsnet/client.go`

- В `type Pool struct` добавить поле:
  `Direct *Direct // in-process call path; when set, no connections are dialed`.
- В КАЖДОМ методе Pool, который делает запрос (Read, Write, WriteZeroes,
  Trim если есть, Sync, Remove, Stat, StatInfo, StatDisk, Ping, Batch,
  BatchEach) первой строкой:
  `if d := pp.Direct; d != nil { return pp.direct<Имя>(...) }`.
- Хелпер на каждый метод (в direct.go или client.go), который:
  - строит `ReqHeader` ровно как `Conn.op`/метод Conn (Op, OID, Offset,
    Length, Flags — FUA/Hole как в Conn; `Epoch: pp.epoch.Load()`);
  - `pp.inflight.Add(1); pp.ops.Add(1); defer pp.inflight.Add(-1)`;
  - вызывает `d.Do`;
  - переводит статус в ошибку ТОЧНО как Conn (`&Error{Op: h.Op, Status: rh.Status, Value: rh.Value}`
    при `Status != StatusOK`; особые случаи Stat/StatInfo/StatDisk — как в Conn).
- `Batch`/`BatchEach` на Direct: выполнить каждый sub-op через `Do`
  последовательно в цикле, заполнить `results[i]` как Conn.BatchEach
  (Status, Value, Err), вызвать `each(i)` после каждого. (Батчер для
  локальных OSD будет обходиться, это путь для полноты.)
- ВАЖНО: Direct-ветка не должна аллоцировать на успешном пути (ReqHeader —
  значение на стеке, без замыканий на горячем пути). `&Error` — только при
  ошибке.

### C. `pkg/client/client.go`

- Поле в `Cluster`: `localDirect func(osdID int32) *sdsnet.Direct`.
- `func (c *Cluster) SetLocalDirect(f func(osdID int32) *sdsnet.Direct)` —
  по образцу `SetLocalDial` (под `poolsMu`), комментарий.
- В `Cluster.pool`: после установки `pp.Local` —
  `if c.localDirect != nil { if d := c.localDirect(id); d != nil { pp.Direct = d } }`.
- В `readChunk`: перед `n, err, handled := v.batchRead(...)` — если
  `pp.Direct != nil`, батчер не вызывать (сразу `pp.Read`). Сделай так:
  ```go
  var n int
  var err error
  handled := false
  if pp.Direct == nil {
      n, err, handled = v.batchRead(ctx, ref, uint64(oid), inObj, p)
  }
  if !handled {
      n, err = pp.Read(ctx, uint64(oid), inObj, p)
  }
  ```
  Остальной код readChunk не трогать.

### D. `cmd/unistord/main.go`

- Флаг: `localCall := flag.Bool("local-direct-call", false, "in-process OSDs: call the OSD request path directly instead of through a socketpair (same fencing/QoS/metrics, no socket, no serving goroutine)")`.
- Протащить значение в `clusterParams` (по образцу других полей).
- В `clusterBoot` в блоке local-direct (где `dial := func(osdID int32)`):
  ```go
  directFor := func(osdID int32) *sdsnet.Direct {
      d := byID[osdID]
      if d == nil { return nil }
      srv := d.Server()
      if srv == nil { return nil }
      dd, err := srv.Direct("vol")
      if err != nil { return nil }
      return dd
  }
  ```
  `"vol"` — это имя экспорта, которое использует клиент (`sdsnet.NewPool(addr, "vol")`
  в pkg/client) — проверь, что совпадает.
- Добавить `directFor` в структуру `localDirect` (поле `direct`) и везде,
  где сейчас `X.SetLocalDial(localLocal.dial)`, при включённом флаге
  добавить `X.SetLocalDirect(localLocal.direct)` (cl в clusterBoot, bootCl,
  admin.cluster(), reloadCl). При выключенном флаге — ничего не меняется.

## Тесты (обязательно)

1. `pkg/sdsnet/direct_test.go` — ЭКВИВАЛЕНТНОСТЬ. Поднять сервер на
   memBackend (как в существующих тестах: `startServer(t, be)`), получить
   `srv.Direct(...)`. Сделать два Pool: обычный (TCP) и с `Direct`. Для
   каждого случая выполнить одно и то же через оба и сравнить результат и
   ошибку (`errors.As(err, &*Error)` → Op, Status, Value; для nil — оба nil):
   - Write (с FUA и без), Read существующего, Read несуществующего объекта
     (NotFound), Read за концом (EOF), WriteZeroes (hole и нет), Trim, Sync,
     Remove, Stat/StatInfo существующего и нет, StatDisk, Ping;
   - Batch из 5 чтений + 1 запись (результаты совпадают);
   - фенсинг: выставить серверу минимальную эпоху (найди, как это делают
     существующие тесты — `fence_test.go`) — Direct со старой эпохой
     получает тот же StatusStale и Value, что и TCP;
   - read-only сервер: запись через Direct → StatusReadOnly как у TCP.
2. Тест на отсутствие аллокаций: `testing.AllocsPerRun(1000, func(){ pp.Read(...) })`
   на Direct-пуле после прогрева == 0.
3. `pkg/client/localdirect_test.go`: кластер из 3 OSD (`newCluster(t, 3)`),
   `c.cl.SetLocalDirect(...)` через `c.daems[i].Server().Direct("vol")`
   ДО первого использования; создать том, записать 2000 чанков 4К со
   случайными смещениями и известным паттерном, прочитать, сравнить;
   снапшот+чтение старой версии (если в пакете есть тестовый хелпер для
   снапшотов — используй его); проверить, что на OSD-серверах НЕ было
   новых соединений (метрика ConnAccepted, если есть, или счётчик
   `Pool.Stats()` = 0 открытых соединений для локальных OSD).
4. Все существующие тесты зелёные (правило 8), включая
   `TestClientZeroAllocGate`.

Проверь, что тест эквивалентности ловит ошибку: временно испорть маппинг
статуса в Direct (например, верни nil вместо &Error для NotFound) — тест
должен упасть. Верни как было.

## Бенч и приёмка

1. Коммит 1 (флаг по умолчанию ВЫКЛ). Бенч с флагом:
   `EXTRA="-local-direct-call" BUDGET=M COLS="ours-nbd ours-vduse" ... RES=.../res-01`.
2. Профиль с флагом (prof.sh, переменная EXTRA так же) — в отчёт топ-10 CPU
   и heap «до/после».
3. Приёмка (M, против res-00):
   - ours-vduse randread QD128: IOPS ≥ базы −3%, ядра ≤ базы −20%;
   - ours-vduse randwrite QD128: IOPS ≥ базы −3%, ядра ≤ базы;
   - QD1 (оба): p99 не хуже базы +10%;
   - mem_peak ours-vduse ≤ базы −30%;
   - нет ABORT/HANG, fio без ошибок.
4. Если приёмка пройдена — коммит 2: флаг по умолчанию `true`
   (одна строка + текст флага), в сообщении цифры.
5. Если нет — НЕ включать, отчёт пользователю.
