# 11 — Гигиена: TestScratchPool, gofmt, fio-verify, nbd-netlink (баги из ревью)

Мелкие ошибки, которые ревью нашло в шагах 01–05. Каждая — отдельный
коммит.

## 1. `TestScratchPool` падает под `-race` (баг 5)

Файл: `pkg/vduse/scratch_pool_test.go` (и `scratch_pool.go` только если
найдёшь реальную ошибку).

`GOWORK=off go test -race -count=1 ./pkg/vduse/` падает: «pooled buffer
not reused», потому что под race-детектором `sync.Pool` намеренно
выбрасывает часть элементов. Без `-race` тест проходит. Правило 8 сейчас
красное.

Исправить тест: проверки выбора класса и `len` оставить всегда; проверку
переиспользования/аллокаций не делать зависимой от поведения `sync.Pool`
под race (build-тег `race`/`!race` с константой, по образцу, если в
репозитории уже есть такой приём — поищи `raceEnabled`). Тест не удалять
и не ослаблять без `-race`.

Воспроизведение: `GOWORK=off go test -race -count=1 ./pkg/vduse/`.

## 2. gofmt (баг 6)

`gofmt -l pkg cmd` должен перестать выдавать:
`cmd/unistord/exports.go`, `cmd/unistord/nbd_netlink_linux.go`,
`pkg/nbd/genl/genl_msg_test.go`.

Только `gofmt -w` на эти три файла, отдельным коммитом. Файлы
`pkg/store/direct_test.go` и `cmd/unistorctl/main.go` тоже в списке, но
они были такими до ревью — **не трогать**, упомянуть в отчёте.

Воспроизведение: `gofmt -l pkg cmd`.

## 3. fio-verify для multi-conn и netlink (из 02)

Шаг 02a.4: fio `--verify=crc32c --numjobs=4` не запускался — заменён на
cmp-roundtrip; для netlink verify нет. Запустить verify-прогон на
multi-conn (unix) и на netlink; данные должны пройти crc32c.

## 4. nbd-netlink после нечистой смерти (из 02c)

`ClientFlags: 0` — после `kill -9` `/dev/nbdN` остаётся мёртвым до
`nbd-client -d`. Определить поведение: либо поднять флаг, чтобы устройство
восстанавливалось, либо задокументировать, что после нечистой смерти
нужен ручной `nbd-client -d`. Решить с пользователем.

## 5. Пометка в 03a о невыполненном критерии

В `03-memory-and-seq.md` (раздел 03a) пометить, что критерий «mem_peak ↓»
не выполнен и был снят агентом; прирост +9% сравнивался с прогоном другого
дня. Не переписывать результат — только пометка.

## Приёмка

- `GOWORK=off go test -race -count=1 ./pkg/vduse/` зелёное.
- `gofmt -l pkg cmd` выдаёт только `pkg/store/direct_test.go` и
  `cmd/unistorctl/main.go` (предсуществующие).
- fio-verify прогнаны на multi-conn и netlink, данные прошли crc32c.
- nbd-netlink поведение после нечистой смерти определено и задокументировано.
