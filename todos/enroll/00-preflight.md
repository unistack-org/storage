# Шаг 00 — подготовка: ветка и сверка фактов

Код не меняется. Цель — рабочая ветка и подтверждённые факты о коде, на
которые опираются шаги 01–06.

## 1. Ветка

1. `git status --short`. Незакоммиченные файлы, которые сделал не ты —
   остановись и попроси пользователя разобраться с ними.
2. `git switch -c feat/enroll` от текущего `master`.
3. Проверки из правила 7 README — зелёные. Если что-то красное ДО твоих
   правок — запиши в отчёт и остановись.

## 2. Сверка фактов

План писался по чтению кода. Подтверди каждый факт по исходникам и запиши
в `todos/enroll/facts.md` таблицу
«№ → файл:строка → подтверждено / опровергнуто / как на самом деле».

Исходники etcd-raft: `GOWORK=off go list -m -f '{{.Dir}}' go.etcd.io/raft/v3`.

| № | Утверждение |
|---|---|
| F1 | `meta.Store.Put` (`pkg/meta/meta.go`): `casRev >= 0` — условная запись; `casRev == 0` означает «ключа ещё нет» (create-only); `-1` — безусловно. Какую ошибку возвращает нарушение условия у `RaftStore` и у `DirStore` (`ErrConflict` или `ErrKeyExists`) |
| F2 | `RaftStore.start()` (`pkg/meta/raftstore.go`): `Bootstrap` вызывается только при пустом хранилище, непустом `cfg.Peers` и только на ноде с минимальным `memberID`. При пустом `cfg.Peers` `Bootstrap` не вызывается вообще |
| F3 | `wireMembership`: адрес из `Context` запоминается только для `ConfChangeAddNode`; `ConfChangeAddLearnerNode` не обрабатывается; пиры в транспорт добавляются только из `cs.GetVoters()` |
| F4 | В репозитории нет вызовов `ProposeConfChange` (`grep -rn ProposeConfChange pkg cmd`) |
| F5 | `proxyForward` (`pkg/meta/raftproxy.go`) находит proxy-адрес лидера только в статической карте `pr.Peers`, построенной из `cfg.Peers`/`cfg.ProxyPeers` в `startProxy` |
| F6 | etcd-raft v3.7.0, `raft.go`, `stepLeader`: если уже есть неприменённое изменение состава (`pendingConfIndex > applied`), новое предложение ConfChange НЕ отклоняется ошибкой, а заменяется пустой записью. Запиши точные строки и текст лога |
| F7 | etcd-raft: learner добавляется `ConfChangeAddLearnerNode`; повышение learner → voter делается `ConfChangeAddNode` с тем же id; удаление — `ConfChangeRemoveNode`. Отставание участника на лидере: `RawNode.Status().Progress[id].Match` и `.IsLearner` |
| F8 | У learner'а `BasicStatus().RaftState == StateFollower`, поэтому `proposeOnce` на learner'е возвращает `ErrNotLeader` и `apply` уходит в `proxyForward` |
| F9 | `tlsconf.Config.loadCert` принимает ключи ECDSA P-256 в PKCS#8 (`tls.LoadX509KeyPair`). `Provider.Reload` перечитывает сертификат и ключ, но не CA |
| F10 | `jsonError` (`cmd/unistord/admin.go`) пишет plain text через `http.Error`, не JSON. `writeJSON` пишет JSON |
| F11 | `bearerGate` (`cmd/unistord/exports.go`) пропускает без токена только `/healthz`; `/healthcheck` вынесен на внешний mux в `newAdminServer`. При пустом `-admin-token` гейта нет совсем |
| F12 | HTTP-команды `unistorctl` (`reload`, `export`, `status`) используют `exportFlags` и `exportRequest` из `cmd/unistorctl/export.go`. Запиши сигнатуры |
| F13 | `memBus`/`memTransport` (`pkg/meta/rafttransport.go`): можно ли зарегистрировать на шине новый транспорт после старта остальных, и дойдут ли до него сообщения. Как `testRaftCluster` (`raftstore_test.go`) создаёт ноды |
| F14 | Есть ли тест, который запускает `unistord` отдельным процессом (`grep -rn "exec.Command" cmd/unistord/*_test.go`). Можно ли вызвать `main()` из теста, или там `logger.Fatalf` и глобальные флаги |
| F15 | `golang.org/x/time` отсутствует в `go.mod` (ограничитель частоты пишется свой) |
| F16 | `makeSnapshot` и `restoreFSM` сохраняют и восстанавливают `ConfState` целиком, включая `Learners` (через `saveConfState`/`lastConfState`) |
| F17 | Снимок состояния (`loadSnapshotData`) содержит все ключи FSM без фильтра по префиксу — новые префиксы `cluster`, `nodes`, `enrolltokens` попадут в него без правок |
| F18 | `handleStatus` (`cmd/unistord/admin.go`): какой структурой отдаётся раздел raft и где формируются `warnings` |

## Приёмка

Ветка `feat/enroll` создана, проверки зелёные, `facts.md` заполнен и
закоммичен отдельным коммитом (`todos: enroll — сверка фактов`).

Если опровергнут любой из F1–F9, F13, F16, F17 — напиши пользователю до
начала шага 01: соответствующие шаги надо пересмотреть. По F10–F12, F14,
F15, F18 расхождение просто записать: шаги ссылаются на них как на образец.
