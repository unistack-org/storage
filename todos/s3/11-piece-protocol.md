# Шаг 11 — sdsnet: piece-опкоды и подключение piece-store к OSD

## Зачем

Шлюзу нужно лить pieces на OSD и читать их по тому же транспорту, что и
блок: mTLS, epoch-фенсинг, пулы соединений, zero-copy.

## Что читать

- `CONTRACT.md` §6 (опкоды, `PieceExt`, биты `capPiece`, статусы), §8.
- `pkg/sdsnet/protocol.go`: опкоды, статусы, `capBatch`.
- `pkg/sdsnet/server.go`: `Backend`, опциональные расширения (образец —
  `statInfoer`), диспетчер `switch h.Op`.
- `pkg/sdsnet/client.go`, `stream.go`: клиентские вызовы и пайплайн.
- `pkg/osd/osd.go`: `objectBackend`, `New`, флаги демона в `cmd/unistord/main.go`.

## Что сделать

1. `protocol.go`: опкоды 32..39, статусы 16..17, бит `capPiece = 4`. Кодер и
   декодер `PieceExt` без аллокаций.
2. `server.go`: опциональный интерфейс бэкенда:
   ```go
   type PieceBackend interface {
       PiecePut(ctx, ext PieceExt, off uint64, p []byte) error
       PieceCommit(ctx, ext PieceExt, size uint64) error
       PieceGet(ctx, ext PieceExt, off uint64, p []byte) (n int, full uint64, err error)
       PieceStat(ctx, ext PieceExt) (uint64, error)
       PieceDelete(ctx, ext PieceExt) error
       PieceList(ctx, after [16]byte, dst []byte) (int, error)
       Retain(ctx, createdBefore int64, filter []byte) (int, error)
       TrashRestore(ctx, createdAfter int64) (int, error)
   }
   ```
   - Бит `capPiece` выставляется, только если бэкенд его реализует.
   - Фенсинг epoch действует на piece-опкоды так же, как на остальные (F6).
   - Незавершённые писатели хранятся на соединении: ключ — `piece_id`, ограничение —
     `MaxOpenPieces` (64). При закрытии соединения они отменяются.
3. `client.go`: `(*Conn).PiecePut/PieceCommit/PieceGet/…` и потоковый
   `PieceWriter` (чанки ≤ `MaxPayload`, пайплайн через `Stream`).
4. `pkg/osd`: новый вид OSD — **devstore-OSD**, по одному на `-data-dev`
   (CONTRACT §8).
   - Открывает устройство (`devstore.Open`; если суперблока нет —
     `unistorctl osd format <dev>`, сам демон не форматирует).
   - При `-piecestore` открывает namespace `pieces` → `pkg/piecestore` →
     `PieceBackend`.
   - `StatFS` отдаёт размер и свободное место устройства.
   - Id OSD берётся из суперблока: файла `<dir>/id` нет. Регистрация в
     `osds` такая же, как у существующих OSD.
   - Существующие OSD на `-data-dir` не меняются. В одном процессе могут
     быть оба вида.
5. `cmd/unistord/main.go`: флаги `-data-dev` (повторяемый), `-piecestore`,
   `-piecestore-io-limit`. По умолчанию выключено.
   `cmd/unistorctl osd format` — по `todos/rawdev/CONTRACT.md` §2. Если rawdev
   шаг 15 ещё не добавил команду, добавь её здесь буква в букву по контракту.
6. Изоляция (ADR A10): piece-опкоды обрабатываются отдельным пулом воркеров,
   а не воркерами блочных опкодов. Очередь piece-запросов ограничена, при
   переполнении сервер отвечает `StatusIO` с повтором на клиенте. Блочные
   запросы не стоят в очереди за pieces. Тест
   `TestBlockLatencyUnderPieceLoad`: p99 блочного 4K read на loopback при
   параллельной заливке pieces не растёт больше чем на 10%.

## Тесты

- `pkg/sdsnet`: `TestPieceOpsRoundtrip` (in-memory бэкенд), `TestPieceNotSuppOnOldServer`
  (сервер без расширения → `StatusNotSupp`, клиент видит отсутствие `capPiece`),
  `TestPieceFenced` (epoch ниже минимума → `StatusStale`),
  `TestPieceCancelOnDisconnect`, `TestPieceTLS`.
- `pkg/osd`: `TestOSDPieceStore` (devstore-OSD на файле-устройстве с
  `-piecestore` + реальный клиент: 1000 pieces, затем рестарт OSD, затем
  чтение), `TestDevOSDIdentityFromSuperblock` (подменили устройство → fatal).
- Существующие гейты нулевых аллокаций (`pkg/sdsnet/bench_test.go`, NBD) не
  регрессируют. В отчёт — до и после.

## Приёмка

Проверки зелёные. Без `-piecestore` демон ведёт себя байт в байт как раньше
(старые тесты без правок).

## Не делать

Не менять `Version`. Не трогать блочные опкоды. Не делать range-опкоды
(это шаг 20).
