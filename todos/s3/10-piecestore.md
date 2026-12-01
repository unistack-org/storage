# Шаг 10 — `pkg/piecestore`: hashstore на экстентах устройства

## Зачем

Pieces сегментов — блобы переменного размера: от 4 KiB до ~16 MiB, их
миллиарды. Нужен локальный движок с чексуммами, TTL, trash и компакцией
(ADR A4), который живёт в namespace `pieces` сырого устройства (шаг 05), без
файлов и каталогов. Сеть в этом шаге не трогаем.

## Что читать

- `CONTRACT.md` §1 (`PieceID`), §11 (namespace `pieces`).
- `pkg/devstore` (шаг 05): `Alloc`, `Commit`, `Replay`, `Discard`.
- Образец идеи: Storj `storagenode/hashstore`, только дизайн. Код не переносить.

## Что сделать

Новый пакет `pkg/piecestore`.

```go
type Store struct{ ... }
func Open(ns *devstore.Namespace, opts Options) (*Store, error)
func (s *Store) Writer(id PieceID, expires time.Time) (*Writer, error) // потоковая запись
func (w *Writer) Write(p []byte) (int, error)
func (w *Writer) Commit(size uint64, crc uint32) error                 // атомарно делает piece видимым
func (w *Writer) Cancel() error
func (s *Store) ReadAt(id PieceID, p []byte, off uint64) (int, error)  // проверяет crc при полном чтении
func (s *Store) Stat(id PieceID) (Info, error)                         // ErrNotFound
func (s *Store) Delete(id PieceID) error                               // идемпотентно
func (s *Store) Range(after PieceID, fn func(Info) bool) error         // для List/scrub
func (s *Store) Retain(createdBefore time.Time, keep Filter) (trashed int, err error)
func (s *Store) RestoreTrash(createdAfter time.Time) (int, error)
func (s *Store) Compact(ctx context.Context) error
func (s *Store) Stats() Stats  // live/trash/dead bytes, сегменты лога, загрузка индекса
```

Раскладка внутри namespace `pieces`:

- **Сегменты лога.** Это экстенты по 256 MiB (`AllocHint{Contiguous: true}`),
  append-only. Запись = `header(64 Б: magic, ver, piece_id, size, crc32c,
  created, expires, flags) ‖ data ‖ pad до 4 KiB`. Номер сегмента и его
  экстент фиксируются `Namespace.Commit` при открытии сегмента.
- **Индекс.** Хэш-таблица открытой адресации, слот 64 Б: `piece_id, segment,
  offset, size, crc, created, expires, flags(trash|dead)`.
  - Индекс держится **в RAM** (64 Б × 1 млрд pieces = 64 GiB — это предел,
    см. ниже) и персистентен так:
    - изменения слотов батчами пишутся в журнал namespace (`Commit`);
    - периодически снимается чекпоинт таблицы в отдельные экстенты;
    - при старте: чекпоинт + replay журнала.
  - Если узлу не хватает RAM (> 200M pieces на OSD), индекс переводится на
    дисковый вариант со страницами в экстентах и кэшем. Это отдельный ADR,
    в шаге не делать, только метрика `index_bytes` и предупреждение.
- **Commit piece:**
  1. данные записаны в сегмент (O_DIRECT);
  2. слот попадает в журнальный батч;
  3. `Namespace.Commit` (FUA, групповой — один на батч);
  4. ack.
  
  После краха до шага 3 piece отсутствует, а его байты — мёртвые.
- **Компакция.** Сегмент с `dead/total > DeadRatio` (0.25) копируется
  живыми записями в новый сегмент. Затем одним `Commit` переключаются слоты и
  освобождается старый экстент. Старый экстент получает `Discard`. Компакция
  идёт в фоне через `Options.BackgroundLimiter` (`pkg/qos`,
  `-piecestore-io-limit`, ADR A10).
- **TTL:** истёкшие pieces считаются мёртвыми и при чтении отвечают
  `ErrNotFound`.
- **Trash:** флаг в слоте. `RestoreTrash` его снимает. Окончательное удаление
  после grace — через компакцию.
- `Filter` — интерфейс `Contains(PieceID) bool`. Bloom-фильтр реализуется в
  шаге 41.

Флаг: пакет новый, в демон в этом шаге не подключается.

## Тесты (`pkg/piecestore/*_test.go`, устройство — файл)

- `TestPutGetRoundtrip`: размеры 0, 1, 4095, 4096, 1 MiB, 17 MiB.
- `TestCorruptionDetected`: портим байт данных на «устройстве» → `ErrCorrupt`.
- `TestCrashBeforeCommit`, `TestCrashMidBatch`: хук записи devstore, затем Open.
  Подтверждённые pieces на месте, неподтверждённых нет.
- `TestCheckpointPlusReplay`.
- `TestExpires`, `TestRetainAndRestore`.
- `TestCompactionKeepsLive`: случайная нагрузка put/delete → компакция →
  сверка со справочной map, а освобождённые экстенты вернулись в devstore.
- `TestIndexGrow`: 10M мелких pieces.
- `TestConcurrent` под `-race`.
- Бенчмарки `BenchmarkPut4K`, `BenchmarkPut1M`, `BenchmarkGet4K`. Цель:
  0 allocs/op на `ReadAt` с готовым буфером.

## Приёмка

Проверки README §7 зелёные. Бенчмарки в отчёте. `git diff --stat` — только
`pkg/piecestore`.

## Не делать

Не подключать к OSD и сети. Не создавать файлов и каталогов. Не делать bloom.
