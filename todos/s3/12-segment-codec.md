# Шаг 12 — `pkg/erasure` + `pkg/segment`: rep/RS, long-tail, выбор OSD

## Зачем

Нужен один кодек, который превращает поток байт сегмента в pieces на OSD и
обратно:
- схема `rep:N` нужна для M1;
- схема `rs:k/m` нужна для M2;
- long-tail отмена по ADR A5;
- выбор OSD через CRUSH с записью placement по ADR A3.

Делается в две части: **12a** (rep, M1) и **12b** (RS, M2). Это два коммита;
12b стартует только по команде пользователя.

## Что читать

- `CONTRACT.md` §1, §3 (`Scheme`, `Piece`, `SegmentRecord`), §6.
- `pkg/replication/replication.go` (`fanout`): образец параллельной рассылки и
  отмены (F9).
- `pkg/placement` + `crush` (`DoRule`): как выбрать N OSD для seed (F8).
- `todos/plan-ec.md` §1.8, §3: уроки Vitastor по RS (golden-векторы,
  выравнивание, пиннинг библиотеки).

## Что сделать

### 12a — rep

- `pkg/segment`:
  ```go
  type Selector interface { Select(rule string, seed uint64, n int, exclude []int32) ([]int32, error) }
  type Uploader struct { Pool *sdsnet.Pool; Sel Selector; ... }
  func (u *Uploader) Put(ctx, scheme Scheme, rule string, r io.Reader, size int64) (SegmentResult, error)
  type Downloader struct { ... }
  func (d *Downloader) Get(ctx, seg *metapb.SegmentRecord, off, n int64, w io.Writer) error
  ```
- `Selector` поверх CRUSH:
  - seed = xxhash(`RootID`), это уже есть в `hash/`;
  - failure domain — из правила пула;
  - `exclude` нужен для repair и long-tail.
- Put для `rep:N`:
  - открыть `N+extra` `PieceWriter` и писать одни и те же данные;
  - после `success` коммитов отменить остальные (Cancel, плюс `PieceDelete`
    best-effort);
  - вернуть список `(num, osd)` реально закоммиченных pieces.
- Get: один piece, при ошибке или таймауте переход на следующий. Хеджирование:
  если ответа нет через p95-латентность, параллельно запросить второй piece.
- Буферы из пула, без аллокаций на 64 KiB-блок.

### 12b — RS

- `pkg/erasure`: обёртка над `klauspost/reedsolomon`.
  - Страйп = `share_size × k`. Последний страйп дополняется нулями,
    реальный размер берётся из `plain_size`.
  - Golden-векторы в `testdata/` (генерируются один раз, проверяются всегда).
  - Дельта-паритет (частичный rewrite страйпа): библиотека уже даёт
    `Encoder.Update` (full-shard, SIMD, nil для неизменённых шардов) —
    обёртка exposes её как `DeltaUpdate`. Range-limited 4K-дельта
    (4 KiB внутри шарда) — свой GF(2⁸) multiply, см. `plan-ec.md`
    §1.8 п.2; опционально PR `UpdateRange` в upstream.
- Put для `rs:k/m`:
  - кодировать поточно по страйпам;
  - `k+m+extra` писателей, коммит после `success`. Значения по умолчанию
    задаёт пул (CONTRACT §3a): для `4/2` success = 6, extra = 1, repair = 5.
- Get: запросить `k+read_extra` pieces, декодировать по первым k ответам
  каждого страйпа. Range внутри сегмента читает только нужные страйпы.

## Тесты

- 12a:
  - `TestRepPutGet` (кластер из 5 in-memory OSD, `pkg/sdsnet` test helpers);
  - `TestRepLongTailCancels` (один OSD медленный → его piece отменён, Put
    уложился в время быстрых);
  - `TestRepFailover` (один OSD мёртв при Get);
  - `TestSelectorFailureDomains` (никогда два piece в одном домене);
  - `TestSelectorDeterministic`.
- 12b:
  - `TestRSGolden`;
  - `TestRSAnyKOfN` (все сочетания потерь ≤ m для 4/2);
  - `TestRSRangeRead`;
  - `TestRSCorruptPieceDetected` (crc piece → исключить, взять другой);
  - бенчмарк encode/decode 64 MiB для `4/2` и `8/3`.

## Приёмка

Проверки зелёные. 12a: бенчмарк Put/Get 64 MiB `rep:3` на loopback записан в
отчёт. 12b: пропускная способность encode не ниже 2 ГБ/с на ядро (amd64,
AVX2), иначе остановись и сообщи.

## Не делать

Не писать мету (это шаги 20–21). Не делать repair (40).
