# Шаг 10 — `pkg/devstore`: сырое устройство без ФС (общий слой блока и S3)

## Зачем

Нижний слой для блока (namespace `blocks`) и S3 (`pieces`, `metafs`). Без ФС,
без каталогов и без файлов на узле. Устройство отдаётся OSD целиком. В
`todos/s3` на этот шаг ссылается шаг 05.

## Что читать

- `CONTRACT.md` §1–3 (раскладка, суперблок, namespaces), §5 (флаги).
- `pkg/store/deviceid.go` (`DeviceID`, `ValidateDeviceID`). Защита от
  перепутанных дисков переезжает в суперблок, не дублируется.
- `pkg/journal`: формат записей с crc32c и устойчивостью к рваному хвосту.
  Журнал устройства строится на нём, но **без** bufio и с O_DIRECT.
- `pkg/iouring` после шага 03, `simdisk` (шаг 02).

## Что сделать

```go
type BlockDev interface {            // реальное устройство, файл (тесты) или simdisk
    ReadAt(p []byte, off uint64) error
    WriteAt(p []byte, off uint64, fua bool) error
    Flush() error
    Discard(off, n uint64) error
    Size() uint64
    Geometry() Geometry              // logical/physical block, atomic_unit, write_cache(back|through), fua, discard_max
}

func Format(dev BlockDev, opts FormatOptions) error
func Open(dev BlockDev, opts Options) (*Device, error)
func (d *Device) Info() Info
func (d *Device) Namespace(name string) (*Namespace, error)    // "blocks", "pieces", "metafs"

type Extent struct{ Off, Len uint64 }                            // кратны AU
func (n *Namespace) Alloc(size uint64, hint AllocHint) ([]Extent, error)
func (n *Namespace) Free(ext []Extent) error                     // вступает в силу после Commit
func (n *Namespace) Commit(rec []byte) (lsn uint64, err error)   // запись в журнал устройства, групповой коммит
func (n *Namespace) Replay(fn func(lsn uint64, rec []byte) error) error
```

- **Суперблок** — две копии (CONTRACT §2): UUID устройства и кластера, OSD id,
  геометрия, AU, pblock, параметры журнала, указатели чекпоинтов.
  - Чужой суперблок или чужой OSD id → fatal (замена `devices.json`).
  - `Format` отказывается работать, если нашёл сигнатуру ФС, LVM, mdraid или
    наш суперблок, и не задан `-force`.
- **Аллокатор** — экстентный с первого дня (урок BlueStore: bitmap → AVL →
  hybrid):
  - битмап AU в RAM (1 бит на AU) плюс индекс свободных экстентов по размеру;
  - чекпоинт и журнал;
  - метрики `free_extents_by_size`, `fragmentation_ratio`.
- **Журнал устройства** — кольцо:
  - запись O_DIRECT из выровненных буферов, без bufio и без копий;
  - **настоящий group commit**: записи всех потребителей за окно собираются
    в одну запись (FUA или flush по D5 ADR), каждый ждёт свой LSN;
  - резерв места под commit/rollback (урок Vitastor: deadlock EC при
    заполненном журнале), CONTRACT §3.
- **Namespaces** делят место динамически, у каждого `Reserve` и `Limit`.
  Переполнение → `ErrNoSpace` с запасом для commit и компакции. Урок BlueFS
  spillover: метрика `ns_used/ns_reserve`.
- Устройство определяется по `/dev/disk/by-id/…`. Геометрия берётся из
  `/sys/block/*/queue/*` и ioctl (`BLKGETSIZE64`, `BLKSSZGET`,
  `BLKPBSZGET`). Для файла (тесты, macOS) геометрия синтетическая и задаётся
  опциями.

## Требования блока (обязательны)

- `AllocHint{Contiguous: true, Size: pblock}` — pblock одним куском.
- Перезапись на месте без журнала (intent-путь D4) разрешена.
- 0 allocs/op на пути `ReadAt`/`WriteAt` с готовым буфером.

## Тесты

- `TestFormatOpenRoundtrip`, `TestSuperblockSecondCopy`, `TestWrongOSDRefused`,
  `TestFormatRefusesSignature`.
- `TestAllocFreeReplay` на simdisk: потеря питания в любой точке → битмап
  совпадает с эталоном, ни один экстент не выдан дважды. `-count=500`.
- `TestFreeNotReusedBeforeCommit`, `TestGroupCommitEachWaitsOwnLSN` (урок
  Vitastor #77 и «fsync batch members actually wait»).
- `TestCommitReserveUnderFullJournal`, `TestReserveHonoured`.
- `TestAgingFragmentation`: 24 ч модельного времени random alloc/free →
  фрагментация в пределах порога.
- `TestZeroAllocIO`. Linux: тест на loop-устройстве.

## Приёмка

Проверки зелёные, chaos с `-count=500` чистый, бенч журнала (commit p50/p99 на
NVMe стенда) в отчёте.

## Не делать

Не трогать `pkg/store`. Не делать мету блока (шаг 11).
