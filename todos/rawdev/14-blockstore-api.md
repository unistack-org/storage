# Шаг 14 — `pkg/blockstore`: API с семантикой `pkg/store`

## Зачем

OSD, NBD-`StoreBackend`, vacuum и recovery должны работать с новым стором без
изменений в логике. Таблица семантики — F8 из `facts.md`.

## Что сделать

- `blockstore.Store` реализует всё, что OSD отдаёт через `sdsnet.Backend` и
  его расширения (`statInfoer`, `StatFS`):
  - `ReadAt`, `WriteAt` (с FUA), `WriteZeroes` (sparse), `Sync`, `Remove`,
    `Stat`, `StatInfo`;
  - плюс `Usage`, `DiskSpace`, `WriteStats`, `MetaInfo` — для метрик
    `cmd/unistord`.
- Семантика буква в букву:
  - отсутствующий объект → `ErrNoSuchObject` (wraps `fs.ErrNotExist`);
  - `Stat` = логический размер (4 MiB после первой записи, как сейчас с
    preallocate);
  - `StatInfo` alloc = выделенные pblock × pblock;
  - `Remove` идемпотентен;
  - `ErrNoSpace` до записи;
  - `Usage` логический.
- `Lookup()` (*os.File) в новом API отсутствует. В `pkg/nbd/store_backend.go`
  trim переходит на `WriteZeroes(sparse)` для обоих сторов. Это единственная
  правка старого кода в шаге, тесты NBD остаются зелёными.
- **Общий набор тестов семантики:** вынести существующие тесты `pkg/store`,
  которые проверяют семантику (не устройство файлов), в
  `pkg/storetest.Run(t, newStore)` и гонять на обоих сторах. Это гарантия
  замены.

## Тесты

- `storetest.Run` зелёный на `pkg/store` (как раньше) и на `pkg/blockstore`
  (на simdisk и на файле).
- Vacuum и recovery-тесты `pkg/client`, параметризованные стором.

## Приёмка

Оба стора проходят одинаковый набор. Старые тесты без правок, кроме переноса
в `storetest` (перенос — не удаление: в коммите показать соответствие).
