# Шаг 05 — devstore: см. `todos/rawdev/10-devstore.md`

Слой сырого устройства общий для блока и S3, поэтому вынесен в план переезда
блочного стораджа: `todos/rawdev/10-devstore.md` (вместе с шагами
`rawdev/02-simdisk.md` и `rawdev/03-iouring-ext.md`, от которых он зависит).
Раскладка устройства — `todos/rawdev/CONTRACT.md`.

Для S3 нужно:
- namespace'ы `pieces` (шаг 10) и `metafs` (шаг 06) с резервами
  `-metabase-reserve`;
- `Commit`/`Replay` для их журналов;
- `Alloc(Contiguous)` для сегментов лога pieces.

Если `rawdev/10` ещё не сделан — S3 ждёт его. Отдельной реализации в S3 нет.
