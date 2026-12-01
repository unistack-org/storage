# Шаг 13 — пул как S3-хранилище: реплика или EC на пуле

## Зачем

Решение владельца: избыточность настраивается на пуле. Оператор создаёт пул,
указывает реплику или EC (по умолчанию для S3 — EC `4/2`), помечает его как
S3-хранилище и создаёт бакеты в этом пуле.

Поля EC общие с `todos/plan-ec.md` §3.1. Когда дойдёт до EC блока, форма пула
уже будет готова, и вторая форма не понадобится.

## Что читать

- `CONTRACT.md` §3a (поля и правила), §8 (`-s3-default-pool`, `-s3-regions`,
  `-s3-storage-classes`).
- `pkg/meta/pools.go`: `PoolRecord`, `Validate`, `PutPool` (CAS rev 0).
- `cmd/unistorctl/main.go`: `pool create` (флаги `-replicas`, `-min-size`,
  `-pg-num`, `-rule`, `-qos`).
- `cmd/unistord/admin.go`: `handleCreatePool`. `api/openapi.yaml`: схема пула.
- `crush/presets.go`: готовые EC-правила (`EC2Plus2AcrossDCs` и др.).

## Что сделать

1. `PoolRecord`: поля из CONTRACT §3a, JSON-имена буква в букву. Старые
   записи без полей читаются как `application=""` (block) и
   `mode=""` (replicate). Обратная совместимость обязательна.
2. `Validate()`:
   - правила §3a для `application = "s3"`;
   - для `application = "block"` с `mode = "ec"` — ошибка
     `ErrInvalidPool` с текстом «EC для томов — `todos/plan-ec.md`, ещё не
     реализовано». Чужую работу не начинаем, но форму не ломаем;
   - число failure domains правила проверяется по текущей crush map, если
     она доступна (функция из `crush/check.go`, найди по имени
     `domainsForClass` / `CheckClass`).
3. Тома нельзя создать в пуле `s3`, бакеты нельзя создать в пуле `block`. Для
   томов это проверка в `CreateVolumeInPool` (`pkg/client`), для бакетов —
   шаг 21.
4. CLI: `unistorctl pool create <name> -app s3 (-ec K/M | -replicas N)
   [-rule R] [-s3-success S] [-s3-extra E] [-s3-repair R] [-s3-meta-rule R]`.
   `pool ls/show` выводит `app`, `mode`, `ec`.
5. Admin API `/v1/pools` и `api/openapi.yaml`: новые поля.
6. Резолв для шлюза — функция `pkg/metabase.SchemeFromPool(p *meta.PoolRecord)
   metapb.Scheme` с дефолтами §3a. Одна функция, её же вызывает шаг 21.

## Тесты

- `pkg/meta`:
  - `TestPoolS3Validate`: таблица, включающая 4/2 при 5 доменах → ошибка,
    `s3_repair` вне k..k+m → ошибка, replicate 3 → ok;
  - `TestPoolLegacyJSON`: старая запись без новых полей — это блочный
    replicate.
- `pkg/client`: `TestVolumeRefusedInS3Pool`.
- `pkg/metabase`: `TestSchemeFromPoolDefaults`: 4/2 → success 6, repair 5,
  extra 1 при 7+ доменах и 0 при 6.
- `cmd/unistord`: `TestAdminPoolS3Fields` (POST/GET, roundtrip полей).

## Приёмка

Проверки зелёные. Все существующие тесты пулов и томов проходят без правок.
`unistorctl pool create s3data -app s3 -ec 4/2 -rule <правило на 6 хостов>`
создаёт пул.

## Не делать

EC для томов. Изменение существующих пулов (пулы неизменяемы).
