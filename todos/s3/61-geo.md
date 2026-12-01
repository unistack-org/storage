# Шаг 61 — геофенсинг, мульти-регион, репликация бакетов

## Зачем

- У Storj есть placement constraints: данные бакета не покидают регион (EU и
  т. п.).
- У Swift есть регионы в ring и container sync.
- CRUSH у нас уже знает топологию `region → zone → rack → host → disk`.

## Что сделать

1. **Геофенсинг бакета:**
   - `Bucket.placement` = имя CRUSH-правила, ограниченного регионом или
     зоной. Задаётся `LocationConstraint` при CreateBucket: таблица регион →
     правило, флаг `-s3-regions` — в CONTRACT §8 через правку с согласия
     владельца.
   - Сегменты бакета выбираются только этим правилом (`Selector`).
   - Range'и меты бакета тоже размещаются в этом регионе (шаг 22, ограничение
     при split/move).
   - repair, drain и rebalance не выводят pieces и range'и за пределы
     правила. Это инвариант с тестом.
2. **Мульти-регион:**
   - один кластер на несколько регионов;
   - синхронные реплики range — в домашнем регионе бакета;
   - read-реплики system ranges — во всех регионах (ADR A2), поэтому auth
     работает локально в каждом регионе;
   - записи в чужой регион идут на его primary (латентность WAN —
     документировать);
   - шлюз отвечает `PermanentRedirect`/`AuthorizationHeaderMalformed`
     region-hint по правилам AWS.
3. **Репликация бакетов (CRR, аналог container sync):**
   - `PutBucketReplication` (XML AWS, подмножество: `Destination` в этом же
     кластере или внешнем S3-эндпоинте, `Filter`, `DeleteMarkerReplication`);
   - очередь событий — из уведомлений шага 52;
   - асинхронная доставка;
   - заголовок `x-amz-replication-status`.

## Тесты

- `TestPlacementNeverLeavesRegion` (property-тест по repair, drain, rebalance
  и split).
- `TestRegionRedirect`, `TestCRRReplicatesAndDeletes`.

## Приёмка

Стенд из 2 «регионов» (разные CRUSH-ветки): бакет EU после отказа и repair
не имеет ни одного piece вне EU (проверка обходом меты). CRR догоняет после
разрыва связи.
