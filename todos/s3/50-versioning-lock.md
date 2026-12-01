# Шаг 50 — версионирование, delete markers, Object Lock

## Зачем

Версионирование и WORM нужны бэкапам: Veeam, restic с immutability,
требования регуляторов. Swift и Storj это умеют, у Storj Object Lock есть с
2024 года. Раскладка `O‖LKey‖^Version` из CONTRACT §2 заложена под версии
с самого начала: новейшая версия идёт первой.

## Что сделать

- `PutBucketVersioning` / `GetBucketVersioning`: `Enabled`/`Suspended`.
  Выключить совсем после включения нельзя (как AWS).
- Семантика `CommitObject` по режиму бакета:
  - `Enabled`: старые версии остаются.
  - `Suspended`: заменяется версия с `versionId=null`. На диске это версия
    с `ObjectRecord.null_version = true` (CONTRACT §3).
- DELETE без `versionId` пишет `DELETE_MARKER`. DELETE с `versionId`
  удаляет конкретную версию.
- GET/HEAD с `versionId`. Если последняя версия — delete marker, ответ 404 с
  `x-amz-delete-marker: true`.
- `ListObjectVersions`: `key-marker`, `version-id-marker`, delimiter.
- `versionId` наружу — base62 от `Version`, плюс `null`.
- Object Lock:
  - `PutObjectLockConfiguration` (только при создании бакета или на
    версионированном бакете), `default_retention`;
  - `PutObjectRetention`: `GOVERNANCE` (обход через
    `x-amz-bypass-governance-retention` с правом) и `COMPLIANCE` (не
    обходится никем, включая admin API);
  - `PutObjectLegalHold`;
  - удаление версии под lock → `AccessDenied`;
  - lifecycle (шаг 51) не удаляет залоченные версии;
  - GC: залоченные версии живы по мете, поэтому GC их не трогает. Это
    проверяется тестом.
- Тест на инвариант: `COMPLIANCE` нельзя снять ни через S3, ни через
  `/v1/s3/*`.

## Тесты

- `TestVersioningEnabledKeepsAll`, `TestSuspendedNullVersion`,
  `TestDeleteMarkerSemantics`, `TestListVersionsPaging`.
- `TestComplianceUndeletable`, `TestGovernanceBypass`, `TestLegalHold`.
- s3-tests `versioning`, `object_lock` — в белый список.

## Приёмка

Белый список зелёный. Veeam-совместимость проверяется ручным сценарием в
`90-acceptance.md` M3, если у владельца есть Veeam.
