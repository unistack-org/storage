# Шаг 60 — Swift API (опциональный фасад)

Делать только по команде владельца: шаг нужен, если есть клиенты OpenStack.

## Зачем

Цель — заменить OpenStack Swift без переделки клиентов: python-swiftclient,
rclone `swift:`, Glance, бэкапы Cinder. Фасад работает поверх той же
metabase, что и S3. Объекты видны из обоих API.

## Что сделать

Пакет `pkg/swiftgw`, флаг `-swift-listen`. Флаг добавить в CONTRACT §8 тем же
коммитом, что и шаг, с согласия владельца.

- Соответствие: account = `Account`, container = бакет, object = объект.
- Аутентификация:
  - TempAuth-совместимый `GET /auth/v1.0` (ключ S3 как пользователь и
    пароль);
  - Keystone v3 токены — через проверку у внешнего Keystone (кэш), только
    по команде.
- Операции:
  - `GET/HEAD/POST` account;
  - `PUT/GET/HEAD/POST/DELETE` container: листинг с `prefix`, `delimiter`,
    `marker`, `end_marker`, `limit`, `format=json|xml`;
  - `PUT/GET/HEAD/POST/DELETE/COPY` object;
  - `X-Object-Meta-*`, `X-Container-Meta-*`, `X-Account-Meta-*`.
- Swift-специфика:
  - **SLO**: манифест → составной объект. Хранится как multipart-объект,
    если сегменты загружены через фасад. Иначе — объект-манифест с
    ссылками, а GET склеивает потоком.
  - **DLO** (`X-Object-Manifest`): GET склеивает по префиксу.
  - `X-Delete-At` / `X-Delete-After` → `ObjectRecord.expires_unix`
    (исполнитель — шаг 51).
  - **TempURL** (HMAC-SHA1/256 с `X-Account-Meta-Temp-URL-Key`), **FormPost**.
  - Container quotas (`X-Container-Meta-Quota-Bytes/Count`) → лимиты шага 53.
  - `X-Versions-Location` / `X-History-Location` → версионирование шага 50.
  - Container ACL `X-Container-Read/Write` (`.r:*`, `.rlistings`) → canned ACL
    и policy шага 32.
  - Bulk delete и `/info` (capabilities).

## Тесты

- Набор `swift` functional tests (из репозитория swift, `test/functional`):
  белый список.
- `TestS3SwiftInterop`: PUT через S3, GET через Swift и обратно, совпадает
  метадата.

## Приёмка

python-swiftclient upload/download/list, rclone `swift:`. Белый список
functional-тестов зелёный.
