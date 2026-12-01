# Шаг 65 — адрес `<bucket>.<domain>` и свой домен на бакет (последний шаг)

Делать в конце, после M4, по команде владельца.

## Зачем

1. **Virtual-hosted style.** Адрес вида `https://<bucket>.s3.example.com/<key>`
   у AWS — вариант по умолчанию для новых SDK. Некоторые клиенты
   (часть SDK в режиме по умолчанию, CDN, браузерные приложения) path-style не
   используют. До этого шага работает только path-style.
2. **Свой домен на бакет.** Клиент вешает `files.company.ru` на свой бакет:
   статический сайт, раздача файлов, CDN-origin. Аналоги: AWS (CNAME на
   website endpoint с именем бакета = хост), Storj linksharing (TXT-записи
   `storj-root`/`storj-access` + CNAME), Swift `cname_lookup` + `domain_remap`.

## Что нужно со стороны инфраструктуры (в runbook)

- **DNS для virtual-hosted:**
  - wildcard `*.s3.example.com` → балансировщик или шлюзы;
  - сам `s3.example.com` нужен для path-style;
  - для website-домена (шаг 52) — отдельный wildcard `*.web.example.com`.
- **TLS для virtual-hosted:**
  - wildcard-сертификат `*.s3.example.com`;
  - ограничение: wildcard покрывает один уровень, поэтому имена бакетов с
    точкой (`my.bucket`) по HTTPS в virtual-hosted не работают. Так же у
    AWS. Документировать и рекомендовать имена без точек;
  - сертификат загружается через существующий механизм `pkg/tlsconf`
    (план `s3`, `-s3-tls-cert`), hot-reload уже есть.
- **Свой домен клиента:**
  - клиент заводит `CNAME files.company.ru → <bucket>.web.example.com` (или
    на общий `custom.example.com`);
  - для подтверждения владения — `TXT _unistor-challenge.files.company.ru = <токен>`.

## Что сделать

1. **Разбор хоста** (`bucketFromRequest` из шага 30), порядок:
   1. хост = `-s3-domain` → path-style;
   2. хост = `<b>.<s3-domain>` → бакет `b`, virtual-hosted;
   3. хост = `<b>.<website-domain>` → website-режим (шаг 52);
   4. хост есть в `sys/domains/<host>` → привязанный бакет в режиме привязки;
   5. иначе `NoSuchBucket`/400.
   
   SigV4: каноническая строка использует заголовок `Host` как пришёл. Тесты
   на оба стиля обязательны.
2. **`-s3-domain`** (CONTRACT §8): список доменов через запятую (несколько
   зон).
3. **Привязка своего домена:**
   - Запись `sys/domains/<host>` → `DomainBinding`; сертификаты лежат в
     `sys/certs/<id>` (CONTRACT §2). Маршруты admin — CONTRACT §9.
   - `mode`:
     - `website` (по умолчанию): только GET/HEAD анонимно, правила
       website/ACL бакета; так Storj linksharing и AWS website;
     - `api`: полный S3 API с SigV4 на этом хосте;
     - `presigned`: только presigned-ссылки.
   - API привязки:
     - S3-расширение `PUT /<bucket>?x-unistor-domain` (тело — хост);
     - admin `POST /v1/s3/buckets/{name}/domains`;
     - `unistorctl s3 domain add|verify|ls|rm`.
   - Проверка владения:
     - шлюз резолвит TXT `_unistor-challenge.<host>` и сверяет токен; только
       после этого `verified = true` и трафик пускается;
     - перепроверка раз в сутки, при пропаже TXT — отвязка с алертом;
     - защита от захвата чужого домена: без verified домен не обслуживается.
4. **TLS для своих доменов:**
   - **ручной:** клиент загружает cert+key (`POST
     /v1/s3/buckets/{name}/domains/{host}/cert`). Ключ хранится обёрнутым
     `-s3-master-key-file`;
   - **автоматический ACME** (Let's Encrypt, TLS-ALPN-01 или HTTP-01 на шлюзе)
     — по команде владельца. Нужна зависимость `golang.org/x/crypto/acme`
     (правило 8, согласовать). Хранилище сертификатов и аккаунта ACME — в
     system ranges, чтобы все шлюзы отдавали один сертификат;
   - выбор сертификата по SNI — `tls.Config.GetCertificate` с кэшем,
     источник — system range (read-реплика на каждом шлюзе, ADR A2).
5. **Безопасность:**
   - ограничение числа доменов на аккаунт (`Limits`);
   - заголовок `Host` никогда не используется для SSRF или в редиректах без
     нормализации;
   - CORS на своём домене — правила бакета (шаг 52).

## Тесты

- `TestHostRoutingTable`: все варианты хоста, включая порт в `Host`, верхний
  регистр, точку в имени бакета.
- `TestSigV4VirtualHosted` (векторы AWS для virtual-hosted).
- `TestDomainUnverifiedRefused`, `TestDomainVerifyTXT` (фейковый резолвер),
  `TestDomainModeWebsiteNoWrite`, `TestSNICertSelection`.
- s3-tests с `calling_format = subdomain`: белый список.

## Приёмка

- `aws s3 --endpoint-url https://s3.example.com` с
  `addressing_style = virtual` работает.
- `https://files.company.ru/index.html` отдаёт сайт бакета с валидным
  сертификатом.
- Без TXT-записи домен не обслуживается.
