# 16. Ротация: KEK re-wrap, смена passphrase keyslot, (опц.) DEK-ротация

**Статус:** todo | **Зависит от:** 13 | **Блокирует:** 30 | **Оценка:** 3

> **Границы репо:** KMS и SaaS-часть — **не в этом репо**. В этом репо:
> `cmd/unistord` + `api/openapi.yaml` (контракт), `pkg/luks2` (keyslot-операции).
> Задача описывает **контракт** и ту часть, что живёт в этом репо.

## Цель

Реализовать ротацию ключей: **KEK re-wrap** (обязательно, данные не трогаем, Q6)
и **смена passphrase keyslot'а** (LUKS2-заголовок); **DEK-ротация с
перешифрованием** — вне v1 (Q6: только KEK re-wrap).

## Скоуп / вне скоупа

**В скоупе:**
- **KEK re-wrap** (обязательно): новый KEK из KMS → переобёртка wrapped DEK;
  **данные (payload) не трогаются** (DEK тот же, Q6).
- **Смена passphrase keyslot'а**: добавить/удалить keyslot в detached LUKS2-
  заголовке (3 keyslots, A8) — например, смена operator recovery passphrase.
- Аудит ротации (Q18): событие `key.rotate`.

**Вне скоупа:**
- **DEK-ротация с перешифрованием данных** (через mirror на новый том) — v2 (Q6).
- Ротация zone-level (политика, расписание) — SaaS.

## Дизайн

### KEK re-wrap (обязательно, Q6)

```
до:   DEK ──(KEK_old)──► wrapped_DEK_old   (в meta DB)
после: DEK ──(KEK_new)──► wrapped_DEK_new   (в meta DB)
       payload: НЕ ТРОГАЕМ (DEK тот же)
```

- Новый KEK из KMS (KMS сам ротирует KEK); control plane:
  `unwrap(wrapped_DEK_old, KEK_old) → DEK → wrap(DEK, KEK_new) → wrapped_DEK_new`.
- **Payload не перешифровывается** — DEK тот же, только обёртка меняется.
  Дёшево, online (том можно не останавливать: DEK в памяти клиентов не меняется).
- `dekVersion` **не** инкрементируется (DEK тот же); `kekVersion`/`rotatedAt` — да.
- **Атомарность:** записать `wrapped_DEK_new` + обновить версию; при сбое —
  откат на `wrapped_DEK_old` (версионирование, Q16).

### Смена passphrase keyslot'а (LUKS2, A8)

```
detached LUKS2 header (878/503 KiB, 3 keyslots):
  keyslot 0: основной passphrase
  keyslot 1: operator recovery
  keyslot 2: резерв
смена: luks2.AddKeySlot(newPass) / luks2.RemoveKeySlot(slot)
```

- Операции над **detached заголовком** (в control-plane meta DB, 13):
  - `AddKeySlot(passphrase)`: новый keyslot (AF-split, Argon2id, 10).
  - `RemoveKeySlot(slot)`: удалить (например, старый recovery).
  - `ChangeKeySlot(slot, newPass)`: удалить + добавить.
- **DEK не меняется** — keyslot'ы это passphrase-обёртки DEK (LUKS2), не сам DEK.
- После смены — записать новый header в meta DB (версионирование, Q16).
- **Клиенты не затрагиваются** (DEK тот же, data path не меняется).

### DEK-ротация (вне v1, Q6)

- Ротация DEK с **перешифрованием** (mirror на новый том, переписать payload
  новым DEK) — **v2**. В v1 только KEK re-wrap.
- Если критично (комплаенс) — отдельная задача (большая: mirror + перешифровка).

### Аудит (Q18)

- Событие `key.rotate`: тип (kek-rewrap / keyslot-change), volumeID, timestamp,
  actor, версии (kekVersion до/после).
- **Запрещено логировать:** значения DEK/KEK/passphrase.

## Шаги

- [ ] KEK re-wrap: unwrap(old KEK) → wrap(new KEK); payload не трогаем (Q6).
- [ ] Версионирование: `wrapped_DEK_new` + `kekVersion`; откат при сбое (Q16).
- [ ] `pkg/luks2`: `AddKeySlot`/`RemoveKeySlot`/`ChangeKeySlot` (если ещё нет, 10).
- [ ] Смена passphrase keyslot'а в detached заголовке (meta DB, 13).
- [ ] Аудит: `key.rotate` (тип, версии, actor); без значений ключей (Q18).
- [ ] API: эндпоинт ротации (openapi.yaml) + контракт для SaaS.
- [ ] Тесты: re-wrap round-trip, keyslot add/remove, откат.

## Критерии приёмки

- KEK re-wrap: после ротации `unwrap(wrapped_DEK_new, KEK_new)` = исходный DEK;
  **payload не изменился** (DEK тот же).
- Том открывается после re-wrap (round-trip через 12) без остановки.
- Смена passphrase keyslot'а: новый passphrase открывает header (cryptsetup, 20);
  старый — нет (после remove).
- Откат: сбой при re-wrap → `wrapped_DEK_old` восстановлен, том открывается.
- Аудит: `key.rotate` записан; значения ключей не в логах.
- DEK-ротация (перешифрование) — **не** в v1 (Q6).

## Тесты

- `TestKEKReWrap`: unwrap(new) = исходный DEK; payload не изменился.
- `TestReWrapNoDowntime`: том открывается после re-wrap (round-trip).
- `TestReWrapRollback`: сбой → откат на old, том открывается.
- `TestKeySlotAddRemove`: add → новый passphrase работает; remove → старый не работает.
- `TestKeySlotChange`: change → новый работает, старый нет.
- `TestAuditRotate`: `key.rotate` записан, без значений ключей.
- `TestDEKUnchanged`: re-wrap не меняет DEK (dekVersion тот же).

## Риски и открытые вопросы

- **Q6 (политика ротации)** — v1 только KEK re-wrap; DEK-ротация (перешифрование)
  — v2. Если комплаенс требует DEK-ротацию в v1 — пересмотреть (большая задача).
- **Атомарность re-wrap** — при сбое между unwrap и wrap: DEK в памяти control
  plane; нужен откат (версионирование, Q16).
- **KMS-ротация KEK** — KMS должен поддерживать coexistence old/new KEK на время
  re-wrap (иначе DEK теряется). Координация с KMS (Q15).
- **Keyslot-операции** — `pkg/luks2` (10) должен поддерживать Add/Remove keyslot;
  если нет — добавить (AF-split/merge, Argon2id).
- **Разделение репо** — KMS / SaaS-политика ротации вне репо; здесь контракт.
