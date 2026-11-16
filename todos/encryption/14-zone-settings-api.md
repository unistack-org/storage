# 14. Настройки zone/volume, UI/API, валидация, миграция схемы

**Статус:** todo | **Зависит от:** 13 | **Блокирует:** 15 | **Оценка:** 3

> **Границы репо:** «zone» — понятие SaaS control plane (**не в этом репо**).
> В этом репо: node-level control plane = `cmd/unistord` + `api/openapi.yaml`,
> meta = `pkg/meta`. Задача описывает **контракт** настроек и ту часть, что живёт
> в этом репо; SaaS-часть (zone UI, zone settings store) — в её репо по контракту.

## Цель

Дать оператору включить шифрование дисков: **zone-level toggle** (v1, Q23) +
алгоритм (Q2), user-facing бейдж (Q24), валидация и миграция схемы `VolumeSpec`.

## Скоуп / вне скоупа

**В скоупе (контракт + часть в этом репо):**
- Zone-level toggle: `disk encryption on/off` (v1; per-volume override — вне v1, Q23).
- Алгоритм: AES-256-XTS (дефолт) / AES-128-XTS (Q1, Q2) — per-zone настройка.
- User-facing: бейдж «encrypted» + алгоритм + дата ротации (Q24).
- Валидация: toggle включается только для **новых** томов (Q14: online conversion
  вне v1); существующие тома не конвертируются.
- Миграция схемы: `VolumeSpec` (pkg/meta/records.go:67) + `api/openapi.yaml`.

**Вне скоупа:**
- Per-volume override (v2, Q23).
- Online-конверсия существующих томов (Q14).
- Rотация (16).

## Дизайн

### Настройки (контракт)

```
ZoneSettings {
    diskEncryption: {
        enabled:   bool          // zone-level toggle (v1)
        algorithm: "aes-256-xts" | "aes-128-xts"   // дефолт aes-256-xts (Q1/Q2)
    }
}

VolumeSpec (pkg/meta/records.go:67) — добавляются поля:
    encryption: {
        enabled:    bool
        algorithm:  string
        sectorSize: uint32   // 4096 (Q7)
        ivTweak:    uint64   // v1 = 0
        // DEK/header — НЕ здесь (в control-plane meta DB, 13)
    }
```

- **Zone → Volume:** при создании тома в зоне с `diskEncryption.enabled=true` —
  volume наследует `enabled` + `algorithm` из zone settings.
- **Только новые тома (Q14):** toggle влияет на тома, создаваемые **после**
  включения; существующие не конвертируются (online conversion вне v1).

### User-facing (Q24)

- Бейдж «encrypted» на томе.
- Показ: алгоритм (AES-256-XTS / AES-128-XTS) + дата последней ротации (16).
- Источник: `VolumeSpec.encryption` + `rotatedAt` (из 13).

### Валидация

- Toggle `enabled=true` → только для новых томов; попытка включить на существующем
  → ошибка «online conversion не поддерживается в v1» (Q14).
- Алгоритм: только `aes-256-xts` / `aes-128-xts`; другое → ошибка.
- `sectorSize` = 4096 (фиксировано, Q7); `ivTweak` = 0 (v1).

### API (openapi.yaml)

```
GET  /zones/{id}/settings            → ZoneSettings (вкл. diskEncryption)
PUT  /zones/{id}/settings            → обновить (toggle, algorithm)
GET  /volumes/{id}                   → VolumeSpec (вкл. encryption + бейдж-поля)
```

## Шаги

- [ ] `api/openapi.yaml`: схемы `ZoneSettings.diskEncryption` + `VolumeSpec.encryption`
      + эндпоинты (GET/PUT zone settings, GET volume).
- [ ] `VolumeSpec` (pkg/meta/records.go:67): добавить блок `encryption` (без ключей).
- [ ] Валидация: toggle → только новые тома (Q14); алгоритм из допустимого списка.
- [ ] Zone → Volume: наследование `enabled`/`algorithm` при создании тома.
- [ ] User-facing: бейдж + алгоритм + дата ротации (Q24).
- [ ] Миграция схемы: backward-compat (старые тома без блока `encryption` = disabled).

## Критерии приёмки

- Zone toggle `enabled=true` → новые тома создаются зашифрованными (наследуют
  алгоритм).
- Существующий том: toggle не конвертирует (ошибка, Q14).
- Алгоритм: только aes-256-xts / aes-128-xts; дефолт aes-256-xts.
- Бейдж: том показывает «encrypted» + алгоритм + дату ротации (Q24).
- Миграция: старые `VolumeSpec` (без блока) читаются как `enabled=false` (backward-compat).
- OpenAPI: схемы валидны, эндпоинты работают (GET/PUT).

## Тесты

- `TestZoneToggleNewVolume`: toggle on → новый том зашифрован.
- `TestNoOnlineConversion`: toggle на существующем томе → ошибка (Q14).
- `TestAlgorithmValidation`: недопустимый алгоритм → ошибка.
- `TestInheritFromZone`: том наследует `enabled`/`algorithm` из zone.
- `TestBadgeFields`: бейдж + алгоритм + дата ротации в GET volume.
- `TestSchemaMigration`: старый VolumeSpec (без блока) → `enabled=false`.
- `TestOpenAPIValidate`: схемы/эндпоинты валидны.

## Риски и открытые вопросы

- **Q23 (zone-only vs per-volume)** — v1 zone-level; per-volume override — v2.
  Если нужен override раньше — пересмотреть.
- **Q24 (бейдж)** — формат/поля бейджа; сверить с product.
- **Q14 (online conversion)** — v1 только новые тома; если product требует
  конверсию — отдельная задача (большая).
- **Разделение репо** — zone UI / zone settings store — SaaS (вне репо); здесь
  контракт + node-level. Координация с командой SaaS.
