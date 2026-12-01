# Шаг 40 (сквозной) — «быстрее, чем сейчас»: методика и цели

## Методика

- `todos/claude-speedup/METHOD.md`: тот же стенд, бюджет M, 3 повтора, сырые
  fio JSON и профили в `results/`.
- Стенд обязан быть исправным (шаг 00). Прогоны с NVMe-таймаутами или MCE
  отбрасываются.
- Три уровня замеров:
  1. **Микробенч стора** (`storebench`, шаг 00) — без сети. Показывает чистый
     выигрыш стора.
  2. **Кластер** — fio через NBD и VDUSE, как в эталоне.
  3. **Vitastor 3.x** с `meta_format=3` на том же стенде и бюджете —
     эталон-соперник.
- Матрица:
  - профили задаются по `immediate`/`flush`, csum `none`/`crc32c-4K`, rep:3
    (и EC после plan-ec);
  - задания: randwrite 4K QD1/QD128, randread 4K QD1/QD128, write/read 1M
    QD16, смешанное 70/30, каждые N операций FLUSH.
- Обязательно меряется **WA** (байты на устройство / байты клиента) и **CPU
  OSD на операцию**.

## Цели (сравнение с эталоном шага 00 на том же стенде)

| Метрика | Цель |
|---|---|
| storebench 4K randwrite QD1 p50 | ≥ 30% быстрее `-commit none -direct`, ≥ 2× быстрее `-commit journal` |
| WA 4K rep | ≤ 1.15 (сейчас journal = 2.01) |
| WA 1M | ≤ 1.05 |
| FLUSH гостя (цена Sync) | один flush устройства; с `capImmediateCommit` — 0 |
| кластер randwrite 4K QD1 IOPS | ≥ +30% |
| кластер randwrite 4K QD128 IOPS | ≥ +15% при том же или меньшем CPU OSD |
| кластер write 1M QD16 | ≥ +20%, p99 без многосекундных хвостов |
| randread 4K QD1/QD128, read 1M | не хуже эталона (дальше — транспорт, `claude-speedup`) |
| RSS OSD | ≤ эталона + мета-RAM по формуле D3 |
| против Vitastor 3.x | randwrite не хуже на том же CPU; цель «обогнать» — в roadmap Фазы 5 |

Не достигнута цель → профиль CPU, off-CPU и diskstats в отчёт, и решение с
владельцем (не подкручивать цели).

## Исследования после основных целей (по команде владельца)

- IOPOLL + poll queues NVMe.
- NVMe passthrough (`uring_cmd`): обход блочного слоя ядра.
- Атомарные записи > 4K на дисках с AWUPF (Micron, Kioxia — по докам
  Vitastor): intent-путь для 8–64K.
