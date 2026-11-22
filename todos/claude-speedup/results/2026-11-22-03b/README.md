# 03b — release connRW-буферов — результаты

## Вердикт

Код реализован, тесты зелёные, бинарь собран и развёрнут. **Но локальный
бенч не может измерить эффект 03b — по двум независимым причинам.**
Дельты в `summary-M.txt` — шум, не эффект.

## Почему 03b не виден в этом бенче

### Причина 1: `-local-direct-call` → в-process `Direct`-путь

Бенч запускается с `EXTRA="-local-direct-call"` (флаг по умолчанию `true`,
`cmd/unistord/main.go:182`). Тогда I/O идёт через `Direct.Do`
(`pkg/sdsnet/direct.go`), а не через wire-протокол:

- `OpRead` → `s.readInto(ctx, d.backend, h, out[:h.Length])` — буфер **вызывающего**
  (в `execIO` это `s.ioBuf` из пула), не `rw.b`.
- `OpWrite` → `dispatchMut` с payload-ом вызывающего.
- Остальные операции — `var rw connRW` на стеке, `b`/`rb` не растут.

`connRW.b` / `rw.rb` **никогда не растут** на direct-пути → `releaseLargeBufs`
ничего не освобождает.

### Причина 2: порог `keepConnBuf` = 1 МиБ, максимум I/O бенча = 1 МиБ

Даже на wire-пути `releaseLargeBufs` освобождает буфер только при
`cap(buf) > keepConnBuf`, где `keepConnBuf = 1 << 20` (1 МиБ).
Максимальный I/O в бенче — `read1m`/`write1m` = ровно 1 МиБ:

- `getBuf(1MiB)` → `make([]byte, 1MiB)` → `cap = 1MiB`; `1MiB > 1MiB` = **false**.
- `readBuf(1MiB)` → page-aligned `(1MiB+4095)&^4095` = 1 МиБ → тоже **false**.

Значит буфер не освобождается и на wire-пути при этом workload.

## Что это значит

03b — улучшение **только для wire-path** (сетевые OSD / socketpair
`-local-direct-call=false`) с I/O **> 1 МиБ**. Локальный стенд (vduse,
direct-call, ≤1 МиB) его не затрагивает. Код безопасен (все тесты
`pkg/sdsnet` зелёные), корректен для целевого сценария, оставляем.

## Бенч (для полноты)

**cmp2-res-03b** (бюджет M, `-local-direct-call`, 6 jobs × 3 reps):

| job | 03b | 03a2 (база) | Δ |
|---|---|---|---|
| randread4k-qd1 | 1028! IOPS | 2856! | (qd1-шум, «!» в обоих) |
| randread4k-qd128 | 146514 IOPS | 140857 | +4.0% |
| randwrite4k-qd1 | 4739 IOPS | 4682 | +1.2% |
| randwrite4k-qd128 | 78964 IOPS | 84247 | −6.3% |
| read1m-qd16 | 723! MB/s | 778 | −7.1% |
| write1m-qd16 | 665 MB/s | 672 | −1.0% |
| **mem_peak** | **212.7 MiB** | **195.3 MiB** | **+8.9%** |

Дельты в пределах шума (03b только *освобождает* буферы, не может
увеличить память; «!» = разброс репов >20%). mem_peak +8.9% — шум,
не эффект 03b.

## Дальше

03b принимается с поправкой: «wire-path only; не измеряется локальным
бенчем; безопасен, тесты зелёные». Дальше — 03c (bufio sizing,
условно: пропустить, если bufio < 50 МБ в heap-профиле).
