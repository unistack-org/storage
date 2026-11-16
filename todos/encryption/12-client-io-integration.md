# 12. Встраивание шифрования в IO-путь клиента

**Статус:** todo | **Зависит от:** 10, 11 | **Блокирует:** 15, 20, 22 | **Оценка:** 5

## Цель

Встроить `pkg/xts` в IO-путь `pkg/client` так, чтобы **в SDS уходил только
шифротекст**, а гость видел plaintext: шифрование на write, расшифрование на read,
корректная работа с нулями/спарсом (A6), discard/write_zeroes, fail-closed.

## Скоуп / вне скоупа

**В скоупе:**
- Точка вставки: `ReadAt`/`readChunk` (1773/1809), `WriteAt`/`writeChunk`/
  `quorumWrite` (1962/2002/2211), `WriteZeroes` (2375), `OpenVolume` (1219).
- DEK + параметры (cipher, sector_size, iv_tweak) — из control plane при open (A5).
- Нули/спарс: детекция **до** шифрования; нули не шифруются (A6).
- RMW для не-выровненных записей (Q7: 4096/4096 → RMW только на границах).
- Fail-closed: нет DEK → операции с ошибкой, **не** plaintext.

**Вне скоупа:**
- Шифрование metadata (только data, Q10).
- Online-конверсия существующих томов (Q14: только новые тома).
- AEAD (Q3).

## Дизайн

### Точка вставки

```
guest I/O (4K) → frontend (nbd/vduse/vub) → Volume.ReadAt/WriteAt
  → [ENCRYPTION LAYER] ← сюда
  → readChunk/writeChunk/quorumWrite → sdsnet → OSD (ciphertext)
```

Слой вставляется **между** `Volume` API и `readChunk`/`writeChunk`:
- **Write:** plaintext chunk (4 MiB) → дробим на 1024 × 4K-сектора →
  `Cipher.EncryptSectors` (in-place, буфер из пула) → `writeChunk` (ciphertext).
- **Read:** `readChunk` (ciphertext) → `Cipher.DecryptSectors` (in-place) →
  plaintext в буфер гостя.

### Ключевые правила

1. **Tweak = логический номер 4K-сектора диска** = `offset/4096 + iv_tweak` (A2).
   `offset` — офсет сектора в **виртуальном диске**, не в объекте.
2. **Нули (A6):** если чанк/сектор все нули (по `alloc`-битмапу или явной
   `WriteZeroes`) — **не шифруем**, пишем «дыру» (отсутствие объекта /
   `WriteZeroes(sparse)`). При read: отсутствующий объект → нули, **не
   расшифровываем**.
3. **RMW (Q7):** логический/физический блок 4096/4096 → запись, не выровненная по
   4K, требует read-modify-write: прочитать 4K-сектор, расшифровать, применить
   изменение, зашифровать, записать. Выровненные 4K-записи (обычный случай) — без RMW.
4. **Fail-closed:** если DEK недоступен (KMS-down, ошибка unwrap) — `OpenVolume`
   не возвращает рабочий volume; все I/O → ошибка. **Никогда** не пропускать
   plaintext в SDS и не возвращать ciphertext гостю.
5. **Writeback (writeback.go):** шифруем **при записи в writeback-кэш** (4K-страницы),
   а не при flush — кэш хранит ciphertext. Read из кэша → decrypt.

### Псевдокод (write path)

```
WriteAt(offset, data):
    if !hasDEK: return ErrNoKey            // fail-closed
    for each 4K sector s in [offset, offset+len):
        if allZero(data[s]):               // A6: нули не шифруем
            markHole(s); continue
        buf = pool.get(4K)
        copy(buf, data[s])
        cipher.EncryptSector(buf, s*4096)  // tweak = s + ivTweak
        writeSector(s, buf)                // → writeChunk/quorumWrite
        pool.put(buf)
```

### Псевдокод (read path)

```
ReadAt(offset, dst):
    if !hasDEK: return ErrNoKey            // fail-closed
    for each 4K sector s in [offset, offset+len):
        if isHole(s):                      // отсутствующий объект / sparse
            zero(dst[s]); continue         // A6: нули, не decrypt
        buf = pool.get(4K)
        readSector(s, buf)                 // ciphertext из SDS
        cipher.DecryptSector(buf, s*4096)
        copy(dst[s], buf)
        pool.put(buf)
```

### OpenVolume

```
OpenVolume:
    spec = meta.VolumeSpec                 // + поля шифрования (см. 13/14)
    if spec.Encryption.Enabled:
        dek, params = controlPlane.GetDEK(volumeID)   // A5: уже развёрнутый DEK
        if err: return ErrNoKey            // fail-closed
        cipher = xts.New(dek, params.IVTweak)
    volume.cipher = cipher
```

## Шаги

- [ ] Добавить `cipher *xts.Cipher` + `hasDEK` в `Volume` (client.go:1382).
- [ ] `OpenVolume` (1219): загрузка DEK + параметров из control plane (A5);
      fail-closed при ошибке.
- [ ] Write path: `writeChunk`/`quorumWrite` (2002/2211) — encrypt перед записью;
      нули → дыра (A6).
- [ ] Read path: `readChunk` (1809) — decrypt после чтения; дыра → нули (A6).
- [ ] `WriteZeroes` (2375): sparse → `fallocate`-дыра (без шифрования);
      non-sparse → нули (без шифрования, A6).
- [ ] RMW для не-выровненных записей (Q7).
- [ ] Writeback (writeback.go): encrypt при записи в кэш, decrypt при чтении.
- [ ] Fail-closed: все пути I/O проверяют `hasDEK`.
- [ ] Интеграционные тесты: round-trip через реальный client (см. 20).

## Критерии приёмки

- Write→Read round-trip: гость пишет plaintext, читает тот же plaintext; в SDS
  (OSD) — только ciphertext (проверить сырые объекты).
- Нули: `WriteZeroes(sparse)` → объект отсутствует (дыра); read → нули; **нулевой
  чанк не зашифрован** (A6).
- RMW: не-выровненная запись (например, 1K в середине 4K-сектора) не повреждает
  соседние 3K (read-modify-write корректен).
- Fail-closed: без DEK `OpenVolume` → ошибка; I/O → ошибка; **никакого plaintext
  в SDS, никакого ciphertext гостю**.
- Tweak: сектор с `offset` шифруется `offset/4096 + iv_tweak` (проверить на границе
  объекта).
- Writeback: кэш хранит ciphertext; read из кэша → decrypt.

## Тесты

- `TestWriteReadRoundTrip`: plaintext → SDS → ciphertext → read → plaintext.
- `TestSDSStoresCiphertext`: сырые объекты в SDS ≠ plaintext (не совпадают).
- `TestZeroNotEncrypted`: нулевой чанк → дыра, не ciphertext (A6).
- `TestRMWPartialSector`: частичная запись 4K-сектора не портит остальные байты.
- `TestFailClosedNoDEK`: без DEK → ошибки, нет plaintext в SDS.
- `TestTweakAtObjectBoundary`: tweak на границе объекта (сектор 0 vs 1023).
- `TestWritebackCiphertext`: кэш хранит ciphertext.

## Риски и открытые вопросы

- **Tweak-коллизия** — критично: tweak должен зависеть только от логической позиции
  в диске (A2). Если нет — EC/rebalance/clone сломают прозрачность (22).
- **RMW-амплификация** — не-выровненные записи удорожают I/O (read+write). Q7
  (4096/4096) минимизирует; проверить, что frontend даёт 4K-выровненные I/O.
- **Writeback + encryption** — кэш должен хранить ciphertext (безопасность);
  проверить, что plaintext не остаётся в кэше.
- **Q14 (online conversion)** — v1 только новые тома; существующие не трогаем.
- **Q9 (buffer pool)** — zero-alloc на hot path; проверить `testing.AllocsPerRun`.
