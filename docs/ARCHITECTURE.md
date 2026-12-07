# CanonDB Architecture & Storage Specification

## 1. Strict Fixed-Width Type System

CanonDB keeps every tuple slot strictly fixed-stride while supporting explicit large objects via 20-byte `LobRef` pointers; ambiguous variable-length SQL types (`VARCHAR`, `TEXT`, `VARBINARY`, `ANY`) and implicit type coercion remain forbidden:

| SQL Type | Storage Size | Physical Layout |
|---|---|---|
| `INT32` | 4 bytes | Little-endian `int32_t` |
| `INT64` | 8 bytes | Little-endian `int64_t` |
| `UINT64` | 8 bytes | Little-endian `uint64_t` |
| `FLOAT64` | 8 bytes | IEEE-754 `double` |
| `BOOL` | 1 byte | `0` (`false`) / `1` (`true`) |
| `TIMESTAMP` | 8 bytes | UTC epoch microseconds (`int64_t`) |
| `UUID` | 16 bytes | Raw 128-bit binary |
| `CHAR(N)` | `2 + N` bytes | `uint16_t len` (`0..N`) + `N`-byte payload (`1 <= N <= 4000`) |
| `CLOB` | `20 bytes` inline (`LobRef`) | 고정 20B 포인터(`first_page_id`, `byte_length`, `crc32`) + 8KB `LobData` 청크 체인(UTF-8) |
| `BLOB` | `20 bytes` inline (`LobRef`) | 고정 20B 포인터(`first_page_id`, `byte_length`, `crc32`) + 8KB `LobData` 청크 체인(Raw Binary) |

Each table has a fixed `row_stride`:
```text
row_stride = 24 (MvccHeader) + ceil(column_count / 8) (NULL bitmap) + sum(col.storage_bytes)
```

---

## 2. Fixed 8KB Page & File Format (`.cdb` + `.wal`)

- **Page 0 (`FileHeaderPage`)**: `"CNDB"` magic, format version, `page_size=8192`, `page_count`, `catalog_page_id`, `next_txn_id`, header CRC-32.
- **Catalog Pages (`PageType::Catalog`)**: CRC-32 protected serialized `TableEntry` + `IndexMeta` records.
- **Tuple Data Pages (`PageType::TupleData`)**:
  - 40-byte `TuplePageHeader` + slot occupancy bitmap + `capacity` fixed-stride slots.
  - Slot `s` address is `page_base + 40 + bitmap_bytes + s * row_stride` (O(1) direct arithmetic, zero slot indirection or overflow page chains).
- **B+Tree Index Pages (`PageType::BTreeInternal` / `PageType::BTreeLeaf`)**:
  - Fixed-size typed keys paired with `RID{page_id, slot_idx}` so duplicate keys and unique keys sort cleanly without overflow chains.

---

## 3. MVCC Snapshot Isolation & ARIES WAL Recovery

Every tuple slot begins with a 24-byte `MvccHeader`:
- `xmin` (8B): creating transaction ID
- `xmax` (8B): deleting/updating transaction ID (`0` if live)
- `prev_page_id` (4B) + `prev_slot_idx` (2B) + `flags` (2B)

Snapshot visibility (`TxnManager::IsVisible`):
- A version is visible to snapshot `(self_txn, xmax, active_at_start)` iff `xmin` is visible and `xmax` is NOT visible.
- Concurrent `UPDATE`/`DELETE` on a row with an active or newer committed `xmax` triggers `ErrorCode::WriteConflict` (First-Committer-Wins).

Crash recovery (`Database::Open` -> `RecoverFromWal`):
1. **Analysis**: Identifies committed vs uncommitted/aborted `txn_id`s and truncates any partial/CRC-corrupted WAL tail.
2. **Redo**: Replays all logged physical records (`PageDelta`, `PageZeroFill`, `PageInit`) forward in LSN order, and re-applies the logical ones (`SlotInsert`, `BTreeLeafInsert`/`Delete`) through idempotent appliers.
3. **Undo**: Walks uncommitted records in reverse LSN order, restoring `old_bytes` for `PageDelta` and `PageZeroFill`, and inverting the logical ones.
