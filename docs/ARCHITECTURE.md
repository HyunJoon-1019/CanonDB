# CanonDB 아키텍처 — 저장 구조와 복구 설계 요약

이 문서는 **전체 그림**입니다. 바이트 오프셋 하나하나, 체크섬 범위, WAL 프레임
배치, 복구 3단계의 정확한 규약은 [SPECIFICATION.md](SPECIFICATION.md) 에
있습니다. 둘이 어긋나면 그쪽이 맞습니다.

## 1. 엄격한 고정 폭 타입 체계

CanonDB 는 모든 튜플 슬롯을 **고정 스트라이드**로 유지합니다. 큰 객체는
20바이트 `LobRef` 포인터로 밖에 두고, 길이가 애매한 가변 SQL 타입(`VARCHAR`,
`TEXT`, `VARBINARY`, `ANY`)과 암묵적 타입 변환은 허용하지 않습니다.

| SQL 타입 | 저장 크기 | 물리 배치 |
|---|---|---|
| `INT32` | 4 B | 리틀엔디언 `int32_t` |
| `INT64` | 8 B | 리틀엔디언 `int64_t` |
| `UINT64` | 8 B | 리틀엔디언 `uint64_t` |
| `FLOAT64` | 8 B | IEEE-754 `double` |
| `BOOL` | 1 B | `0`(`false`) / `1`(`true`) |
| `TIMESTAMP` | 8 B | UTC 에포크 마이크로초(`int64_t`) |
| `UUID` | 16 B | 128비트 원본 바이너리 |
| `CHAR(N)` | `2 + N` B | `uint16_t len`(`0..N`) + `N` 바이트 본문 (`1 <= N <= 4000`) |
| `CLOB` | 인라인 `20` B (`LobRef`) | 고정 20B 포인터(`first_page_id`, `byte_length`, `crc32`) + 8KB `LobData` 청크 체인(UTF-8) |
| `BLOB` | 인라인 `20` B (`LobRef`) | 고정 20B 포인터(`first_page_id`, `byte_length`, `crc32`) + 8KB `LobData` 청크 체인(원본 바이너리) |

테이블마다 `row_stride` 가 하나로 정해집니다.

```text
row_stride = 24 (MvccHeader) + ceil(column_count / 8) (NULL 비트맵) + sum(col.storage_bytes)
```

---

## 2. 고정 8KB 페이지와 파일 포맷 (`.cdb` + `.cdb.wal`)

- **페이지 0 (`FileHeaderPage`)**: `"CNDB"` 매직, 포맷 버전, `page_size=8192`,
  `page_count`, `catalog_page_id`, `next_txn_id`, 헤더 CRC-32.
- **카탈로그 페이지 (`PageType::Catalog`)**: 직렬화한 `TableEntry` 와
  `IndexMeta` 레코드, CRC-32 로 보호합니다.
- **튜플 데이터 페이지 (`PageType::TupleData`)**:
  - 40바이트 `TuplePageHeader` + 슬롯 점유 비트맵 + `capacity` 개의 고정
    스트라이드 슬롯.
  - 슬롯 `s` 의 주소는 `page_base + 40 + bitmap_bytes + s * row_stride` —
    산술 한 번으로 구합니다. 슬롯 포인터 테이블도, 오버플로우 페이지 체인도
    없습니다.
- **B+Tree 인덱스 페이지 (`PageType::BTreeInternal` / `PageType::BTreeLeaf`)**:
  - 고정 크기 타입 키를 `RID{page_id, slot_idx}` 와 짝지어 둡니다. 그래서
    중복 키도 고유 키도 오버플로우 체인 없이 깔끔한 전순서를 가집니다.

---

## 3. MVCC 스냅샷 격리와 ARIES WAL 복구

모든 튜플 슬롯은 24바이트 `MvccHeader` 로 시작합니다.

- `xmin` (8B): 이 버전을 만든 트랜잭션 ID
- `xmax` (8B): 이 버전을 지우거나 갱신한 트랜잭션 ID (살아 있으면 `0`)
- `prev_page_id` (4B) + `prev_slot_idx` (2B) + `flags` (2B)

스냅샷 가시성 (`TxnManager::IsVisible`):

- 스냅샷 `(self_txn, xmax, active_at_start)` 에서 한 버전이 보이는 조건은
  **`xmin` 이 보이고 `xmax` 는 보이지 않는 것** 입니다.
- 활성 트랜잭션이나 더 나중에 커밋된 `xmax` 가 붙은 행에 `UPDATE` · `DELETE`
  가 겹치면 `ErrorCode::WriteConflict` 입니다 (First-Committer-Wins).

크래시 복구 (`Database::Open` → `RecoverFromWal`):

1. **Analysis**: 커밋된 `txn_id` 와 미커밋 · 중단된 `txn_id` 를 가리고, 찢긴
   쓰기나 CRC 가 깨진 WAL 테일을 잘라냅니다.
2. **Redo**: 물리 레코드(`PageDelta`, `PageZeroFill`, `PageInit`)를 LSN
   순방향으로 다시 적용하고, 논리 레코드(`SlotInsert`,
   `BTreeLeafInsert`/`Delete`)는 멱등 적용기로 다시 적용합니다.
3. **Undo**: 미커밋 레코드를 LSN 역순으로 훑어, `PageDelta` 와 `PageZeroFill`
   은 `old_bytes` 를 되돌리고 논리 레코드는 역연산으로 되돌립니다.
