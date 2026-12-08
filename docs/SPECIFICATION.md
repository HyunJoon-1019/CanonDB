# CanonDB 상세 기술 명세 (Storage, Binary Layout & Transaction Specification)

> 대상 버전: **CanonDB v0.2.0** (`FileHeaderPage::kFormatVersion = 3`, `WalManager::kVersion = 4`)  
> 이 문서는 `.cdb` / `.cdb.wal` 바이너리 포맷의 정확한 바이트 오프셋, 체크섬(CRC-32) 검증 범위, 고정 폭 컬럼 인코딩, MVCC 동시성 제어, 원자적 커밋 및 크래시 복구 규약을 정의합니다. 외부 툴(예: **Canon Studio** 페이지·헥스 인스펙터) 연동 시 본 명세를 기준으로 파싱할 수 있습니다.

---

## 1. 공통 바이너리 규약

| 항목 | 규약 |
| :--- | :--- |
| 데이터 파일 | `<db_path>` (권장 확장자 `.cdb`) |
| WAL 파일 | `<db_path>.wal` (예: `app.cdb.wal`) |
| 페이지 크기 (`kPageSize`) | **8,192 bytes** (8 KB 고정). 데이터 파일 크기는 항상 `8,192`의 정수배여야 함 |
| 무효 페이지 ID (`kInvalidPageId`) | `0xFFFFFFFF` (`uint32_t`) |
| 무효 트랜잭션 ID (`kInvalidTxnId`) | `0` (`uint64_t`) |
| 엔디언 (Endianness) | 모든 정수(`uint16/32/64`, `int32/64`) 및 `FLOAT64`(IEEE-754 `double` 비트열)은 **Little-Endian**. 단, `UUID` 16바이트는 표준 바이트 순서 유지 |
| 체크섬 알고리즘 | IEEE 802.3 CRC-32 (`kPolynomial = 0xEDB88320`, 초기값 `0`, 입출력 반전 XOR `0xFFFFFFFF`) |

---

## 2. 데이터 파일(`.cdb`) 페이지 타입 및 구조

모든 페이지는 `page_id * 8192` 오프셋에서 시작하며, Page 0을 제외한 각 페이지는 첫 바이트(`+0`)에 `PageType`을 가집니다.

```text
PageType (uint8_t):
  0 = Invalid
  1 = FileHeader     (Page 0 고정)
  2 = Catalog        (스키마·인덱스 카탈로그 체인)
  3 = TupleData      (고정 스트라이드 MVCC 튜플 슬롯 페이지)
  4 = BTreeInternal  (B+Tree 내부 라우팅 노드)
  5 = BTreeLeaf      (B+Tree 리프 노드)
  6 = Free           (프리 리스트 반환 페이지: +0=6, +4..7=next_free_page_id)
  7 = LobData        (CLOB / BLOB 대용량 오버플로우 청크 체인)
```

### 2.1 Page 0: `FileHeaderPage`

C++ 구조체 자연 정렬(8바이트 정렬) 기준 **`sizeof(FileHeaderPage) == 56 bytes`**(필드 52B + 구조체 말미 패딩 4B)이며, Page 0의 `+56 .. +8191` 구간은 `0x00`으로 패딩됩니다.

| 오프셋 | 크기 | 필드명 | 타입 | 설명 |
| :--- | :--- | :--- | :--- | :--- |
| `+0` | 4B | `magic` | `char[4]` | `'C','N','D','B'` (`"CNDB"`) |
| `+4` | 4B | `version` | `uint32_t` | 포맷 버전 (`3`; §3.3 의 데이터 페이지 체크섬이 들어간 버전). **`2` 도 읽습니다** — 페이지 배치가 같고 체크섬만 없으므로 검사를 켜지 않고 엽니다. `1` 은 `CHAR` 길이 접두가 1B 여서 전용 버전 오류로 거부합니다 |
| `+8` | 4B | `page_size` | `uint32_t` | `8192` |
| `+12` | 4B | `page_count` | `uint32_t` | `.cdb` 파일의 총 페이지 수 (초기값 `1`) |
| `+16` | 4B | `catalog_page_id` | `uint32_t` | 첫 번째 Catalog 페이지 ID (없으면 `0xFFFFFFFF`) |
| `+20` | 4B | `next_table_id` | `uint32_t` | 다음에 할당될 `table_id` (초기값 `1`) |
| `+24` | 4B | `next_index_id` | `uint32_t` | 다음에 할당될 `index_id` (초기값 `1`) |
| `+28` | 4B | `free_page_head` | `uint32_t` | 단방향 `PageType::Free` 프리 리스트 헤드 (`0xFFFFFFFF`면 비어 있음) |
| `+32` | 8B | `next_txn_id` | `uint64_t` | 단조 증가 트랜잭션 ID 시퀀스 (초기값 `1`) |
| `+40` | 8B | `checkpoint_lsn` | `uint64_t` | 마지막 체크포인트 LSN (초기값 `0`) |
| `+48` | 4B | `crc32` | `uint32_t` | 헤더 체크섬 |
| `+52` | 4B | `(struct padding)` | `uint8_t[4]` | 자연 정렬 패딩 (`0x00`) |
| `+56` | 8,136B | `(zero fill)` | — | Page 0 잔여 공간 (`0x00`) |

- **체크섬 덮는 범위 (`FileHeaderPage::crc32`)**:
  `crc32` 필드(`+48..+51`)를 `0x00000000`으로 치환한 상태에서 `FileHeaderPage` 전체(`+0 .. +sizeof(FileHeaderPage)-1`, 즉 **56바이트**)를 대상으로 계산합니다. Page 0의 `+56..+8191` 영역은 체크섬 범위에 포함되지 않습니다.

---

### 2.2 `Catalog` 페이지 (`PageType = 2`)

카탈로그(`TableEntry` 및 `IndexMeta` 직렬화 바이트열 `blob`)는 단일 페이지 최대 `8,172 bytes` 청크 단위로 분할되어 단방향 연결 리스트를 이룹니다.

#### `CatalogPageHeader` (20 bytes)

| 오프셋 | 크기 | 필드명 | 타입 | 설명 |
| :--- | :--- | :--- | :--- | :--- |
| `+0` | 1B | `page_type` | `uint8_t` | `2` (`PageType::Catalog`) |
| `+1` | 3B | `reserved0` | `uint8_t[3]` | `0` |
| `+4` | 4B | `next_page_id` | `uint32_t` | 다음 카탈로그 페이지 ID (끝이면 `0xFFFFFFFF`) |
| `+8` | 4B | `chunk_bytes` | `uint32_t` | 이 페이지에 기록된 청크 길이 (읽을 때 `<= 8172`, 새로 적을 때 `<= 8168`) |
| `+12` | 4B | `total_bytes` | `uint32_t` | 전체 카탈로그 `blob` 총 바이트 길이 |
| `+16` | 4B | `crc32` | `uint32_t` | 청크 페이로드 CRC-32 |
| `+20` | `chunk_bytes` | `chunk_payload` | `uint8_t[]` | 카탈로그 직렬화 데이터 |
| `+8188` | 4B | `page_checksum` | `uint32_t` | 포맷 버전 `4` 부터의 **전체 페이지** CRC-32 (§3.2). 버전 3 이하에서는 청크 영역의 일부입니다 |

- **체크섬 덮는 범위 (`CatalogPageHeader::crc32`)**:
  오프셋 `+20`부터 `+20 + chunk_bytes - 1`까지의 **청크 페이로드(`chunk_bytes` bytes)** 만 검증합니다. **헤더 20바이트는 이 CRC 가 덮지 않습니다.**

  > **정정.** 이 자리에 전에 "헤더 자체는 `page_type == 2` 및 범위 체크와 **WAL 프레임 CRC 로 보호됩니다**" 라고 적어 두었습니다. **틀렸습니다.** WAL 프레임 CRC 는 "내가 적어 둔 기록이 온전한가" 만 말해 주고, 그 기록을 적용받은 **디스크의 페이지** 가 온전한지는 말해 주지 않습니다 — §3.2 의 페이지 체크섬 절이 바로 그 구분을 적어 둔 자리인데, 여기서는 그 구분을 놓친 채 적혀 있었습니다. 실제로 `next_page_id` 를 디스크에서 고치면 조각 CRC 도 범위 체크도 통과했습니다. 포맷 버전 `4` 의 전체 페이지 체크섬이 이 자리를 덮습니다.

- **체인 길이 검증 (`total_bytes`)**: 체인을 다 훑은 뒤 모은 블롭의 길이가 **첫 장의 `total_bytes` 와 같아야** 합니다. 다르면 `CorruptedData` 로 거부합니다. 이 값을 읽어 두고 쓰지 않고 있어서, 체인이 중간에서 끊기거나 한 장을 건너뛰어도 모은 블롭이 레코드 경계에서 딱 끝나기만 하면 **짧은 카탈로그를 그대로 받아들였습니다** — 표가 조용히 사라지는 모양입니다.
- **직렬화 `blob` 포맷**:
  `next_table_id(4)` + `next_index_id(4)` + `table_count(4)` -> 각 테이블(`table_id(4)`, `first_page_id(4)`, `last_page_id(4)`, `name(len2 + bytes)`, `col_count(2)` -> 각 컬럼 `name(len2 + bytes)`, `type(1)`, `flags(1: bit0=NOT NULL, bit1=PK, bit2=UNIQUE)`, `char_len(2)`) -> `index_count(4)` -> 각 인덱스(`index_id(4)`, `table_id(4)`, `col_idx(2)`, `key_type(1)`, `is_unique(1)`, `key_bytes(2)`, `root_page_id(4)`, `name(len2 + bytes)`).

  위 필수 구역 뒤에 **선택 구역**이 이어집니다. 각 구역은 담을 내용이 하나도 없으면 아예 기록되지 않으므로, 선택 구역이 전부 빠진 블롭도 정상입니다.

#### 카탈로그 `blob` 선택 구역

각 구역의 머리는 `marker(4)` + `count(4)` 이고, 그 뒤에 `count` 개의 항목이 이어집니다.

| 마커 | `uint32_t` 상수 | 디스크 바이트 | 항목 하나의 배치 |
| :--- | :--- | :--- | :--- |
| `CMPX` | `0x434D5058` | `58 50 4D 43` | `index_id(4)`, `n_cols(2)`, `col_idx(2)` × `n_cols` |
| `FKEY` | `0x464B4559` | `59 45 4B 46` | `table_id(4)`, `col_idx(2)`, `ref_table_id(4)`, `ref_col_idx(2)`, `name(len2 + bytes)`, `ref_table_name(len2 + bytes)`, `ref_col_name(len2 + bytes)` |
| `FKOD` | `0x464B4F44` | `44 4F 4B 46` | `table_id(4)`, `fk_idx(2)`, `on_delete(1)` |
| `CDEF` | `0x43444546` | `46 45 44 43` | `table_id(4)`, `col_idx(2)`, `expr_sql(len2 + bytes)` |
| `CHKC` | `0x43484B43` | `43 4B 48 43` | `table_id(4)`, `name(len2 + bytes)`, `expr_sql(len2 + bytes)` |
| `VIEW` | `0x56494557` | `57 45 49 56` | `name(len2 + bytes)`, `select_sql(len2 + bytes)` |
| `TSTA` | `0x54535441` | `41 54 53 54` | `table_id(4)`, `row_count(8)` |
| `ISTA` | `0x49535441` | `41 54 53 49` | `index_id(4)`, `entry_count(8)`, `ndv(8)`, `null_count(8)` |

- **마커는 `uint32_t` 리틀엔디언으로 기록됩니다.** 표의 네 글자 표기는 그 상수를 빅엔디언으로 읽었을 때의 ASCII 이고, 실제 디스크 바이트는 뒤집혀 있습니다. 헥스 덤프에서 `FKEY` 구역은 `YEKF` 로 보입니다. 덤프를 직접 읽을 때 걸리기 쉬운 지점입니다.
- **`CMPX`** 는 컬럼이 2개 이상인 복합 인덱스만 담습니다. 단일 컬럼 인덱스는 필수 구역의 `col_idx` 로 충분하므로 여기에 나타나지 않습니다. 복합 인덱스의 키 파트 타입은 이 구역의 `col_idx` 로 테이블 스키마를 되짚어 복원합니다.
- **`FKOD`** 는 `on_delete` 가 기본값(`0 = RESTRICT`)이 **아닌** 외래 키만 담습니다(`1 = CASCADE`, `2 = SET NULL`). `FKEY` 구역에 있지만 `FKOD` 에 없는 외래 키는 `RESTRICT` 입니다. `fk_idx` 는 해당 테이블의 `FKEY` 등장 순서를 가리키는 인덱스입니다.
- **`CDEF`** 는 `DEFAULT` 식이 비어 있지 않은 컬럼만 담습니다.
- **`TSTA` · `ISTA`** 는 `ANALYZE` 나 `VACUUM` 이 거둬서 `stats.valid` 가 켜진 표·인덱스만 담습니다. 한 번도 거둔 적 없는 데이터베이스에는 나타나지 않으므로, 그런 파일은 이 구역이 없던 때와 바이트까지 같습니다. 담는 값은 계획기를 돕는 **어림값** 이라 오래되어도 질의의 답을 바꾸지 않습니다. 그러나 **`ndv > entry_count`** 와 **`entry_count > 0` 인데 `ndv == 0`** 은 어떤 시점에도 성립할 수 없는 조합이라 직렬화 오류로 봅니다. 표나 인덱스를 떨구면 그 통계도 같이 없어지므로, 카탈로그가 정의하지 않는 번호의 통계가 남아 있으면 그것만으로 오류입니다.

#### 선택 구역을 읽는 규칙과 그 함정

리더는 **현재 위치에서** 4바이트를 엿보아(peek) 마커가 일치할 때만 그 구역을 소비하고, 일치하지 않으면 그 구역이 없는 것으로 보고 다음 구역을 같은 방식으로 시도합니다. 구역을 이름으로 찾아가는 것이 아니라 **위에 적힌 순서 그대로** 훑기 때문에, 순서 자체가 포맷의 일부입니다.

- **새 구역은 반드시 맨 뒤에 붙여야 합니다.** 중간에 끼우면, 그 마커를 모르는 리더가 거기서 멈추고 **그 뒤의 모든 구역을 조용히 버립니다.** 예를 들어 `FKEY` 와 `FKOD` 사이에 새 구역을 넣으면, 구버전 리더는 `ON DELETE` 규칙과 `DEFAULT` 식과 `CHECK` 제약과 `VIEW` 정의를 전부 잃은 채로 데이터베이스를 엽니다. 오류는 나지 않습니다.
- `Catalog::Load` 는 파싱을 마친 뒤 **남은 바이트를 검사하지 않습니다.** 그래서 위와 같은 상황이 조용히 지나갑니다. 반면 독립 검증기(`tools/verify_format.py`)는 블롭을 끝까지 소비했는지 확인하고 남으면 실패하므로, 이 지점에서는 검증기가 엔진보다 엄격합니다. 포맷에 구역을 더하고 검증기를 고치지 않으면 `CanonFormatVerifierPythonTest` 가 먼저 멈춥니다 — 그게 이 검증기를 두는 이유입니다.
  - **복합 인덱스 확장 섹션 (`"CMPX"`, 선택적)**: 복합 인덱스가 1개 이상 존재할 때만 `blob` 말미에 `0x434D5058(4 LE)` + `comp_count(4)` + `[index_id(4), col_count(2), col_idx_0(2), ...]` 가 추가됩니다(단일 컬럼 DB는 바이트 동일성 유지). 복합 인덱스 키(`key_bytes <= 256`)는 선언 순서대로 각 컬럼의 `storage_bytes` 를 패딩 없이 이어붙여 구성합니다.

---

### 2.3 `TupleData` 페이지 (`PageType = 3`) & 레코드 구조

가변 슬롯 포인터 테이블(Line Pointer Array) 없이 **고정 스트라이드(`row_stride`) 직접 산술 오프셋** 방식을 사용합니다.

#### `TuplePageHeader` (40 bytes)

| 오프셋 | 크기 | 필드명 | 타입 | 설명 |
| :--- | :--- | :--- | :--- | :--- |
| `+0` | 1B | `page_type` | `uint8_t` | `3` (`PageType::TupleData`) |
| `+1` | 3B | `reserved0` | `uint8_t[3]` | `0` |
| `+4` | 4B | `table_id` | `uint32_t` | 소유 테이블 ID |
| `+8` | 8B | `page_lsn` | `uint64_t` | **예약 필드. 항상 `0` 입니다** — 직렬화·역직렬화는 되지만 값이 쓰이지도, 읽혀 판단에 쓰이지도 않습니다. 이 형식의 복구는 페이지 LSN 없이 성립합니다(§5.3). 자리만 잡아 둔 것이므로, 뒷날 페이지 LSN 이 필요해지면 **포맷을 넓히지 않고** 쓸 수 있습니다 |
| `+16` | 4B | `page_id` | `uint32_t` | 자기 페이지 ID |
| `+20` | 4B | `next_page_id` | `uint32_t` | 테이블 내 다음 데이터 페이지 (`0xFFFFFFFF` = 끝) |
| `+24` | 4B | `prev_page_id` | `uint32_t` | 테이블 내 이전 데이터 페이지 (`0xFFFFFFFF` = 처음) |
| `+28` | 2B | `row_stride` | `uint16_t` | 테이블 1행 고정 바이트 크기 |
| `+30` | 2B | `capacity` | `uint16_t` | 페이지당 최대 수용 슬롯 수 |
| `+32` | 2B | `alive_count` | `uint16_t` | 현재 점유(`occupied`) 슬롯 수 |
| `+34` | 2B | `bitmap_bytes` | `uint16_t` | `ceil(capacity / 8)` |
| `+36` | 4B | `reserved1` | `uint32_t` | **페이지 체크섬** (§3.3). 디스크에서는 이 페이지의 CRC-32, 메모리에서는 항상 `0`. 포맷 버전 `2` 파일에서는 항상 `0` |

#### 페이지 내부 구획 및 슬롯 수 용량 계산

```text
+0                  +40                 +40 + bitmap_bytes                        8192
| TuplePageHeader   | Occupancy Bitmap  | Slot 0 | Slot 1 | ... | Slot (cap-1) | Pad |
|    (40 bytes)     |  (bitmap_bytes)   | <---------- cap * row_stride -------->     |
```

- 슬롯 점유 비트맵: 슬롯 `s` 점유 비트는 `page[40 + (s >> 3)] & (1 << (s & 7))`
- 슬롯 `s` 주소: `40 + bitmap_bytes + s * row_stride`
- 페이지 수용량 불변식: `bitmap_bytes + capacity * row_stride <= 8,152` (단일 튜플 최대 `row_stride <= 8,151 bytes`, 초과 시 페이지 할당 거부).
- `alive_count` 불변식: `alive_count == popcount(점유 비트맵)` 이 **모든 시점에** 성립합니다.
- **빈 슬롯 불변식**: 점유 비트가 `0`인 슬롯의 본문 `row_stride` 바이트는 전부 `0x00` 입니다. 페이지는 0-초기화로 시작하고, 삽입은 점유 비트가 `0`인 슬롯만 고르며, `VACUUM` 이 슬롯을 회수할 때와 미커밋 삽입을 되돌릴 때 본문을 `0x00` 으로 되돌립니다. 이 불변식이 있어서 삽입 로그가 변경 전 이미지를 싣지 않고도 되돌릴 수 있습니다(§3.2 `SlotInsert`). 외부 파서는 점유 비트가 `0`인 슬롯의 내용을 해석하지 않습니다 — `MvccHeader` 도 `LobRef` 도 유효하지 않습니다.

#### 단일 레코드(`row_stride` bytes) 구조

```text
row_stride = 24 (MvccHeader) + null_bitmap_bytes + payload_bytes
  - null_bitmap_bytes = ceil(column_count / 8)
  - payload_bytes     = sum(col.storage_bytes)
```

1. **`MvccHeader` (24 bytes, 오프셋 `+0 .. +23`)**:
   - `+0..7` (8B): `xmin` (`uint64_t`) — 생성 트랜잭션 ID
   - `+8..15` (8B): `xmax` (`uint64_t`) — 삭제 또는 구버전 만료 트랜잭션 ID (유효 행은 `0`)
   - `+16..19` (4B): `prev_page_id` (`uint32_t`) — `UPDATE` 시 이전 버전 페이지 ID (`0xFFFFFFFF` = 없음)
   - `+20..21` (2B): `prev_slot_idx` (`uint16_t`) — `UPDATE` 시 이전 버전 슬롯 인덱스
   - `+22..23` (2B): `flags` (`uint16_t`, 예약 `0`)
2. **NULL Bitmap (`+24 .. +24 + null_bitmap_bytes - 1`)**:
   - 컬럼 `i`의 NULL 비트는 `null_bmap[i >> 3] & (1 << (i & 7))` (`1` = `NULL`, `0` = non-NULL).
   - `NULL`인 경우 해당 컬럼의 payload 슬롯은 `0x00`으로 채워집니다.
3. **Column Payload (`payload_bytes` bytes)**:
   - 스키마 정의 순서대로 패딩 없이 밀집 배치되며, 각 컬럼의 `byte_offset`은 **Column Payload 시작점 기준 0-based 오프셋**으로 고정됩니다 (`레코드 슬롯 내 오프셋 = 24 + null_bitmap_bytes + col.byte_offset`).

---

### 2.4 B+Tree 인덱스 페이지 (`PageType = 4, 5`)

모든 B+Tree 노드는 **8,192 bytes** 페이지를 사용하며 **24바이트 고정 헤더**로 시작합니다.

#### `BTreeNodeHeader` (24 bytes)

| 오프셋 | 크기 | 필드명 | 타입 | 설명 |
| :--- | :--- | :--- | :--- | :--- |
| `+0` | 1B | `page_type` | `uint8_t` | `4` (`BTreeInternal`) 또는 `5` (`BTreeLeaf`) |
| `+1` | 1B | `is_leaf` | `uint8_t` | `1` (Leaf) / `0` (Internal) |
| `+2` | 2B | `key_size` | `uint16_t` | 인덱스 컬럼 `storage_bytes` |
| `+4` | 2B | `key_count` | `uint16_t` | 현재 저장된 엔트리 수 |
| `+6` | 2B | `max_keys` | `uint16_t` | 노드당 최대 엔트리 수 |
| `+8` | 4B | `next_leaf` | `uint32_t` | Leaf: 우측 형제 리프 페이지 ID (없으면 `0xFFFFFFFF`) |
| `+12` | 4B | `child0` | `uint32_t` | Internal: 첫 번째 구분 키보다 작은 서브트리의 왼쪽 자식 페이지 ID |
| `+16` | 8B | `reserved` | `uint64_t` | 앞 4바이트(`+16..19`)가 **페이지 체크섬** (§3.3) — 디스크에서는 CRC-32, 메모리에서는 `0`. 뒤 4바이트(`+20..23`)는 `0` |

- **Leaf 엔트리 (`key_size + 6` bytes, 오프셋 `24 + idx * (key_size + 6)`)**:
  `[encoded_key (key_size B)] + [rid.page_id (4B LE)] + [rid.slot_idx (2B LE)]`
  `max_keys = (8192 - 24) / (key_size + 6)`
- **Internal 엔트리 (`key_size + 10` bytes, 오프셋 `24 + idx * (key_size + 10)`)**:
  `[encoded_key (key_size B)] + [tie_rid.page_id (4B LE)] + [tie_rid.slot_idx (2B LE)] + [right_child (4B LE)]`
  `max_keys = (8192 - 24) / (key_size + 10)`
- **`key_count` 를 넘는 영역은 내용이 정해지지 않습니다**: 노드에서 유효한 엔트리는 `idx < key_count` 뿐이고, 그 뒤 `max_keys` 까지의 바이트는 `0x00` 일 수도 있고 예전 엔트리의 잔해가 남아 있을 수도 있습니다. §2.3 `TupleData` 의 빈 슬롯 불변식과 달리 **B+Tree 노드에는 0 으로 채워야 하는 규칙이 없습니다** — 예를 들어 엔트리를 지우면 뒤쪽이 한 칸 당겨지면서 마지막 칸에 복사본이 남습니다. 그래서 외부 파서는 **`key_count` 뒤를 읽지 않아야 하며**, 거기 있는 바이트가 유효한 엔트리처럼 보여도 트리의 일부가 아닙니다.
  - 다만 **노드가 갈라질 때는 비워지는 구간을 `0x00` 으로 되돌립니다**. 되돌리기(Undo)가 `key_count` 를 다시 늘릴 때 그 슬롯들이 되살아나므로, 그 구간의 변경 전 이미지가 로그에 있어야 하기 때문입니다. 그 자리에 쓰는 레코드가 §3.2 의 `PageZeroFill` 입니다 — 전 이미지만 싣고 후 이미지는 "전부 `0x00`" 이라는 뜻으로 생략합니다.
- **복합 키 순서 (`(key, RID)`)**:
  중복 키(Non-Unique 인덱스 또는 MVCC 다중 버전)도 오버플로우 체인 없이 `CompareEncodedKeys` 1차 비교 + `(rid.page_id, rid.slot_idx)` 2차 tie-break로 엄격한 전순서를 유지합니다.
  `CompareEncodedKeys`는 단순 `memcmp`가 아니라 컬럼 타입별 값 순서를 사용합니다 (`INT32`/`INT64`/`TIMESTAMP` 부호 있는 수치 비교, `UINT64` 부호 없는 수치 비교, `FLOAT64` IEEE-754 실수 비교, `BOOL` `0 < 1`, `UUID` 16B `memcmp`, `CHAR(N)` UTF-8 페이로드 길이 접두 디코딩 후 바이트 사전식 비교 + 동일 접두 시 짧은 길이 우선).

---

### 2.5 `LobData` 페이지 (`PageType = 7`) & 인라인 `LobRef` (`20 bytes`)

대용량 UTF-8 텍스트(`CLOB`)와 순수 바이너리(`BLOB`)를 수용하면서도 `TupleData`의 고정 `row_stride` 아키텍처를 유지하기 위해 **고정 20B 인라인 포인터 + 연결 8KB 청크 페이지** 구조를 사용합니다.

#### 인라인 `LobRef` (20 bytes, 튜플 페이로드 내 고정 배치)

| 오프셋 | 크기 | 필드명 | 설명 |
| :--- | :--- | :--- | :--- |
| `+0` | 4B | `first_page_id` | 첫 번째 `LobData` 페이지 ID (`byte_length == 0` 또는 회수 완료 시 `0xFFFFFFFF`, 추가 페이지 할당 없음) |
| `+4` | 8B | `byte_length` | 전체 LOB 객체의 정확한 바이트 크기 (`uint64_t` LE, 회수 시 이전 크기 보존 가능) |
| `+12` | 4B | `crc32` | 전체 LOB 바이트 스트림의 IEEE CRC-32 (회수 시 이전 CRC 보존 가능) |
| `+16` | 4B | `flags` | 비트 플래그: `0` = 정상 활성/미회수, 비트 `0` (`kLobFlagReclaimed = 1`) = 회수됨(죽은 MVCC 버전의 `LobData` 체인이 이미 프리 리스트로 반환됨; `first_page_id == 0xFFFFFFFF`) |

#### `LobPageHeader` (20 bytes) + 청크 페이로드 (`<= 8,172 bytes`)

| 오프셋 | 크기 | 필드명 | 설명 |
| :--- | :--- | :--- | :--- |
| `+0` | 1B | `page_type` | `7` (`PageType::LobData`) |
| `+1` | 1B | `lob_kind` | `9` (`CLOB`) 또는 `10` (`BLOB`) |
| `+2` | 2B | `flags` | `0` |
| `+4` | 4B | `next_page_id` | 다음 청크 페이지 ID (끝이면 `0xFFFFFFFF`) |
| `+8` | 4B | `chunk_bytes` | 현재 페이지 페이로드 길이 (`<= 8172`) |
| `+12` | 4B | `chunk_crc32` | 현 청크 페이로드(`+20 .. +20+chunk_bytes-1`) CRC-32 |
| `+16` | 4B | `reserved` | `0` |

- **무결성 검증 & 회수**: 읽기(`TupleHeap::ReadLob`) 시 모든 청크의 `chunk_crc32`, 순환 참조 여부, 전체 길이(`== LobRef::byte_length`), 전체 스트림 `LobRef::crc32`를 검증합니다. 모든 `LobData` 페이지 초기 쓰기는 `WalRecordType::PageInit`(`6`)으로 `old_bytes` 생략 기록되어 WAL 증폭 없이 1배수로 로깅되며, `ROLLBACK`·크래시 복구 Undo·스냅샷 안전 `UPDATE`/`DELETE` 커밋 및 `DROP TABLE`/`Checkpoint` 시 `free_page_head` 프리 리스트로 즉시 회수되어 재사용됩니다. 죽은 MVCC 버전(`xmax != 0`)에서 LOB가 회수된 경우 `LobRef`는 `first_page_id = 0xFFFFFFFF`, `flags |= 1`(`kLobFlagReclaimed`)로 표식되며, 크래시 복구(`RecoverFromWal`)에서도 이미 회수/재사용된 페이지를 가리키는 죽은 버전의 `LobRef`에 동일 표식을 정규화해 외부 파서가 손상으로 오판하지 않도록 합니다. (`FreePage` 타입 `7` WAL 레코드는 `VACUUM`/테이블 회수 등 트랜잭션/유지보수 경로에서 페이지 반환 시 기록되며, 즉시 프리 리스트 반환과 함께 `RecoverFromWal`에서 도달 가능성 검사로 최종 정합됩니다.)

---

## 3. WAL 파일(`.cdb.wal`) 포맷 & 체크섬 범위

### 3.1 WAL 파일 헤더 (`16 bytes`)

| 오프셋 | 크기 | 필드명 | 값 / 설명 |
| :--- | :--- | :--- | :--- |
| `+0` | 4B | `magic` | `'C','N','W','L'` (`"CNWL"`) |
| `+4` | 4B | `version` | `1` (`uint32_t` LE) |
| `+8` | 8B | `reserved` | `0` (`uint64_t` LE) |

### 3.2 WAL 레코드 프레임 (`8 + payload_len` bytes)

```text
|<-------- Frame Header (8B) -------->|<--------------------- Payload (payload_len B) ---------------------->|
| payload_len (4B) |   crc32 (4B)    | type_flags(1) | [lsn(8)] | [txn_id(8)] | page_id(4) | offset(2) | data_len(2) | [old[len]] | [new[len]] |
                                      ^                                                                                              ^
                                      |<------------------------------------- CRC-32 계산 범위 -------------------------------------->|
```

- **`type_flags` (1B)** — 레코드 타입과 두 개의 생략 비트:
  - 비트 `0..5`: `type` (`WalRecordType`, `1..11`). 타입 코드는 `0..63` 범위만 쓸 수 있습니다.
  - 비트 `6` (`0x40`, `LSN_IMPLIED`): `lsn` 필드를 싣지 않았다는 표시. 이 레코드의 `lsn` 은 **바로 앞 프레임의 `lsn + 1`** 입니다.
  - 비트 `7` (`0x80`, `TXN_IMPLIED`): `txn_id` 필드를 싣지 않았다는 표시. 이 레코드의 `txn_id` 는 **바로 앞 프레임의 `txn_id` 와 같습니다**.

  기록기는 프레임 하나를 붙일 때 `lsn` 을 하나만 소비하므로 잇따른 두 프레임의 `lsn` 은 보통 `1` 씩 오르고(복구 뒤 같은 파일에 이어 붙이는 자리에서는 한 번 건너뛸 수 있습니다), 한 트랜잭션이 연달아 쓰는 동안 `txn_id` 는 바뀌지 않습니다. 그래서 이 두 필드 `16` 바이트는 대부분의 레코드에서 앞 프레임으로부터 그대로 따라옵니다. 적재처럼 레코드가 많은 작업 부하에서는 이 `16` 바이트가 레코드 내용보다 클 때도 있습니다 — `BTreeLeafInsert` 는 실어야 하는 것이 `8` 바이트 키와 `6` 바이트 RID 뿐입니다.

  - **파일의 첫 프레임은 두 비트가 모두 `0`** 이어야 합니다 — 앞 프레임이 없으므로 따라올 값이 없습니다.
  - **`BeginTxn` / `CommitTxn` / `AbortTxn` / `Checkpoint` 는 비트 `7` 이 반드시 `0`** 입니다(`txn_id` 를 명시). 프레임 하나가 깨졌을 때 그 뒤의 멀쩡한 프레임들을 훑어 "조용히 롤백될 위험이 있는 커밋된 트랜잭션" 을 보고하는 진단 경로가 있는데(§5.2), 그 경로는 깨진 자리 뒤에서 따라올 값을 모르기 때문입니다. 데이터 레코드는 깨진 자리 뒤에서는 어차피 쓸 수 없으므로 이 제약이 없습니다.
  - **기록하는 쪽은 생략할 수 있으면 반드시 생략해야 합니다.** 비트 `6` 이 `0` 이면 그 레코드의 `lsn` 은 앞 프레임의 `lsn + 1` 이 **아니어야** 하고, 데이터 레코드에서 비트 `7` 이 `0` 이면 `txn_id` 가 앞 프레임의 것과 **달라야** 합니다. 지키지 않은 기록은 형식 위반이고, `tools/verify_format.py` 가 앞뒤 두 프레임만 보고 잡아냅니다.
- **메타 필드 크기 `meta_len`** — 생략 비트에 따라 `9` / `17` / `25` 바이트:

  ```text
  meta_len = 1 + (LSN_IMPLIED ? 0 : 8) + (TXN_IMPLIED ? 0 : 8) + 4 + 2 + 2
  ```

  두 비트가 모두 서면 `9`, 하나만 서면 `17`, 둘 다 안 서면 `25` 입니다. 아래 길이 공식의 `meta_len` 은 그 프레임의 `type_flags` 에서 계산한 값입니다.
  - `PageDelta`: `payload_len = meta_len + 2 * data_len` (범위: `9 <= payload_len <= 16,409`)
  - `PageZeroFill`: `payload_len = meta_len + data_len` (`new_bytes` 생략 — 구간 전부가 `0x00` 이 된다는 뜻, `offset + data_len <= 8192`, `data_len >= 1`)
  - `PageInit`: `payload_len = meta_len + data_len` (`old_bytes` 생략, `offset = 0` 미사용, `0 <= data_len <= 8192`)
  - `PageImage`: `payload_len = meta_len + data_len` (`PageInit` 과 배치가 같습니다 — `old_bytes` 생략, `offset = 0` 미사용, `0 <= data_len <= 8192`, 뒤쪽 `0x00` 최대한 잘라냄)
  - `BTreeLeafInsert` / `BTreeLeafDelete`: `payload_len = meta_len + data_len` (`old_bytes` 생략, `offset = 0` 미사용)
  - `SlotInsert`: `payload_len = meta_len + data_len` (`old_bytes` 생략, `data_len = row_stride`, `offset` = 슬롯 인덱스)
  - `BeginTxn` / `CommitTxn` / `AbortTxn` / `Checkpoint` / `FreePage`: `data_len = 0` (`payload_len = meta_len`)
  - `type` (`WalRecordType`): `1 = BeginTxn`, `2 = CommitTxn`, `3 = AbortTxn`, `4 = PageDelta`, `5 = Checkpoint`, `6 = PageInit`, `7 = FreePage`, `8 = BTreeLeafInsert`, `9 = BTreeLeafDelete`, `10 = SlotInsert`, `11 = PageZeroFill`, `12 = PageImage`
  - `BeginTxn` / `CommitTxn` / `AbortTxn` / `Checkpoint`: `page_id = 0xFFFFFFFF`, `offset = 0`, `data_len = 0`
- **WAL 버전 `1` · `2` · `3` 과의 관계** — `WalManager::kVersion` 이 `4` 입니다. 버전 `1` 의 페이로드는 생략 비트가 없는 고정 `25` 바이트 메타이고 필드 순서가 `lsn(8) | txn_id(8) | type(1) | page_id(4) | offset(2) | data_len(2)` 였습니다. 읽는 쪽은 헤더의 버전을 보고 두 배치를 모두 받아들여야 합니다 — 버전 `1` 로 적힌 WAL 은 구버전에서 크래시한 뒤 남은 파일일 수 있고, 그것을 거절하면 복구할 수 있는 데이터를 버리는 것이 됩니다. 버전 `2` 는 프레임 배치가 지금과 **똑같고** `PageZeroFill`(`11`) 과 `PageImage`(`12`) 가 없고, 버전 `3` 은 `PageImage` 만 없습니다 — 그래서 올릴 때마다 버전을 올렸습니다. 올리지 않으면 구버전이 새 레코드를 길이 공식까지 멀쩡하게 읽어 놓고 종류를 몰라 **조용히 건너뜁니다**: `PageZeroFill` 을 건너뛰면 비워야 할 구간이 남고, `PageImage` 를 건너뛰면 반만 쓰인 페이지가 고쳐지지 않은 채 열립니다 — 그 레코드가 있는 이유 전부입니다. 쓰는 쪽은 버전 `4` 만 적습니다.
  - `PageDelta`: 변경 전 이미지 `old_bytes[data_len]`과 변경 후 이미지 `new_bytes[data_len]`을 모두 포함해 단일 레코드로 Redo와 Undo를 모두 지원 (`offset + data_len <= 8192`).
  - `PageInit`: 방금 할당된 0-초기화 페이지의 내용만(`old_bytes` 없이) 기록해 2배 WAL 증폭을 제거하며, Undo 시 페이지를 `Free` 리스트로 반환합니다. 페이로드는 **페이지의 앞 `data_len` 바이트**이고, `data_len` 이후 `8192 - data_len` 바이트는 모두 `0x00` 이라는 뜻입니다 — 적용기는 8KB 버퍼를 `0x00` 으로 채운 뒤 앞 `data_len` 바이트만 올립니다. 기록하는 쪽은 **뒤쪽 `0x00` 을 최대한 잘라야** 합니다: `data_len > 0` 이면 `new_bytes[data_len - 1] != 0x00` 이고, `data_len == 0` 은 페이지 전체가 `0x00` 이라는 뜻입니다.
  - `PageImage`: **체크포인트 구간 안에서 그 페이지를 처음 수정하기 직전의 페이지 전체 이미지** 입니다(§3.3). 배치 규약은 `PageInit` 과 같습니다 — 이미지를 한 번만 싣고(`old_bytes` 없음), `offset` 은 쓰지 않고, 뒤쪽 `0x00` 을 최대한 잘라냅니다. 다른 것은 **뜻** 뿐입니다: `PageInit` 은 "이 페이지를 새로 만든다", `PageImage` 는 "이 페이지를 이 모습으로 되돌린 뒤 뒤따르는 좁은 레코드를 그 위에 올려라".
    Redo 는 **디스크의 현재 이미지를 읽지 않고** 8KB 버퍼를 `0x00` 으로 채운 뒤 페이로드 `data_len` 바이트를 올려 통째로 씁니다. 읽어서 덧칠하면 찢긴 바이트가 그대로 남아, 이 레코드가 하려는 일을 못 합니다. 통째 쓰기라 몇 번 다시 돌려도 결과가 같고, 형제 페이지를 읽지 않으며, "이미 했는지" 를 가릴 안정된 술어도 필요하지 않습니다 — §5.3 의 멱등성 논증이 그대로 성립하고 페이지 LSN 도 필요 없습니다.
    **Undo 는 아무것도 하지 않습니다.** 이 이미지는 "구간이 시작될 때의 모습" 이지 "이 트랜잭션이 시작될 때의 모습" 이 아니므로, 여기서 되돌리면 그 사이 다른 트랜잭션이 커밋한 변경까지 함께 지웁니다. 되돌리기는 뒤따르는 좁은 레코드들이 각자 역연산 · 전 이미지로 합니다.
    **같은 구간에서 같은 페이지의 두 번째 수정은 다시 싣지 않습니다.** 그래서 값이 행당이 아니라 **페이지당 구간당** 입니다. 새로 만든 페이지도 싣지 않습니다 — `PageInit` 이 이미 통째 이미지이고 redo 가 같은 방식으로 통째로 쓰므로, 그 한 장이 찢긴 페이지도 고칩니다.
  - `PageZeroFill`: **페이지의 한 구간을 전부 `0x00` 으로 되돌리는** 물리 레코드입니다. 변경 전 이미지 `old_bytes[data_len]` 만 싣고 변경 후 이미지는 싣지 않습니다 — 구간이 전부 `0x00` 이 되는 것이 이 종류의 뜻입니다. Redo 는 `[offset, offset + data_len)` 을 `0x00` 으로 채우고, Undo 는 `old_bytes` 를 되돌립니다. 둘 다 통째 덮어쓰기라 몇 번 다시 돌려도 결과가 같습니다.
    같은 일을 `PageDelta` 로 적으면 구간이 전·후 두 번 실립니다. 쓰이는 자리는 B+Tree 노드 분할입니다(§2.4): 오른쪽으로 옮겨간 절반을 왼쪽 노드에서 비워야 하는데, 그 구간의 전 이미지는 Undo 에 꼭 필요합니다 — 되돌리면 `key_count` 가 다시 늘어나 그 슬롯들이 되살아나고, 그 사이 들어온 삽입이 `memmove` 로 그 자리를 덮어썼을 수 있기 때문입니다. 그래서 "안 싣기" 는 안 되고 "한 번만 싣기" 가 됩니다.
    **이미 전부 `0x00` 인 구간에는 이 레코드를 쓰지 않습니다** — 아무 일도 하지 않는 레코드이고, `tools/verify_format.py` 가 `old_bytes` 가 전부 `0` 인 프레임을 형식 위반으로 잡아냅니다.

    페이지를 새로 만드는 시점에는 8KB 대부분이 정말로 `0x00` 입니다. 힙 페이지는 헤더 `40` 바이트와 비트맵 몇 바이트, 그리고 첫 행 `row_stride` 바이트까지가 내용이고 나머지 슬롯은 전부 비어 있으며, `LobData` · 카탈로그 페이지는 헤더 뒤 `chunk_bytes` 까지만, B+Tree 새 노드는 분할 직후의 엔트리까지만 내용입니다. 잘라내도 정보가 사라지지 않는 것은 자르는 바이트가 `0x00` 이고 적용기가 그 자리를 `0x00` 으로 되돌려 놓기 때문입니다.

    `data_len = 8192` 로 기록된 레코드도 같은 규칙으로 올바르게 적용됩니다(자를 `0x00` 이 없는 경우와 구별되지 않음). 다만 위의 "최대한 자른다" 요구를 지키지 않은 기록은 형식 위반이고, `tools/verify_format.py` 가 마지막 바이트를 보고 잡아냅니다.
  - `FreePage`: 프리 리스트로 반환된 `page_id`를 기록해 크래시 복구 시 프리 리스트 일관성을 보존합니다.
  - `BTreeLeafInsert`(`8`) / `BTreeLeafDelete`(`9`): **분할·병합이 없는 B+Tree 리프 삽입·삭제**를 바이트 구간이 아니라 논리 엔트리 단위로 기록합니다. 정렬된 리프 중간에 키를 끼우면 뒤쪽 엔트리가 모두 밀려 물리 델타의 변경 구간이 페이지 절반 규모가 되고, `PageDelta`는 그 구간을 전·후 이미지로 두 번 담기 때문에 `INSERT` 한 건당 로그가 수 KB씩 늘어납니다. 논리 레코드는 엔트리 하나만 담아 인덱스당 `meta_len + 1 + 3n + key_size + 6` bytes 로 고정됩니다 — 생략 비트가 둘 다 선 8바이트 단일 키 인덱스에서 레코드 하나가 `33` bytes 입니다. (리프 분할, 내부 노드 수정, 노드 병합·회수는 그대로 `PageDelta` / `PageInit` / `FreePage`로 기록됩니다.)

    ```text
    payload (meta_len 바이트 메타 뒤, data_len = 1 + 3 * n_parts + key_size + 6):
      +0                 n_parts         u8      1 이상 (복합 키의 파트 수)
      +1                 파트 서술자     n_parts × 3B
                           +0  type            u8      컬럼 타입 코드 (1..8; CLOB/BLOB 불가)
                           +1  storage_bytes   u16 LE  해당 파트의 고정 폭
      +1+3n              key_bytes       key_size B (= Σ storage_bytes, 1..256)
      +1+3n+key_size     rid_page_id     u32 LE
      +5+3n+key_size     rid_slot_idx    u16 LE
    ```

    키 파트 서술자를 함께 싣는 이유는 **복구 경로가 카탈로그를 읽기 전에 돌기 때문**입니다. 인덱스 키는 리틀엔디언 원본 그대로 저장되어 `memcmp` 순서가 논리 순서와 다르므로(§2.5), 삽입 위치를 정하려면 파트별 타입이 필요합니다. 서술자의 `storage_bytes`는 타입의 고정 폭과 일치해야 하며(`CHAR(N)`만 `2 + N`), 어긋나면 손상으로 판정합니다.

    **멱등성**: 리프 엔트리는 `(key, RID)`로 전순서가 매겨진 집합이므로 `Insert`는 "이미 있으면 넣지 않음", `Delete`는 "없으면 지우지 않음"으로 정의되어 **그 자체로 멱등**합니다. 따라서 페이지 LSN 필드를 두지 않고도 Redo를 여러 번 재적용해도 결과가 같습니다. 한 페이지에 대한 수정은 항상 LSN 순서로만 일어나므로 디스크에 남은 페이지 이미지는 그 페이지 레코드열의 접두사 상태이고, Undo는 같은 적용기의 역연산(삽입↔삭제)으로 처리됩니다.
  - `SlotInsert`(`10`): **`TupleData` 페이지의 빈 슬롯에 행을 하나 넣는 것**을 바이트 구간이 아니라 논리 연산으로 기록합니다. 물리 델타로 적으면 삽입 한 건이 레코드 셋을 만듭니다 — 슬롯 본문(`row_stride` 바이트, `PageDelta` 라 전·후 두 번), 점유 비트 1바이트, `alive_count` 를 담은 헤더 구간. 그런데 **빈 슬롯에 덮어쓰는 것이므로 변경 전 이미지가 필요하지 않습니다**: 되돌릴 때는 점유 비트를 `0`으로 내리고 본문을 `0x00` 으로 채우면 §2.3 의 빈 슬롯 불변식이 그대로 복원됩니다. 점유 비트와 `alive_count` 도 같은 레코드가 책임지므로 세 레코드가 하나로 줄어듭니다. 레코드 하나가 `meta_len + row_stride` bytes 로 고정됩니다.

    ```text
    메타 필드 사용법:
      page_id    대상 TupleData 페이지
      offset     슬롯 인덱스 (바이트 오프셋이 아닙니다)
      data_len   row_stride (대상 페이지 헤더의 row_stride 와 같아야 합니다)

    payload (meta_len 바이트 메타 뒤, data_len = row_stride):
      +0  new_bytes  row_stride B  슬롯 본문 = MvccHeader(24B) + NULL 비트맵 + 컬럼 페이로드 (§2.3)
    ```

    적용 전에 대상 페이지를 검사합니다. `page_type != 3`(`TupleData`), `row_stride != data_len`, `slot_idx >= capacity` 중 하나라도 걸리면 조용히 넘기지 않고 `ErrorCode::CorruptedData` 로 멈춥니다 — 넘기면 행이 반쯤 들어간 상태로 열립니다.

    **Redo**: 점유 비트가 이미 `1`이면 아무것도 하지 않습니다. `0`이면 본문을 쓰고 비트를 `1`로 올린 뒤 `alive_count = popcount(점유 비트맵)` 으로 다시 셉니다.
    **Undo**: 점유 비트가 `0`이면 아무것도 하지 않습니다. `1`이면 비트를 `0`으로 내리고 본문을 `0x00` 으로 채운 뒤 `alive_count` 를 다시 셉니다.

    **멱등성**: 슬롯 점유는 집합이고 삽입은 빈 슬롯만 고르므로, 이 레코드의 LSN 시점에서 그 비트는 반드시 `0`이었습니다. 따라서 디스크 이미지에서 비트가 `1`로 보인다면 그 이미지는 이 레코드를 이미 지난 상태이고, "비트가 `1`이면 넘긴다" 가 곧 멱등성입니다. **본문은 비교하지 않습니다** — 이 레코드 뒤에 같은 슬롯의 `xmax` 를 바꾸는 `PageDelta` 가 올 수 있고 디스크 이미지가 거기까지 지났을 수 있으므로, 본문이 다르다고 손상으로 보면 안 됩니다. `alive_count` 를 비트맵에서 다시 세는 것도 같은 이유입니다 — §2.3 의 불변식이 매 시점에 성립하므로 다시 세면 늘 맞고, 어긋나 있었다면 바로잡힙니다. `BTreeLeafInsert` 와 마찬가지로 페이지 LSN 필드가 필요하지 않습니다.

    `SlotInsert` 가 다루는 것은 **이미 있는 페이지의 빈 슬롯에 넣는 삽입 한 가지**입니다. 새 페이지를 붙일 때는 첫 행이 페이지 초기 이미지에 담겨 `PageInit` 하나로 기록되므로 `SlotInsert` 가 따로 나오지 않습니다. `UPDATE` / `DELETE` 가 `xmax` 를 쓰는 것, `VACUUM` 이 슬롯을 비우고 페이지를 압축하는 것, 회수된 `LobRef` 를 표시하는 것은 변경 전 이미지가 필요하므로 그대로 `PageDelta` 입니다.
- **체크섬 덮는 범위 (WAL Frame `crc32`)**:
  프레임 헤더의 `crc32`는 **바로 뒤의 페이로드 전체(`type_flags` 바이트부터 레코드 페이로드 끝까지 `payload_len` bytes)** 를 검증합니다. 프레임 헤더 앞 4바이트(`payload_len`)는 재구동 시 타입별 길이 공식(`meta_len + 2*data_len` 또는 `meta_len + data_len`)과 범위 교차 검증으로 손상을 탐지합니다. `meta_len` 은 페이로드의 첫 바이트인 `type_flags` 에서 계산하므로, 길이를 교차 검증하려면 그 한 바이트를 먼저 읽어야 합니다. `BTreeLeafInsert` / `BTreeLeafDelete`는 추가로 페이로드 내부 길이 정합성(`data_len == 1 + 3 * n_parts + Σ storage_bytes + 6`)까지 검사합니다. `SlotInsert`는 `data_len`을 대상 페이지 헤더의 `row_stride`와, `offset`을 `capacity`와 교차 검증합니다.
- **데이터 페이지 체크섬 (§3.3)**: `TupleData` · `BTree*` 페이지는 **자기 체크섬을 들고 있습니다** (포맷 버전 `3` 부터). WAL 프레임 CRC 는 "내가 적어 둔 기록이 온전한가" 를 보증하지 **"그 기록을 적용받는 페이지가 온전한가" 는 말해 주지 않으므로**, 찢긴 페이지를 잡는 것은 이 체크섬뿐입니다. 자세한 규약은 아래 §3.3 입니다.

---

### 3.3 데이터 페이지 체크섬

디스크는 512B·4KB 섹터 단위로만 원자적으로 씁니다. 페이지는 8KB 이므로 내려쓰는 중에 전원이 나가면 **앞쪽은 새 이미지, 뒤쪽은 옛 이미지** 인 페이지가 남습니다(torn write). 체크포인트가 그 페이지를 내려쓰고 WAL 을 잘라낸 뒤라면 되돌릴 기록도 없습니다.

체크섬을 넣기 전에는 이 상태에서 **엔진이 아무것도 알아채지 못했습니다** — 파일이 열리고, `COUNT(*)` 도 맞고, 커밋된 `UPDATE` 가 일부 행에서 되돌아간 채 조회됐습니다(300행 중 41행). 지금은 그 페이지를 읽는 순간 걸립니다.

- **덮는 범위**: 페이지 **8,192바이트 전체**. 체크섬 필드 자신은 `0x00000000` 으로 치환한 상태로 계산합니다(`FileHeaderPage::crc32` 와 같은 방식). 다항식은 CRC-32/IEEE, `Crc32::Compute` 와 같습니다.
- **자리**: 전에 쓰이지 않고 `0` 으로만 남아 있던 **예약 바이트** 입니다. 헤더들에 공통으로 남은 오프셋이 없어 종류마다 다릅니다.

| 페이지 종류 | 체크섬 오프셋 | 들어온 포맷 버전 | 비고 |
|---|---|---|---|
| `TupleData` (`3`) | `+36` (4B) | `3` | `TuplePageHeader::reserved1` |
| `BTreeInternal` (`4`) · `BTreeLeaf` (`5`) | `+16` (4B) | `3` | `BTreeNodeHeader::reserved` 의 앞 4바이트 |
| `LobData` (`7`) | `+16` (4B) | `4` | `LobPageHeader::reserved` |
| `Catalog` (`2`) | `+8188` (4B) | `4` | 페이지의 **마지막 4바이트** — 헤더에 빈 4바이트가 없습니다 |
| `FileHeader` (`1`) | — | — | `FileHeaderPage::crc32` 가 자기 56바이트를 덮습니다 |
| `Free` (`6`) | — | — | 내용이 없습니다 |

`Catalog` 만 꼬리를 쓰는 이유는 `CatalogPageHeader` 20바이트에 쓰이지 않는 4바이트가 없기 때문입니다 — `reserved0` 는 3바이트뿐이고, `crc32` 자리는 조각 CRC 가 이미 쓰고 있습니다(버전 3 파일을 읽는 데 필요해서 비울 수 없습니다). 그래서 꼬리 4바이트를 떼고 한 장에 담는 조각을 `8172 → 8168 B` 로 줄입니다(`kCatalogChunkCapacity`). 카탈로그는 `next_page_id` 로 이어지는 체인이라 한 장에 덜 담기면 장수가 늘 뿐, 담을 수 있는 총량은 그대로입니다.

- **왜 `Catalog` · `LobData` 까지 덮었는가 (버전 `4`)**: 이 두 종류는 **조각만** 덮는 CRC 를 이미 가지고 있었습니다 — `CatalogPageHeader::crc32`, `LobPageHeader::chunk_crc32`. 그래서 처음에는 덮지 않아도 된다고 적었는데, 그 CRC 가 **헤더 20바이트를 덮지 않습니다.** 특히 `next_page_id` 는 어느 CRC 에도 들어가지 않아서, 그 자리 한 비트가 뒤집혀 체인이 엉뚱한 페이지로 이어져도 조각 CRC 는 멀쩡했습니다. 게다가 그 CRC 가 돌아가는 자리는 카탈로그를 **읽어 들일 때** 와 LOB 를 **조립할 때** 뿐입니다 — `Catalog::Save()` 가 체인을 훑으며 `next_page_id` 만 보고 지나가는 길에는 검사가 없었습니다. 전체 페이지 체크섬은 `DiskManager::ReadPage` 에 있으므로 **모든 읽기** 에서 걸립니다. 조각 CRC 는 그대로 둡니다 — 버전 3 파일을 읽을 때 쓸 유일한 수단이고, 버전 4 에서도 겹쳐 두어 손해가 없습니다.
- **정직하게**: 위의 "체인이 엉뚱한 곳을 가리키는" 모양 중 **자기 자신을 가리키는** 것은 전부터 LOB 순환 검출이 잡고 있었고, 아주 큰 페이지 번호도 범위 검사에서 걸렸습니다. 버전 4 가 새로 막는 것은 **멀쩡한 같은 종류의 다른 페이지를 가리키는** 경우와, 걸리더라도 "엉뚱한 곳에서 엉뚱한 이유로" 가 아니라 **손상된 페이지 번호를 바로 말해 주는** 것입니다.

- **언제 찍고 언제 보는가**: 체크섬은 **디스크에만 있는 것** 입니다. `DiskManager::WritePage` 가 내려쓸 때 찍고, `ReadPage` 가 읽을 때 검사한 뒤 **그 자리를 `0` 으로 되돌려** 호출자에게 줍니다. 그래서 메모리 안의 페이지에서는 이 필드가 언제나 `0` 이고, **WAL 레코드가 체크섬을 싣는 일도, 복구가 체크섬을 다시 계산할 일도 없습니다.** 이 체크섬 때문에 바뀐 WAL 레코드도 복구 단계도 없습니다.
- **어긋나면**: `ReadPage` 가 `ErrorCode::CorruptedData` 를 돌려주며 **어느 페이지인지와 저장·계산된 값** 을 함께 말합니다. 열다가 그 페이지를 읽으면 `Database::Open` 에서, 아니면 그 페이지를 건드리는 첫 조회에서 걸립니다. 어디서 걸리든 **조용히 틀린 값을 돌려주지 않는다** 는 것이 요점입니다.
- **포맷 버전 `2` 와의 관계**: 버전 3 의 페이지 배치는 **버전 2 와 똑같습니다**. 그래도 버전을 올리는 이유는 하나인데, 올리지 않으면 버전 2 파일의 예약 필드가 `0` 인 것을 새 빌드가 "체크섬 불일치" 로 읽고 멀쩡한 파일을 거부합니다. 그래서 버전으로 갈라, **`2` 는 검사를 켜지 않고 그대로 읽습니다**(`DiskManager::HasPageChecksums()` 가 `false`). 버전을 올려 주지도 않습니다 — 헤더만 `3` 으로 바꾸면 이미 있는 페이지들은 체크섬이 없는데 있다고 주장하는 파일이 됩니다. 버전 2 파일은 **보호가 없다** 는 뜻이기도 해서, 독립 검증기는 그럴 때 경고를 남깁니다. 버전 3 파일에도 같은 이유로 경고를 남깁니다 — `Catalog` · `LobData` 의 헤더를 덮는 것이 없다고 적습니다. 어느 종류를 어느 버전부터 검사하는지는 `PageChecksumOffset(page_type, format_version)` 한 곳에 있고, `ReadPage` · `WritePage` 가 그 함수에 파일의 버전을 넘깁니다.
- **값**: 재어 보니 **공짜에 가깝습니다.** 21,000행 적재가 61.4 → 61.2 ms(흔들림 안), PK 포인트 조회 p50 `0.009 ms` 그대로, 적재 WAL `3,444 KB` 그대로입니다(그 시점의 값입니다 — 포인트 조회는 그 뒤 행수 어림값을 고쳐 `0.005 ms` 가 되었고, 체크섬과는 무관한 변경입니다). 체크섬이 실제 디스크 입출력에만 붙고, 버퍼 풀에서 맞은 페이지는 건드리지 않기 때문입니다.

#### 체크섬만으로는 고치지 못한다 — `PageImage`

체크섬은 **알려 줄 뿐 고쳐 주지 않습니다.** 찢긴 페이지에서 **살아남으려면** 그 페이지의 온전한 이미지가 어딘가에 있어야 하고, 좁은 델타와 논리 레코드만으로는 바탕이 없습니다. 그래서 체크섬까지만 한 상태는 "조용한 오답" 이 아니라 **"분명한 실패"** 였고, 그게 전부였습니다.

그래서 `PageImage`(타입 `12`, WAL 버전 `4`) 를 넣었습니다 — **체크포인트 구간 안에서 그 페이지를 처음 수정하기 직전에 8KB 전체 이미지를 한 장 싣습니다**(PostgreSQL 의 `full_page_writes`). 규약은 §3.2 에, 복구에서의 자리는 §5.3 에 있습니다. 왜 이 모양이 이 형식에 맞는지만 여기 적습니다: 이미지 하나만 싣고, 구간 전체를 통째로 덮어쓰고, 다시 돌려도 결과가 같고, 형제 페이지를 읽지 않습니다 — `PageZeroFill` 과 같은 모양이라 §5.3 의 멱등성 논증이 그대로 서고 **페이지 LSN 이 필요 없습니다.**

**왜 이것으로 충분한가.** 데이터 파일에 페이지가 내려가는 길은 체크포인트 플러시, 버퍼 풀 축출(WAL-before-Evict), 복구의 쓰기 셋뿐입니다. 셋 다 "그 구간의 WAL 이 아직 살아 있는 동안" 에 일어납니다 — `WalManager::Reset()` 은 더티 페이지가 전부 내려가고 `DiskManager::Sync()` 까지 끝난 **뒤에** 불립니다(§5.4). 그래서 어느 지점에서 전원이 나가도, 반만 쓰인 페이지에는 같은 구간의 `PageImage` 가 WAL 에 함께 남아 있습니다. `Reset()` 뒤의 디스크 이미지는 이미 동기화되었으므로 그 전의 찢긴 페이지는 더 있을 수 없고, 그 시점에 구간 상태를 비웁니다.

**값.** 작업 성격에 따라 완전히 다릅니다.

| 작업 | WAL | 비고 |
|---|---|---|
| 21,000행 적재 | `3,444 KB` → **`3,444 KB`** (행당 `172 B` 그대로) | `PageImage` 레코드가 **하나도 안 나옵니다** |
| 2,000행 전체 `UPDATE` 한 번 (체크포인트 직후) | `549 KB` → **`821 KB`** (**+49.5%**, 행당 `275 → 411 B`) | 이미지 38장, `271,813 B` |
| 2,000행 전체 `UPDATE` 20회 | `2,795 KB` → **`2,939 KB`** (**+5.2%**) | 자동 체크포인트와 재수정이 값을 나눠 받습니다 |

적재가 공짜인 것은 **적재가 만드는 페이지가 전부 새 페이지** 이기 때문입니다 — `PageInit` 이 이미 통째 이미지이므로 `PageImage` 를 또 싣지 않습니다. 값이 드러나는 자리는 이미 있는 페이지를 다시 더럽히는 쪽이고, 한 번의 전체 `UPDATE` 가 그 최악입니다: 모든 페이지를 한 구간 안에서 정확히 한 번씩 건드려 나눠 받을 상대가 없습니다. 같은 `UPDATE` 를 스무 번 돌리면 `+5.2%` 로 떨어집니다.

> **정정.** 이 자리에 전에 "적재 WAL `3,444 → 약 5,276 KB`, 행당 `172 → 약 259 B`(+53%)" 라고 적어 두었습니다. **틀렸습니다.** 데이터 파일 크기를 페이지 수로 나눠 "모든 페이지가 이미지 한 장씩" 으로 셌는데, 적재의 페이지는 전부 `PageInit` 이 덮으므로 실제로는 한 장도 안 나옵니다. 재지 않고 계산한 값을 적은 자리였습니다.

시간 쪽은 적재 `59.6 → 61.4 ms` 인데, 이 벤치마크의 실행 간 흔들림이 10% 안이라 조각 하나 크기와 구별되지 않습니다 — 바이트 수는 실행마다 한 바이트까지 같지만 시간은 그렇지 않아서, 어디를 고칠지는 바이트 수로 정합니다. 다만 처음 쓴 코드는 적재를 **`61 → 124 ms` 로 두 배** 로 만들었습니다 — 구간 검사보다 "뒤쪽 `0x00` 자르기" 를 앞에 둬서, 이미 이미지를 실은 페이지에도 8KB 를 매번 훑었습니다. **로그 바이트는 한 바이트도 늘지 않아서 바이트 수만 보면 공짜로 보이는 자리** 였습니다.

**찢긴 페이지를 만들어 내는 결함 주입.** 이 절의 두 장치(체크섬 · `PageImage`)를 재려면 **데이터 페이지가 반만 쓰인 디스크** 가 있어야 합니다. WAL 쪽 주입(`CANON_FAULT_AT`)으로는 그 모습이 나오지 않습니다 — 죽기 전에 `FlushLocked` 를 하므로 디스크의 WAL 은 늘 프레임 경계에서 끝나는 깨끗한 접두사이고 데이터 파일은 멀쩡합니다. 그래서 `DiskManager::WritePage` 안에, **체크섬을 찍은 뒤 실제 쓰기 직전** 에 주입 지점을 둡니다.

| 환경 변수 | 뜻 |
|---|---|
| `CANON_TEAR_PAGE` | 찢을 페이지 번호. 비어 있으면 아무것도 하지 않고 카운터도 올라가지 않습니다 |
| `CANON_TEAR_NTH` | 그 페이지의 몇 번째 쓰기에서 찢을지 (기본 `1`) |
| `CANON_TEAR_PREFIX` | 새 내용 중 디스크에 닿을 바이트 수 (기본 `512`, `kPageSize` 이상이면 절반) |

앞 `PREFIX` 바이트만 쓰고 `fsync` 한 뒤 `std::_Exit(1)` 로 끊습니다. 앞은 새 내용, 뒤는 **옛 내용 그대로** 입니다. 체크섬을 찍은 뒤에 끊으므로 앞토막에는 새 체크섬이 들어 있고, 그래서 그 페이지를 읽으면 반드시 불일치가 납니다. 본문은 `CANON_ENABLE_FAULT_INJECTION` 또는 디버그 빌드에서만 들어갑니다 — Release 에서는 빈 함수입니다.

**정상 구현에서 관측되는 것.** 300행 적재 → 체크포인트 → 전체 `UPDATE` → 그 페이지를 내려쓰는 중 절단으로 만든 파일을 복구 전에 직접 읽으면, 체크섬이 맞지 않는 `TupleData` 페이지가 **정확히 한 장** 이고 그 앞 `512 B` 안에 새 내용 바이트가 들어 있습니다. 그 파일을 열면 복구가 `PageImage` 로 그 페이지를 되돌린 뒤 커밋된 `UPDATE` 를 다시 올려, 300행 전부가 `UPDATE` 후 값으로 나옵니다. `PageImage` 로깅을 끄면 같은 파일이 `Page checksum mismatch on page 3` 으로 **열리지 않습니다.**

#### 또 하나의 길 — 이중 쓰기 버퍼 (`DbConfig::torn_page_protection`)

> 이 절은 전에 **"하지 않은 것"** 이었습니다. 이중 쓰기 버퍼는 "WAL 을 안 늘리는 대신 페이지 쓰기를 2배로 하고 복구 경로를 하나 들인다" 는 이유로, `PageImage` 를 끄는 손잡이는 "끄면 찢긴 페이지를 못 고치는 상태가 조용히 기본값이 될 수 있다" 는 이유로 안 하기로 적어 뒀습니다. **둘 다 만들었습니다.** 그러면서 뒤쪽 이유가 사라집니다 — 끄는 길이 "보호 없음" 이 아니라 **다른 보호** 로 바뀌기 때문입니다.

`DbConfig::torn_page_protection` 이 둘 중 하나를 고릅니다. **대안이지 보완이 아닙니다** — 같이 켜면 찢긴 페이지 한 장에 온전한 이미지를 두 군데 적는 셈이라, 비용만 두 배이고 얻는 것이 없습니다. 체크섬은 둘과 무관하게 늘 켜져 있습니다.

| | `PageImage` (기본값) | `DoubleWrite` |
|---|---|---|
| 이미지를 어디에 | WAL (`WalRecordType::PageImage`) | `<db>.cdb.dwb` 사이드카 |
| 언제 | 구간 안에서 그 페이지 **첫 수정 직전**, 페이지당 구간당 한 번 | 제자리에 내려쓰기 **직전**, 묶음(최대 64장)마다 |
| 추가 `fsync` | 없음 (WAL 은 커밋에서 이미 동기화) | 묶음마다 2회 (버퍼 1회 + 데이터 파일 1회) |
| 복구에서의 자리 | 복구 3단계의 Redo 안 (§5.3) | 3단계보다 **먼저**, `DiskManager::RecoverFromDoubleWrite()` |
| 파일 포맷 | 그대로 | `.cdb` 는 그대로, 사이드카 파일 하나가 늘어남 |

**이중 쓰기의 규약.** 한 묶음마다:

1. 묶음의 페이지 이미지를 전부 `.cdb.dwb` 의 슬롯에 적고, 어느 페이지의 것인지를 머리에 적고, **그 파일을 `fsync`** 합니다. 머리는 이미지보다 **나중에** 적습니다 — 먼저 적으면 "머리는 유효하다는데 슬롯에는 아직 옛 이미지" 인 순간이 생깁니다.
2. 데이터 파일의 제자리에 하나씩 내려씁니다.
3. 전부 내려쓴 뒤 **데이터 파일을 `fsync`** 합니다.

3번이 비싸 보이지만 빼면 안 됩니다. 빼면 다음 묶음이 슬롯을 덮어쓸 때 제자리 사본이 아직 내구화되지 않았을 수 있고, 그 순간의 크래시는 **되돌릴 근거가 양쪽 다 없는** 상태입니다.

**되돌리기.** 머리의 CRC 가 맞는 파일에서, 각 슬롯의 이미지가 **자기 체크섬을 통과하고** 대상 페이지의 체크섬이 **깨져 있을 때만** 그 위에 씁니다. 멀쩡한 페이지는 절대 덮지 않습니다 — 묶음이 이미 제자리까지 다 내려간 뒤의 크래시라면 슬롯은 옛 이미지이고, 그걸 올리면 되돌려 버립니다. 되돌린 장수는 `DbStats::torn_pages_repaired` 로 나옵니다.

복구가 끝난 뒤에도 슬롯을 지우지 않습니다(InnoDB 도 그렇습니다). 지우려면 `fsync` 가 한 번 더 들고, 남아 있어도 해롭지 않습니다 — 대상이 깨져 있을 때만 쓰기 때문입니다. 깨진 페이지에 묶음보다 옛 이미지가 올라가는 경우는 그 구간의 WAL 이 아직 살아 있으므로 redo 가 그 위를 다시 덮습니다. 위의 `PageImage` 충분성 논증과 **같은 근거** 입니다.

**제자리 쓰기를 미루는 데서 생기는 함정 두 개.** 둘 다 실제로 밟고 고친 자리입니다.

- `WritePage` 가 제자리에 바로 쓰지 않고 쌓아 두므로, 그 사이에 같은 페이지를 디스크에서 읽으면 **옛 내용** 이 나옵니다. 버퍼 풀이 프레임을 버린 뒤 다시 가져오는 길이 실제로 그렇습니다. 그래서 `ReadPage` 가 **쌓인 묶음을 먼저 봅니다.**
- 프리 리스트 · 헤더 · 파일 확장/절단은 `WriteRawAt` 으로 제자리에 바로 씁니다. 쌓인 묶음에 같은 페이지가 있으면 그 옛 이미지가 **나중에 그 쓰기를 덮습니다.** 절단은 묶음이 가리키는 페이지가 파일 밖으로 나가는 문제도 있습니다. 그래서 그 여섯 길(`AllocatePage` · `FreePage` · `RebuildFreeList` · `ShrinkTrailingFreePages` · `UpdateHeader` · `EnsurePageCapacity`)은 전부 **먼저 묶음을 비웁니다.**

**값.** `benchmarks/torn_page_bench.cpp` 가 두 방법을 나란히 돌립니다 (시간은 3회 중간값, WAL 바이트는 실행마다 같습니다). `dwb KB` 는 **WAL 바이트** 입니다 — 이중 쓰기가 사이드카에 적는 바이트는 거기 안 들어가고, 그 값은 시간 쪽에 들어 있습니다.

| 작업 | `PageImage` WAL | `DoubleWrite` WAL | WAL 차이 | 시간 차이 |
|---|---:|---:|---:|---:|
| 21,000행 적재 | `4,146 KB` | `4,146 KB` | `0%` | `+7.8%` |
| 2,000행 전체 `UPDATE` 1회 | `796 KB` | `479 KB` | **`-39.8%`** | `-0.4%` |
| 2,000행 전체 `UPDATE` 20회 | `2,406 KB` | `905 KB` | **`-62.4%`** | `+4.4%` |
| 같은 것, 자동 체크포인트 끔 | `9,896 KB` | `9,579 KB` | `-3.2%` | `+7.1%` |

**이 표에서 읽은 것.** 적재는 양쪽이 **한 바이트까지 같습니다** — `PageImage` 가 적재에서 공짜라고 적어 둔 것이 여기서도 확인됩니다(새 페이지는 `PageInit` 이 이미 통째 이미지입니다). 그리고 마지막 두 줄이 `PageImage` 값의 성질을 말해 줍니다: 자동 체크포인트를 끄면 같은 20회 `UPDATE` 의 이미지 몫이 `-62.4%` 에서 `-3.2%` 로 떨어집니다. 구간이 하나면 페이지당 이미지가 한 장뿐이기 때문입니다(2,000행 ≈ 38장 × 8KB ≈ `311 KB`, 측정된 차이 `317 KB`). 즉 **`PageImage` 의 값은 갱신 횟수가 아니라 작업이 걸치는 체크포인트 구간 수에 비례합니다.**

그래서 이중 쓰기가 유리한 자리는 **구간을 여러 번 걸치는 갱신 작업** 이고, 거기서 WAL 을 `40~62%` 줄이면서 시간은 `0~5%` 를 내놓습니다. 적재 쪽은 WAL 이 전혀 줄지 않으면서 시간만 `+8%` 이므로 손해입니다. **기본값은 `PageImage` 로 둡니다** — 적재에서 공짜이고, 추가 `fsync` 가 없고, 새 파일도 늘지 않기 때문입니다.

> 이 수치는 이 벤치마크가 이 기계에서 낸 값입니다. 위쪽 `PageImage` 표의 `+49.5%` · `+5.2%` 는 그때 다른 프로그램으로 잰 값이라 **여기 숫자와 직접 비교하면 안 됩니다** — 행 크기도 측정 구간도 다릅니다. 같은 자리에서 잰 것끼리만 비교하도록 이 표는 한 프로그램 안에서 양쪽을 다 돌립니다.

---

## 4. 지원 컬럼 타입 및 엄격 바인딩 규약

가변 길이 모호 타입(`VARCHAR`, `TEXT`, `VARBINARY`, `ANY`)은 SQL 파서(`ParseColumnType`)와 C++ API 모두에서 거부하며, `CHAR(N)`(최대 4,000B 고정)과 명시적 대용량 타입(`CLOB`, `BLOB`)만 지원합니다.

| SQL 타입 | `ColumnType` 코드 | 고정 저장 크기 (`storage_bytes`) | 디스크 표현 (`Payload` 내) | 엄격 타입 / 검증 규칙 |
| :--- | :--- | :--- | :--- | :--- |
| `INT32` | `1` | `4 bytes` | Little-Endian `int32_t` | 부호 있는 32비트 정수 리터럴만 허용 (`-2^31 .. 2^31-1`). 실수·문자열 거부 |
| `INT64` | `2` | `8 bytes` | Little-Endian `int64_t` | 정수 리터럴만 허용. 실수·문자열 거부 |
| `UINT64` | `3` | `8 bytes` | Little-Endian `uint64_t` | `>= 0` 정수 리터럴만 허용. 음수 시 `TYPE_MISMATCH` |
| `FLOAT64` | `4` | `8 bytes` | Little-Endian IEEE-754 `double` (64-bit `bit_cast`) | 부동소수점(`double`) 바인딩. C++ `BindExprToColumn`에서 `LiteralFloat`만 허용 (`LiteralInt` 거부) |
| `BOOL` | `5` | `1 byte` | `0x00` (`false`) / `0x01` (`true`) | `true`/`false` 불리언 리터럴만 허용. `0`/`1` 정수 거부 |
| `TIMESTAMP` | `6` | `8 bytes` | Little-Endian `int64_t` (`UTC epoch_us`) | `TIMESTAMP '...'` 또는 ISO-8601 문자열 리터럴 파싱 (UTC 마이크로초 정밀도) |
| `UUID` | `7` | `16 bytes` | 16-byte Binary (Big-Endian 표준 옥텟 순서) | `UUID '...'` 또는 36자 표준 하이픈 UUID(`8-4-4-4-12`) 문자열 엄격 검증 |
| `CHAR(N)` | `8` | `2 + N bytes` (`1 <= N <= 4000`) | `+0..1`: 실제 바이트 길이 `len` (`uint16_t` LE)<br>`+2..+N+1`: UTF-8 바이트 (잔여 `0x00` 패딩) | UTF-8 바이트 길이 `> N`이면 무음 절삭 없이 `VALUE_TOO_LONG` (`7`) 반환. 인덱스/PK 최대 `256B` (`N <= 254`, B+Tree 30-way 이상 팬아웃 보장) |
| `CLOB` | `9` | `20 bytes` (인라인 `LobRef`) | `LobRef` + `LobData` 페이지 체인 (UTF-8) | 대용량 UTF-8 텍스트 (`CLOB '...'` 또는 `'...'` / `canon_bind_clob`). 인덱스/`BLOB` 변환 불가 |
| `BLOB` | `10` | `20 bytes` (인라인 `LobRef`) | `LobRef` + `LobData` 페이지 체인 (Binary) | 순수 바이너리 (`X'...'` / `BLOB '...'` / `canon_bind_blob`). 문자열/정수 암묵 변환 거부 |

- **제약 조건**: 컬럼 단위 `NOT NULL`, `PRIMARY KEY` (자동 `NOT NULL` + `UNIQUE` + B+Tree 인덱스 `__pk_<table>_<col>` 생성), `UNIQUE` (자동 B+Tree 인덱스 `__uniq_<table>_<col>` 생성). `CLOB`/`BLOB` 및 `storage_bytes > 256`인 `CHAR` 컬럼에는 인덱스를 생성할 수 없습니다(최소 30-way 이상의 B+Tree 팬아웃 유지).

---

## 5. 원자적 커밋 · 크래시 복구 · 체크포인트

### 5.1 WAL-before-Evict 및 Write-Ahead 규약

1. 모든 힙 삽입/갱신/삭제(`TupleHeap::ApplyPageDeltaWithWal`), B+Tree 노드 변경(`BTreeIndex::PersistNodeWithWal`), 카탈로그 저장(`Catalog::Save`)은 **버퍼 풀 메모리를 수정하기 전 또는 동시에** `TxnManager::RecordUndo`와 `WalManager::LogPageDelta`를 호출합니다. 이미 있는 페이지의 빈 슬롯에 넣는 삽입은 물리 델타 대신 `WalManager::LogSlotInsert`와 `TxnManager::RecordSlotInsertUndo`를 쓰며, 같은 규약(기록이 메모리 수정보다 앞섬)을 따릅니다.
2. `BufferPoolManager::AcquireVictimFrame`은 Dirty 페이지를 디스크에 내리기(evict) 직전 반드시 `wal_->Flush(false)`를 호출해 해당 페이지 변경 WAL 레코드가 먼저 `.cdb.wal`에 도달하도록 보장합니다(WAL 프로토콜 준수).

### 5.2 원자적 커밋과 트랜잭션 라이프사이클

- **커밋 (`TxnManager::Commit`)**:
  1. `WalManager::LogCommit(txn_id, sync_wal)` 호출 -> `CommitTxn` 프레임을 `pending_buf_`에 적재하고 즉시 파일 디스크립터로 write.
  2. `DbConfig::sync_wal_on_commit == true`(기본값)이면 `FlushFileBuffers`(Windows) 또는 `fsync`(POSIX)로 WAL을 영속 매체까지 동기화합니다.
  3. WAL flush 성공 후 인메모리 상태를 `TxnState::Committed`로 전이하고 `undo_log`를 해제합니다. 따라서 **크래시 시 WAL에 유효한 `CommitTxn` 프레임이 완전히 기록·체크섬 통과되었느냐**가 커밋 여부의 단일 기준(Commit Point)이 됩니다.
- **실행 중 롤백 (`TxnManager::Rollback` / `ROLLBACK`)**:
  1. 트랜잭션의 `undo_log`를 **역순(`rbegin -> rend`)** 으로 순회하며 버퍼 풀의 대상 페이지 오프셋에 `old_bytes`를 복원하고 Dirty 마킹합니다. 논리 항목(B+Tree 리프 연산, `SlotInsert`)은 `old_bytes` 대신 §3.2 의 역연산으로 되돌립니다.
  2. `AbortTxn` WAL 프레임을 기록하고 상태를 `Aborted`로 변경합니다. DDL 롤백 가능성이 있으므로 카탈로그를 재로드(`catalog->Load()`)합니다.
- **Auto-Commit vs 명시적 트랜잭션**:
  - `BEGIN` / `Database::BeginTransaction()` 밖의 `Database::Execute()`는 단일 문 단위 Auto-Commit으로 동작하며, 실패 시 해당 문장 전체가 즉시 `Rollback`됩니다.
  - 명시적 트랜잭션 내 문장이 실패할 경우 해당 에러가 호출자에게 반환되며, 트랜잭션 자체는 활성 상태로 남아 사용자가 `ROLLBACK`하거나(`~Transaction()` 소멸 시 자동 롤백) 다른 작업을 이어갈 수 있습니다.

### 5.3 ARIES 스타일 3단계 크래시 복구 (`Database::Open` -> `RecoverFromWal`)

비정상 종료 후 재오픈 시 `Database::Open()`은 버퍼 풀과 카탈로그를 로드하기 전에 다음 절차를 실행합니다:

1. **WAL 테일 검증, 손상 감지 및 찢긴 테일 절단 (`WalManager::ReadAndRecover`)**:
   - `CNWL` 매직과 버전(`1` ~ `3`) 확인 후, 오프셋 `16`부터 순차적으로 프레임을 읽습니다. 읽는 동안 **방금 읽은 프레임의 `lsn` 과 `txn_id` 를 들고 가야** 합니다 — 생략 비트가 선 프레임은 그 값을 이어받습니다(§3.2).
   - 파일 끝(EOF)에서 발생한 미완성 프레임(헤더 `< 8B` 또는 페이로드 미달 — 정상 크래시 중 찢긴 쓰기)은 직전 프레임 끝(`valid_bytes`)까지만 유효 로그로 채택하고 `std::filesystem::resize_file`로 테일을 조용히 절단(`truncated_corrupt_tail = true`)합니다.
   - 반대로 **완전한 프레임 뒤에 후속 바이트/프레임이 존재하는데도 중간 프레임에서 `payload_len` 범위 초과 또는 CRC-32 불일치가 발생한 경우**(`corrupt_interior_frame = true`)에는 후속 커밋 트랜잭션이 조용히 유실되는 것을 막기 위해 기본 설정(`DbConfig::allow_corrupt_wal_truncation == false`)에서 `ErrorCode::CorruptedData`로 오픈을 거부하고 오프셋·CRC·유실 위험 `txn_id` 목록을 반환합니다. (명시적으로 `allow_corrupt_wal_truncation = true`를 설정한 경우에만 경고 로그 출력 후 절단 복구)
2. **Pass 1 — Analysis & 용량 확보**:
   - 유효 레코드를 스캔하여 `CommitTxn`이 존재하는 `committed` 트랜잭션 집합을 구성하고, `PageDelta` / `PageInit` / `BTreeLeafInsert` / `BTreeLeafDelete` / `SlotInsert`가 참조한 최대 `page_id + 1`만큼 `.cdb` 파일을 0-초기화 확장(`DiskManager::EnsurePageCapacity`)합니다.
3. **Pass 2 — Redo (순방향 LSN)**:
   - 모든 `PageImage` / `PageDelta` / `PageZeroFill` / `PageInit` / `FreePage` 레코드를 순방향으로 재적용합니다. `PageImage` 는 `PageInit` 과 같은 방식으로 **디스크를 읽지 않고** 8KB 를 통째로 씁니다 — 그 페이지가 반만 쓰인 채 남아 있을 수 있고, 그걸 고치는 것이 이 레코드가 있는 이유입니다(§3.3). 이 레코드 뒤에 오는 같은 페이지의 좁은 레코드들은 그 위에 LSN 순서로 올라가고, 그때는 체크섬이 다시 맞아 있으므로 `ReadPage` 가 통과합니다. `PageZeroFill` 은 후 이미지를 싣지 않으므로 `[offset, offset + data_len)` 을 `0x00` 으로 채웁니다(§3.2). `PageInit`은 디스크의 현재 이미지를 읽지 않고 8KB 버퍼를 `0x00`으로 채운 뒤 페이로드 `data_len` 바이트를 올립니다(§3.2) — 페이지를 처음부터 만드는 레코드이므로 덧칠이 아니라 통째 쓰기이고, 그래서 몇 번 다시 돌려도 결과가 같습니다. (`free_pages` 추적 갱신 포함) `BTreeLeafInsert` / `BTreeLeafDelete` / `SlotInsert`는 멱등 적용기로 재적용하며, 대상 페이지의 종류나 기하(`key_size`, `row_stride`, `capacity`)가 레코드와 다르면 조용히 넘기지 않고 `ErrorCode::CorruptedData`로 멈춥니다 — 넘기면 인덱스나 행이 반쯤 적용된 상태로 열립니다.
4. **Pass 3 — Undo (역방향 LSN)**:
   - 전체 레코드를 역순으로 훑어 **`txn_id`가 `committed` 집합에 없는(`Uncommitted` / `Aborted`)** `PageDelta` · `PageZeroFill` 의 `old_bytes`를 복원하고, 미커밋 `PageInit` 페이지는 프리 리스트 집합에 반환합니다. `PageImage` 는 커밋 여부와 무관하게 **되돌리지 않습니다**(§3.2). 미커밋 `BTreeLeafInsert` / `BTreeLeafDelete`는 역연산(삽입이었으면 삭제, 삭제였으면 삽입)으로 되돌리고, 미커밋 `SlotInsert`는 점유 비트를 내리고 슬롯 본문을 `0x00`으로 채워 되돌립니다(§3.2). 이후 `DiskManager::RebuildFreeList`로 `free_page_head` 체인을 디스크에 재구성합니다.
5. **동기화 및 새 세션 시작**:
   - `disk.Sync()`로 `.cdb`를 디스크에 내리고, `FileHeaderPage::next_txn_id`가 `replay.max_txn_id + 1` 이상이 되도록 보정한 뒤, `.cdb.wal`을 초기 16B 헤더 상태로 리셋(`wal.Reset()`)합니다.

### 5.4 체크포인트 & 정상 종료

- `Database::Checkpoint()`: 버퍼 풀의 모든 Dirty 페이지를 `.cdb`에 기록·`FlushFileBuffers`/`fsync` 동기화(`BufferPoolManager::FlushAllDirty`)합니다. 활성 세션 트랜잭션이 없으면 `.cdb.wal`을 절단 리셋하고, 활성 세션 트랜잭션이 있으면 WAL을 `fsync` 플러시만 수행합니다.
- `Database::Close()`: 미커밋 세션 트랜잭션이 남아 있으면 자동 롤백한 뒤, Dirty 페이지 전체 플러시 및 WAL 리셋 후 파일 핸들을 닫습니다.

---

## 6. 동시 접근 모델 & 격리 수준 (Concurrency & MVCC)

### 6.1 프로세스 내 스레드 안전성 (`Thread-Safe Embedded`)

| 컴포넌트 | 동기화 수단 | 동작 설명 |
| :--- | :--- | :--- |
| `Database` 공개 API | `std::shared_mutex` (`Impl::mu`) | `SELECT` · `EXPLAIN(SELECT)` · `Stats` · `TableNames` · `GetTableSchema` · `Inspect*` 는 공유 락(`shared_lock`), DML · DDL · `VACUUM` · `CHECKPOINT` · `Close` 는 배타 락(`unique_lock`) 획득 |
| 하위 스토리지 매니저 | 개별 `std::mutex` + `std::atomic` | `DiskManager::io_mu_`, `WalManager::mu_`, `BufferPoolManager::mu_`, `TxnManager::mu_` 및 락-프리 카운터 보유 |

- 다수의 스레드에서 읽기 전용 질의(`SELECT` / `EXPLAIN`)를 `std::shared_lock` + WAL-free 스냅샷(`TxnManager::BeginReadOnlySnapshot`)으로 **완전 병렬 실행**할 수 있으며, `BufferPoolManager` 와 원자적 통계 카운터는 TSan 검증하에 스레드 안전합니다. 다수의 `Transaction` 핸들도 각자의 MVCC 스냅샷을 유지한 채 교차 실행할 수 있습니다.

### 6.2 Snapshot Isolation & First-Committer-Wins

- **스냅샷 정의 (`TxnManager::Begin`)**:
  `snap.xmax = tid` (시작 시 발급받은 자신의 ID), `snap.active_at_start` = 시작 시점에 진행 중(`Active`)이던 다른 `txn_id` 집합.
- **가시성 판정 (`TxnManager::IsVisible`)**:
  튜플 버전이 보이려면 다음 두 조건을 모두 만족해야 합니다:
  1. `IsTxnVisible(hdr.xmin)` == `true`
  2. `IsTxnVisible(hdr.xmax)` == `false` (삭제/만료 트랜잭션이 아직 보이지 않거나 롤백됨)
  여기서 `IsTxnVisible(xid)`는 `xid == self_txn_id`이거나, `xid < snap.xmax && xid ∉ snap.active_at_start && GetState(xid) == Committed`일 때만 `true`입니다.
- **쓰기 충돌 감지 (`TxnManager::CheckWritable`)**:
  `UPDATE` / `DELETE` 시 대상 행의 `hdr.xmax`를 검사해 아래 경우 즉시 `ErrorCode::WriteConflict` (`10`)를 반환합니다:
  - 현재 트랜잭션이 이미 수정/삭제한 행
  - 다른 활성(`Active`) 트랜잭션이 수정/삭제 중인 행 (Lock Wait 대신 즉시 Fail-Fast)
  - 현재 스냅샷 시작 이후에 다른 트랜잭션(`hdr.xmax >= snap.xmax` 또는 `hdr.xmax ∈ snap.active_at_start`)이 먼저 커밋하여 만료시킨 행 (**First-Committer-Wins**)
- **Unique / Primary Key 동시 삽입 보호**:
  `CheckUniqueConstraints`는 스냅샷상 보이는 키뿐 아니라 **다른 활성(미커밋) 트랜잭션이 삽입해 둔 키(`state == Active && xmax == 0`)** 도 충돌로 간주해 `UniqueViolation`을 반환합니다.

### 6.3 프로세스 간 동시 접근 (File Sharing 정책)

- **Windows**:
  - 기본 쓰기 모드(`read_only == false`): `.cdb`와 `.cdb.wal` 모두 `CreateFileW(..., GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ, ...)`로 열려 단일 라이터만 허용됩니다.
  - 읽기 전용 모드(`DbConfig::read_only = true`): `GENERIC_READ` + `FILE_SHARE_READ | FILE_SHARE_WRITE` + `OPEN_EXISTING`으로 열리며, 동시 다중 리더(및 미복구 WAL 프레임이 없는 상태의 동시 조회)를 허용하고 모든 쓰기/DDL/`VACUUM`/`Checkpoint`를 거부합니다.
- **Linux / macOS**:
  - 기본 쓰기 모드: `open(..., O_RDWR | O_CREAT, 0644)` 후 `flock(fd, LOCK_EX | LOCK_NB)` 배타 잠금 획득.
  - 읽기 전용 모드(`read_only = true`): `open(..., O_RDONLY)` 후 `flock(fd, LOCK_SH | LOCK_NB)` 공유 잠금 획득(미복구 WAL 프레임 존재 시 안전 거부).

---

## 7. SQL 범위 및 에러 코드 체계

### 7.1 지원 SQL 문법 요약

> **문법–테스트 동기화 규약**: 본 절에 기재된 모든 문법·연산자·유지보수 명령은 `tests/test_canondb.cpp` 및 `tools/verify_format.py` 에 대응 테스트가 존재해야 하며, 반대로 테스트로 고정되지 않은 문법은 본 절에 추가하지 않습니다.

- **DDL**
  - `CREATE TABLE [IF NOT EXISTS] <tbl> (<col_def>, ... [, <table_constraint>])`
    - `<col_def>` = `<col> <TYPE> [NOT NULL] [PRIMARY KEY] [UNIQUE] [DEFAULT <lit>] [REFERENCES <tbl2>(<col2>) [ON DELETE {CASCADE | SET NULL}]] [CHECK (<pred>)]`
    - `<table_constraint>` = `[CONSTRAINT <name>] CHECK (<pred>)`
    - `ON DELETE` 를 생략하면 `RESTRICT` 입니다. `ON UPDATE` 는 지원하지 않습니다.
  - `CREATE [UNIQUE] INDEX [IF NOT EXISTS] <idx> ON <tbl> (<col1>[, <col2>...])` (`sum(storage_bytes) <= 256`)
  - `CREATE VIEW <view> AS <SELECT ...>`
  - `ALTER TABLE <tbl> ADD COLUMN <col> <TYPE> [NOT NULL] [DEFAULT <lit>]`, `ALTER TABLE <tbl> DROP COLUMN <col>`, `ALTER TABLE <tbl> RENAME COLUMN <old> TO <new>`
  - `DROP TABLE [IF EXISTS] <tbl>`, `DROP INDEX [IF EXISTS] <idx>`, `DROP VIEW <view>` (`IF EXISTS` 미지원), `TRUNCATE [TABLE] <tbl>`
- **유지보수**: `VACUUM`, `ANALYZE [<table>]`, `CHECKPOINT`
  - `ANALYZE` 는 표 행수와 인덱스 엔트리·NDV·NULL 수를 모읍니다. 데이터 페이지는 읽기만 하고, 쓰는 것은 모은 값을 담은 **카탈로그 한 군데** 뿐입니다. 그 쓰기는 다른 DDL 과 똑같이 받은 문장의 트랜잭션에서 나가므로 `VACUUM` 과 달리 **트랜잭션 안에서도 돌아갑니다**. `ANALYZE` 는 모든 표, `ANALYZE t` 는 그 표 하나입니다.
  - 세는 기준은 `TupleHeap::ScanVisible` 입니다 — **읽기 전용 스냅샷에서 보이는 행**. 통계가 없을 때 계획기가 쓰는 어림값은 힙 체인을 훑어 `alive_count` 를 더한 것으로, 그것은 살아 있는 **버전** 수입니다. MVCC `UPDATE` 가 옛 버전을 남기므로 100행을 두 번 갱신하면 어림값은 `300` 이고, `ANALYZE` 한 번이면 `100` 이 됩니다.
  - 모은 통계는 카탈로그 블롭의 선택 구역 `TSTA` · `ISTA`(§2.2) 로 **파일에 남습니다** — 닫고 다시 열어도 살아 있고, 다시 연 뒤의 첫 질의부터 그 값으로 계획합니다. `VACUUM` 이 모은 통계도 같은 자리에 들어갑니다.
  - **늙는 것과 안 늙는 것이 다릅니다.** 표 행수(`row_count`)는 커밋된 `INSERT` · `DELETE` 가 정확히 더하고 뺍니다 — 행 수를 이미 알고 있으므로 다시 세지 않습니다. `UPDATE` 는 행 수를 바꾸지 않고, `TRUNCATE` 는 통계를 비웁니다. 되돌린 트랜잭션이 올려 둔 몫은 `ROLLBACK` 과 **실패한 문장** 에서 그만큼 빠지고(통계는 WAL 이 되돌려 주지 않는 메모리 값입니다), 미커밋 DDL 때문에 카탈로그를 다시 읽을 때도 살아 있는 통계는 그대로 넘어갑니다.
  - 반면 **인덱스 통계(`entry_count` · `ndv` · `null_count`)는 늙습니다.** DML 이 건드리지 않으므로 다음 `ANALYZE` 나 `VACUUM` 까지 데이터와 벌어집니다. 어림값이라 답이 틀리지는 않지만 계획이 나빠질 수 있습니다. `entry_count` 만 따라 올리는 길은 **일부러 택하지 않았습니다** — `ndv` 가 그대로면 `entry_count ÷ ndv` 가 새 키의 분포에 따라 좋아지기도 나빠지기도 하고, `ndv` 를 정확히 유지하려면 넣는 키가 이미 있었는지 알아야 해서 비유일 인덱스에는 탐색이 한 번 더 듭니다. 그래서 어느 데이터베이스도 유지하지 않고 다시 표본을 뜹니다. 자동으로 다시 거두는 장치(PostgreSQL 의 autovacuum 같은 것)는 없습니다 — SQLite 의 `ANALYZE` 와 PostgreSQL 의 수동 `ANALYZE` 와 같은 규칙입니다.
  - 전에는 통계를 켜는 길이 `VACUUM` 하나뿐이었습니다 — 계획을 돕는 값을 얻으려고 죽은 버전을 걷어내고 WAL 을 자르고 파일을 줄이는 **쓰기 작업** 을 같이 해야 했고, 트랜잭션 안에서는 아예 할 수 없었습니다. 두 문장이 같은 함수(`CollectStatsForTable`)를 씁니다.
- **DML**: `INSERT INTO <tbl> [(cols...)] VALUES (...), ...`, `UPDATE <tbl> SET col = <expr>, ... [WHERE <pred>]`, `DELETE FROM <tbl> [WHERE <pred>]`
- **질의**: `[WITH <name> [(cols...)] AS (<SELECT ...>) [, ...]] SELECT [DISTINCT] <item>, ... [FROM <tbl> [alias] [<join> ...]] [WHERE <pred>] [GROUP BY <cols>] [HAVING <pred>] [UNION ALL SELECT ...] [ORDER BY <col1> [ASC|DESC], ...] [LIMIT <n>] [OFFSET <m>]`, `EXPLAIN <SELECT ...>`
  - `FROM` 절은 생략할 수 있습니다 (`SELECT 1 + 2 * 3 AS calc`).
  - **조인**: `INNER JOIN`, `LEFT [OUTER] JOIN`, `RIGHT [OUTER] JOIN`, `FULL OUTER JOIN`, `CROSS JOIN`. 세 개 이상의 테이블을 연쇄할 수 있습니다. `NATURAL JOIN` 과 잘못 놓인 조인 수식어(`INNER JOIN b LEFT ON ...`)는 `SyntaxError` 로 **거부**합니다.
  - **집계 함수**: `COUNT(*)`, `COUNT(col)`, `SUM`, `AVG`, `MIN`, `MAX`. 인자에 산술식을 쓸 수 있습니다(`SUM(e.salary + 100)`). `SELECT` 와 `HAVING` 양쪽에서 지원합니다.
  - **산술**: `+`, `-`, `*`, `/`, `%`, 단항 `-`. `SELECT` 항목, `WHERE`, `HAVING`, `UPDATE SET`, 집계 인자에서 쓸 수 있습니다.
  - **스칼라 함수**: `UPPER`, `LOWER`, `TRIM`, `SUBSTR(s, start, len)`, `LENGTH`, `CAST(<expr> AS <TYPE>)`, `COALESCE`, `NOW()`, `CURRENT_TIMESTAMP`
  - **조건식**: `CASE WHEN <pred> THEN <expr> [WHEN ...] [ELSE <expr>] END`
  - **서브쿼리**: `SELECT` 항목의 스칼라 서브쿼리, `[NOT] IN (<SELECT ...>)`, `[NOT] EXISTS (<SELECT ...>)`
  - **비교·논리 연산자**: `=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, `[NOT] BETWEEN ... AND ...`, `[NOT] IN (<lit>, ...)`, `[NOT] LIKE <pattern>` (`%`, `_` UTF-8 지원, `'x%'` 접두 인덱스 범위 최적화), `AND`, `OR`, `NOT`, `IS [NOT] NULL`
  - `GROUP BY` 와 `ORDER BY` 의 컬럼에는 `t.col` 처럼 테이블 수식어를 붙일 수 있습니다.
- **트랜잭션 제어**: `BEGIN [TRANSACTION]`, `COMMIT`, `ROLLBACK`

**외부 조인의 이력**: 한때 `FROM a LEFT JOIN b` 의 `LEFT` 가 테이블 별칭으로 삼켜져 조용히 `INNER JOIN` 으로 처리되었습니다. 짝 없는 왼쪽 행이 결과에서 사라져도 호출부가 알 수 없었습니다. 지금은 외부 조인을 실제로 구현했고, 별칭으로 삼켜지는 경로는 `CanonOuterJoinRejectionTest` 가 잘못 놓인 수식어를 거부하는 것으로 막고 있습니다.

**파서가 받지만 본 절에 올리지 않은 것**: 위 동기화 규약에 따라, 테스트로 고정되지 않은 문법은 지원 범위로 기재하지 않습니다. 현재 그런 것은 중복을 제거하는 평문 `UNION`(`ALL` 없는 형태)과 스칼라 함수 `ABS`·`IFNULL`·`NULLIF` 입니다. 테스트가 붙으면 본 절로 올립니다.

### 7.2 표준 상태/에러 코드 (`ErrorCode` / `canon_status_t`)

| 코드 | 이름 | 주요 발생 상황 |
| :--- | :--- | :--- |
| `0` | `Ok` / `CANON_OK` | 성공 |
| `1` | `InvalidArgument` | 빈 경로, 컬럼 개수 불일치, 페이지 용량 초과 |
| `2` | `IoError` | 파일 오픈/읽기/쓰기/동기화 실패 |
| `3` | `CorruptedData` | 매직 불일치, 페이지 크기 정렬 오류, 헤더/카탈로그 CRC 불일치 |
| `4` | `NotFound` | 존재하지 않는 테이블/컬럼/페이지 |
| `5` | `AlreadyExists` | 중복 테이블/인덱스 생성 |
| `6` | `TypeMismatch` | 암묵적 캐스팅 시도(예: 정수 컬럼에 문자열, `UINT64`에 음수) |
| `7` | `ValueTooLong` | `CHAR(N)` 바이트 한계 초과 |
| `8` | `ConstraintViolation` | `NOT NULL` 위반, 인덱스 키 `NULL` |
| `9` | `UniqueViolation` | `PRIMARY KEY` / `UNIQUE` 중복 |
| `10` | `WriteConflict` | MVCC Snapshot Isolation 쓰기 충돌 |
| `11` | `SyntaxError` | SQL 문법 오류 및 허용되지 않은 가변 타입(`VARCHAR`/`TEXT` 등) 지정 |
| `12` | `TransactionError` | 비활성 트랜잭션 커밋/롤백, 중첩 `BEGIN` |
| `13` | `Closed` | 닫힌 `Database` 핸들 사용 |
| `14` | `InternalError` | 버퍼 풀 전원 핀 고갈 등 내부 오류 |

---

## 8. 현재 설계의 의도적 경계 (Known Scope Boundaries)

향후 엔진 확장 및 상용 Studio 연동 시 참고할 현재 v0.1.0의 범위입니다:

1. **Page 0 메타 갱신**: `FileHeaderPage`의 `page_count`, `next_txn_id`, `catalog_page_id` 업데이트는 WAL 델타가 아닌 Page 0 직접 쓰기(`DiskManager::UpdateHeader`)로 처리됩니다.
2. **죽은 튜플 슬롯 & 미사용 페이지 회수 (`Free List` / `VACUUM` / `Shrink`)**: `ROLLBACK`, `UPDATE`/`DELETE` 커밋(활성 스냅샷 경과 시), `DROP TABLE`/`DROP INDEX` 시 만료된 LOB/테이블/인덱스 페이지는 `FileHeaderPage::free_page_head` 단방향 프리 리스트로 반환됩니다. `VACUUM;` 또는 `Checkpoint()` 수행 시 `SafeVacuumHorizon()`을 기준으로 만료된 죽은 튜플 슬롯의 인덱스 엔트리를 먼저 제거(B+Tree 병합 및 빈 루트/리프 회수 포함)하고 점유 비트를 해제해 이후 `INSERT`가 빈 슬롯을 즉시 재사용하며, 모든 슬롯이 빈 `TupleData` 페이지는 체인에서 분리해 프리 리스트로 반환하고 말미의 연속된 `Free` 페이지를 `DiskManager::ShrinkTrailingFreePages`로 물리 절단합니다. (`TupleData` 페이지 간 슬롯 이동 컴팩션 대신 고정 스트라이드 비트맵 제자리 재사용 방식을 사용합니다.)
3. **인덱스 엔트리 수명주기**: 일반 `DELETE`/`UPDATE`는 MVCC 스냅샷 가시성 보호를 위해 힙 튜플의 `xmax`만 갱신하고 인덱스 엔트리를 즉시 지우지 않으며, `VACUUM;` 또는 `Checkpoint()` 시 `SafeVacuumHorizon()`을 지난 죽은 버전들의 인덱스 엔트리를 일괄 제거하고 `BTreeIndex::Remove`가 형제 노드 병합/재분배 및 빈 리프·루트 회수를 수행합니다. (`DROP TABLE`/`DROP INDEX` 시에는 해당 B+Tree 페이지 전체가 프리 리스트로 회수됩니다.)
4. **고정 폭 불변식과 `ALTER TABLE` 의 비용**: 모든 컬럼이 고정 폭이라는 불변식은 그대로입니다. 그래서 `ALTER TABLE ADD / DROP / RENAME COLUMN` 은 `row_stride` 가 바뀌는 제자리 변경을 할 수 없고, 테이블을 **새 페이지 체인으로 전부 재작성**하는 방식으로 처리합니다(인덱스를 비운 뒤 다시 채우고 카탈로그를 한 번 저장합니다). 비용이 행 수에 비례하므로 대용량 테이블에서는 가벼운 연산이 아니며, 변경 후 `row_stride` 가 슬롯 페이지 한도를 넘으면 `Row width after ALTER TABLE exceeds 8KB slotted-page limit` 로 거부합니다. (`CLOB`/`BLOB` 대용량은 20B 고정 `LobRef` 간접 포인터로 8KB `LobData` 체인에 저장하여 `TupleData` 의 고정 스트라이드를 유지합니다.)
