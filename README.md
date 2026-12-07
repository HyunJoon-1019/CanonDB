# CanonDB

[![Headers](https://github.com/HyunJoon-1019/CanonDB/actions/workflows/headers.yml/badge.svg)](https://github.com/HyunJoon-1019/CanonDB/actions/workflows/headers.yml)
[![Docs](https://github.com/HyunJoon-1019/CanonDB/actions/workflows/docs.yml/badge.svg)](https://github.com/HyunJoon-1019/CanonDB/actions/workflows/docs.yml)

> **포트폴리오 공개 저장소** — 공개 API 헤더, 문서, 검증 테스트만 포함합니다.
> 구현부(`src/`, `include/canondb/detail/`)는 공개하지 않으므로 이 저장소만으로는 빌드되지 않습니다.
> 코드 리뷰나 상세 내용이 필요하시면 이슈로 남겨주세요.

**C++20 고정 폭 임베디드 파일 RDBMS**

8KB 페이지, MVCC 스냅샷 격리, ARIES WAL 복구, B+Tree 인덱스를 바닥부터 직접 설계한 단일 파일 데이터베이스입니다. 모든 컬럼이 **고정 폭**이라는 제약을 끝까지 유지해, 슬롯 주소를 산술 한 번으로 구합니다.

```
공개 헤더      4개     907줄
내부 헤더     11개   1,615줄      ← 비공개
구현부        12개  16,044줄      ← 비공개
검증 테스트    3개   3,069줄      ← ctest 36 케이스, Debug · Release 전부 통과
독립 검증기    1개   1,498줄      ← 명세만 근거로 .cdb/.cdb.wal 를 파싱
드라이버      4종                  Python (DB-API 2.0) · Node · JDBC 4.2 · ODBC 3.8
원격 접속                          canondb_server (TCP · 토큰 인증 · 읽기 전용 모드)
```

---

## 왜 고정 폭인가

가변 길이 컬럼(`VARCHAR`, `TEXT`)을 허용하면 슬롯 배열을 포기하고 슬롯 디렉터리와 오버플로 페이지 체인이 필요해집니다. CanonDB 는 그 반대를 택했습니다. 테이블마다 `row_stride` 가 하나로 고정되므로 슬롯 `s` 의 주소가 다음 한 줄입니다.

```text
slot_addr  = page_base + 40 + bitmap_bytes + s * row_stride
row_stride = 24 (MvccHeader) + ceil(column_count / 8) + sum(col.storage_bytes)
```

슬롯 디렉터리도, 간접 참조도, 오버플로 체인도 없습니다.

| SQL 타입 | 저장 크기 | 물리 표현 |
|---|---|---|
| `INT32` · `INT64` · `UINT64` | 4 · 8 · 8 B | 리틀 엔디언 정수 |
| `FLOAT64` | 8 B | IEEE-754 `double` |
| `BOOL` | 1 B | `0` / `1` |
| `TIMESTAMP` | 8 B | UTC epoch 마이크로초 |
| `UUID` | 16 B | raw 128-bit |
| `CHAR(N)` | `2 + N` B | `uint16_t` 길이 접두 + N 바이트 (`1 <= N <= 4000`) |
| `CLOB` · `BLOB` | **20 B** | 고정 폭 `LobRef` 포인터 |

`VARCHAR` · `TEXT` · `VARBINARY` · `ANY` 와 암묵적 타입 변환은 **거부**합니다.

### 대용량 객체를 고정 폭으로 다루기

CLOB/BLOB 때문에 고정 폭 규칙을 깨지 않았습니다. 슬롯에 들어가는 것은 20바이트 `LobRef` 디스크립터뿐이고, 실제 바이트는 별도 `LobData` 페이지 체인에 있습니다.

```cpp
struct LobRef {
    uint32_t first_page_id;   // LobData 체인 시작
    uint64_t byte_length;     // 전체 길이
    uint32_t crc32;           // 스트림 전체 CRC
    uint32_t flags;
};  // 정확히 20바이트
```

읽을 때 네 가지를 독립적으로 확인합니다 — 체인 순환, 청크별 CRC, 전체 길이 일치, 스트림 CRC. 하나라도 어긋나면 조용히 잘못된 바이트를 돌려주는 대신 오류가 납니다.

---

## 설계

**MVCC 스냅샷 격리** — 모든 슬롯이 24바이트 `MvccHeader`(`xmin` / `xmax` / 이전 버전 링크)로 시작합니다. `UPDATE`/`DELETE` 충돌은 Lock Wait 없이 즉시 `WriteConflict` 로 실패합니다(First-Committer-Wins).

**ARIES 3-pass 복구** — Analysis(커밋 여부 판정 및 CRC 깨진 WAL 꼬리 절단) → Redo(LSN 순서대로 전진) → Undo(미커밋 변경 역순 복원). 힙·B+Tree·카탈로그 변경이 **모두** WAL 을 거칩니다. 인덱스가 WAL 밖에 있으면 복구 후 인덱스만 어긋나는데, 그 경로를 막아두었습니다.

**공간 회수** — 죽은 튜플 슬롯, 빈 `TupleData` 페이지, 빈 B+Tree 노드, 끊긴 LOB 체인을 `VACUUM` 이 프리 리스트로 회수하고, 파일 말미의 연속된 빈 페이지는 OS 파일 크기에서 물리 절단합니다. 인덱스 엔트리를 먼저 지운 뒤 슬롯을 비워 dangling RID 를 남기지 않습니다.

200행 `CHAR(100)` 테이블에 전체 `UPDATE` 를 20회 돌리면 MVCC 구 버전이 4,000개 쌓입니다.

```
200행 삽입 후          :  56 KB
전체 20회 UPDATE 후    : 632 KB
VACUUM 후              :  56 KB   ← 슬롯 4,000 · 튜플 페이지 68 · 인덱스 페이지 8 회수, 72페이지 절단
```

**SQL 범위** — DDL 은 `FOREIGN KEY`(`ON DELETE CASCADE` · `SET NULL`), 컬럼 `DEFAULT`, `CHECK` 제약, `CREATE VIEW`, `ALTER TABLE ADD` · `DROP` · `RENAME COLUMN` 까지 다룹니다. 질의는 `INNER` · `LEFT` · `RIGHT` · `FULL OUTER` · `CROSS JOIN` 과 세 테이블 이상 연쇄, CTE(`WITH`), `UNION ALL`, 스칼라 서브쿼리와 `IN` · `EXISTS`, `CASE WHEN`, 산술식, `UPPER` · `SUBSTR` · `CAST` · `COALESCE` 같은 스칼라 함수를 지원합니다. 전체 목록은 [명세 §7.1](docs/SPECIFICATION.md) 에 있습니다.

고정 폭 제약은 여기서도 값을 치릅니다. `row_stride` 가 테이블마다 하나로 고정되므로 `ALTER TABLE` 은 제자리 변경이 불가능하고, 테이블을 새 페이지 체인으로 전부 재작성합니다. 행 수에 비례하는 비용이고, 바뀐 `row_stride` 가 8KB 슬롯 페이지 한도를 넘으면 거부합니다.

명세에는 **테스트로 고정되지 않은 문법은 지원 범위로 적지 않는다**는 규약을 걸어 두었습니다. 그래서 파서가 받아들이더라도 테스트가 없으면 올리지 않습니다 — 지금 그런 것은 중복을 제거하는 평문 `UNION` 과 스칼라 함수 `ABS` · `IFNULL` · `NULLIF` 입니다. 문서가 구현보다 앞서 나가지 않게 하려는 장치입니다.

**순수 C11 ABI** — [`canon_c.h`](include/canondb/canon_c.h) 는 공개 함수 전부 핸들 기반이고 C++ 예외가 경계를 넘지 않습니다. CI 가 매 푸시마다 이 헤더를 **진짜 C11 로 컴파일해** 계약이 깨지지 않았는지 검사합니다. Python · Node · JDBC · ODBC 드라이버가 모두 이 한 겹 위에 붙어 있습니다.

**스레드 안전 임베디드** — `Database` 공개 API 는 단일 `recursive_mutex` 로 직렬화되고 하위 매니저가 각자 뮤텍스를 가집니다. 다중 스레드 트랜잭션 스트레스 테스트와 Clang ThreadSanitizer 잡이 CI 에 들어 있습니다. 동시성은 정확성 보장을 위한 것이고 처리량 확장을 위한 것이 아닙니다 — 프로세스 간 동시 쓰기는 지원하지 않습니다.

---

## 쓰는 모습

```cpp
#include "canondb/database.hpp"

auto open = canondb::Database::Open("app.cdb");
if (open.IsError()) return;                     // 예외를 던지지 않습니다
auto db = std::move(open).Value();

auto ddl = db->Execute(
    "CREATE TABLE sensor ("
    "  id INT64 PRIMARY KEY,"
    "  tag CHAR(32) NOT NULL,"
    "  reading FLOAT64,"
    "  payload BLOB)");
if (ddl.IsError()) return;

auto begun = db->BeginTransaction();
if (begun.IsError()) return;
auto txn = std::move(begun).Value();

const std::vector<canondb::Value> params{
    int64_t{1}, std::string{"pump-A"}, 12.5,
    canondb::BlobData{{0x89, 0x50, 0x4E, 0x47}}};

if (db->Execute(txn, "INSERT INTO sensor VALUES (?, ?, ?, ?)", params).IsError()) {
    (void)txn.Rollback();
    return;
}
(void)txn.Commit();
```

오류는 전부 `Result<T>` 로 돌아옵니다. 모든 공개 함수가 `[[nodiscard]]` 라서 호출부가 실패를 조용히 무시할 수 없고, C ABI 경계를 넘길 때 예외가 문제되지 않습니다.

위 예시는 이 저장소의 공개 헤더만으로 컴파일됩니다(링크는 구현부가 필요합니다). [verification/usage_example.cpp](verification/usage_example.cpp) 에 그대로 들어 있고, CI 가 매 푸시마다 문법 검사합니다.

---

## 외부 도구에서 실제로 붙여 보기 (DBeaver + JDBC 4.2)

드라이버가 "테스트를 통과한다" 와 "남의 도구가 아무것도 모른 채 붙여서 쓴다" 는 다른 이야기입니다. CanonDB 를 전혀 모르는 [DBeaver](https://dbeaver.io/) 에 JDBC 드라이버만 등록해서, 메타데이터 조회부터 LOB 읽기까지 어디까지 되는지 확인했습니다.

등록은 Generic 드라이버로 끝납니다. 클래스 `com.canondb.jdbc.CanonDriver`, URL 템플릿 `jdbc:canondb:{file}`, 그리고 jar 하나입니다.

| 드라이버 등록 | 드라이버 라이브러리 |
| :---: | :---: |
| ![드라이버 설정](docs/images/jdbc-01-driver-settings.png) | ![드라이버 jar](docs/images/jdbc-02-driver-library.png) |

붙이고 나면 DBeaver 가 자기 방식대로 카탈로그를 캐묻습니다. 테이블 · 컬럼 · 기본 키 · 유니크 키 · 인덱스가 전부 올라오고, **Data Types 노드에 CanonDB 의 열 가지 타입이 그대로 뜹니다** — `getTypeInfo()` 가 엔진의 타입 체계를 그대로 돌려주고 있다는 뜻입니다. DDL 탭은 받아온 메타데이터만으로 `CREATE TABLE` 문을 다시 조립해 보여주는데, `CHAR(128)` 의 길이와 `CONSTRAINT "__pk_artifacts_doc_id" PRIMARY KEY (doc_id)` 까지 복원됩니다.

| 내비게이터 메타데이터 | DDL 역조립 |
| :---: | :---: |
| ![메타데이터 트리](docs/images/jdbc-03-metadata-tree.png) | ![DDL 복원](docs/images/jdbc-04-ddl.png) |

데이터 쪽은 LOB 가 관건이었습니다. 슬롯에는 20바이트 `LobRef` 만 들어 있고 실제 바이트는 다른 페이지 체인에 있으니, JDBC `getClob()`/`getBlob()` 가 그 체인을 따라가 길이와 CRC 를 확인한 뒤 내보내야 합니다. 그리드에 `metadata_json`(CLOB)과 `binary_payload`(BLOB)가 내용 그대로 뜨고, `NULL BLOB` 행도 `[NULL]` 로 구분됩니다.

| 결과 그리드 | CLOB · BLOB 셀 |
| :---: | :---: |
| ![orders 그리드](docs/images/jdbc-05-orders-grid.png) | ![LOB 셀](docs/images/jdbc-06-lob-grid.png) |

마지막으로 DBeaver 의 SQL 편집기에서 조인 · 집계 · 정렬을 한 번에 돌려봤습니다.

```sql
SELECT d.dept_name, COUNT(*) AS emp_cnt, SUM(e.salary) AS payroll
  FROM departments d
  INNER JOIN employees e ON d.dept_id = e.dept_id
 GROUP BY d.dept_name
 ORDER BY payroll DESC;
```

![JOIN + GROUP BY](docs/images/jdbc-08-join-groupby.png)

5행이 `0.001s` 에 돌아옵니다. 메타데이터만으로 ER 다이어그램도 그려집니다.

<details>
<summary>ER 다이어그램 (메타데이터에서 자동 생성)</summary>

![ER 다이어그램](docs/images/jdbc-07-diagram.png)

</details>

JDBC 드라이버는 순수 C11 ABI 위에 JNI 로 얹혀 있습니다. 그래서 이 화면들은 드라이버만 검증하는 게 아니라, **엔진 → C ABI → JNI → JDBC → 남의 GUI** 까지 네 겹의 경계가 전부 맞물려 있다는 확인이기도 합니다.

---

## 성능 — SQLite 를 기준선으로 두기

자기 숫자만 적어 둔 벤치마크는 빠른지 느린지 알려 주지 않습니다. 그래서 같은 기계에서 같은 워크로드를 SQLite 3.53.0 에도 돌렸습니다. 공정하게 맞춘 것과 맞출 수 없는 것을 [benchmarks/canon_vs_sqlite.cpp](benchmarks/canon_vs_sqlite.cpp) 머리에 적어 두었습니다. 버퍼는 4 MB 로 동일(CanonDB 512 페이지 × 8 KB ↔ SQLite `cache_size=-4096`), users 1,000행 + orders 20,000행을 단일 트랜잭션으로 적재, 보조 인덱스 1개입니다. CanonDB 기본값이 `sync_wal_on_commit=true` 라 내구성이 맞는 상대는 `journal_mode=DELETE + synchronous=FULL` 쪽이고, 흔히 쓰이는 `WAL + synchronous=NORMAL` 도 참고로 함께 실었습니다.

| 항목 | CanonDB | SQLite (FULL) | SQLite (WAL) |
|---|---:|---:|---:|
| 21,000행 적재 (1 트랜잭션) | 113.5 ms | 11.1 ms | 10.0 ms |
| PK 포인트 조회 p50 / p95 | 0.007 / 0.007 ms | 0.022 / 0.023 ms | 0.003 / 0.003 ms |
| 범위 스캔 1,000행 p50 / p95 | 0.251 / 0.264 ms | 0.057 / 0.059 ms | 0.036 / 0.038 ms |
| 조인+집계 20k × 1k p50 / p95 | 12.82 / 14.92 ms | 3.53 / 3.63 ms | 3.49 / 3.55 ms |
| 적재 직후 로그 (WAL/저널) | 14,186 KB | 0 KB | 691 KB |

읽기는 같은 자리에 있습니다. PK 포인트 조회 0.007 ms 는 파일 락을 매번 잡는 `DELETE + FULL` 쪽보다 빠르고, 공유 메모리 wal-index 를 쓰는 WAL 쪽보다 두어 배 느립니다. 범위 스캔과 조인이 3~7배 느린 것은 실행기에 연산자 융합도 계획 재사용도 없는 구조에서 예상되는 폭입니다.

쓰기는 아직 10배 느립니다. SQLite 쪽도 매 행마다 `prepare` 를 다시 하게 해 보니 24.0 ms 였으므로, `Execute` 마다 SQL 을 재파싱하는 것만으로는 설명되지 않습니다. C++ API 에 준비된 문장 핸들이 없는 것 자체가 설계의 빈 곳이고, 아직 고치지 않았습니다.

### 기준선이 실제로 잡아낸 것

처음 재고 보니 **21,000행 적재에 WAL 이 486 MB** 쌓였습니다. 행당 23 KB 입니다. 자기 숫자만 봤다면 그냥 "적재 16,000 rows/sec" 로 적고 지나갔을 수치입니다.

원인은 B+Tree 로깅이었습니다. 힙 쪽 `PageDelta` 는 바뀐 바이트만 좁게 적는데, B+Tree 쪽은 *처음 달라진 바이트부터 마지막 달라진 바이트까지* 를 한 구간으로 적었습니다. 정렬된 리프 중간에 키를 끼우면 뒤쪽 엔트리가 통째로 밀리므로 그 구간이 페이지 절반쯤 되고, ARIES 를 위해 전·후 이미지를 둘 다 적으니 다시 두 배가 됩니다.

분할·병합이 없는 리프 삽입·삭제를 **논리 레코드**(`BTreeLeafInsert` · `BTreeLeafDelete`)로 바꿨습니다. 설계에서 재미있었던 지점은 **페이지 LSN 을 새로 두지 않았다**는 것입니다. 보통 논리 redo 는 멱등하지 않아서 "이 페이지가 이 레코드를 이미 반영했는가" 를 알 LSN 필드가 필요하고, 그건 디스크 포맷 변경입니다. 그런데 리프 엔트리는 `(key, RID)` 로 전순서가 매겨진 **집합**이므로, 삽입을 "이미 있으면 넣지 않음", 삭제를 "없으면 지우지 않음" 으로 정의하면 연산 자체가 멱등해집니다. 한 페이지 수정은 LSN 순서로만 일어나 디스크 이미지는 늘 그 페이지 레코드열의 접두사 상태이고, undo 는 같은 적용기의 역연산입니다. 덕분에 8KB 페이지 레이아웃은 그대로입니다.

| | 전 | 후 |
|---|---:|---:|
| 21,000행 적재 WAL | 486,070 KB | **14,186 KB** (34배 ↓) |
| 행당 WAL | ~23 KB | **~675 B** |
| 21,000행 적재 시간 | 1,318 ms | **113 ms** (11.6배 ↓) |
| SQLite(FULL) 대비 적재 | 113배 느림 | **10배 느림** |

읽기 수치는 그대로입니다 — 쓰기 경로만 바뀌었으니 당연합니다. 레코드 길이 공식과 페이로드 레이아웃, 멱등성 근거는 [명세 3.2](docs/SPECIFICATION.md) 에 적었고, [명세만 읽고 쓴 독립 검증기](verification/verify_format.py)가 같은 공식을 따로 재현해 대조합니다. 자체 검사가 `BTreeLeafInsert` 의 등장을 요구하므로 물리 로깅으로 되돌아가면 바로 깨집니다.

### 남은 10배를 조각으로 자르기

리프 로깅을 고친 뒤 남은 10배는 추측으로 두지 않고, 한 번에 한 가지씩 빼면서(인덱스, 문장당 행 수, 커밋 동기화) 각 조각의 비용을 차이로 뽑는 [삭감 벤치마크](benchmarks/insert_breakdown.cpp)를 따로 만들었습니다. 저장 경로 바닥 · 인덱스 유지 · 문장당 파싱으로 갈리고, WAL 쪽은 레코드 종류별로 행당 바이트까지 나옵니다. 처음 재었을 때는 저장 경로 바닥 42% · 인덱스 유지 44% · 문장당 파싱 21% 였습니다.

그 표가 가리킨 항목들을 차례로 걷어냈습니다. 앞의 둘은 같은 모양이었습니다 — `PageDelta` 는 ARIES 를 위해 전·후 이미지를 둘 다 실으니 **적는 구간 한 바이트가 로그 두 바이트**인데, 바뀐 자리만 적는 대신 통째로 적고 있었습니다.

하나는 카탈로그 페이지입니다. 저장할 때마다 8KB 를 통째로 실어서 레코드 하나가 16,417 B 였습니다. 테이블이 힙 페이지를 하나 얻을 때마다 불리는 함수라 21,000행 적재에서 128번 불렸고, 그 128번이 전부 같은 페이지 하나를 향했습니다. 실제로 달라지는 건 그 안의 32비트 정수 몇 개입니다.

다른 하나는 힙 페이지 헤더입니다. 행을 하나 넣을 때마다 `TuplePageHeader` 40바이트를 전·후로 적었는데, 실제로 바뀌는 것은 `alive_count` 하나고 한 페이지에 34행쯤 들어가니 거의 언제나 **낮은 바이트 한 개**입니다. 이쪽은 헤더만 따로 고치지 않고 힙의 모든 델타가 지나가는 한 함수 안에서 좁혔습니다. 호출자가 보내준 구간을 그대로 적지 않고 그 안에서 진짜 달라지는 만큼으로 다시 좁히니, 헤더뿐 아니라 슬롯 본문 · 점유 비트 · MVCC 헤더 · `LobRef` 수정이 모두 같은 길을 지나 함께 좁아집니다.

둘 다 `PageDelta` 가 이미 가지고 있는 `offset` 과 `data_len` 을 제대로 쓴 것뿐이라 **WAL 형식은 바뀌지 않았고**, 그래서 명세도 독립 검증기도 손대지 않았습니다. 좁히기가 세 군데(B+Tree 노드 · 카탈로그 · 힙)로 늘어나 함수 하나로 묶었습니다.

세 번째는 성격이 달랐습니다. 삽입은 **빈 슬롯** 에만 덮어쓰므로, 되돌릴 때 전 이미지가 필요하지 않습니다 — 점유 비트를 내리고 본문을 0 으로 채우면 그 슬롯은 다시 빈 슬롯입니다. 그런데 `PageDelta` 는 전·후를 둘 다 싣는 형식이라 빈 슬롯의 내용을 쓸데없이 한 번 더 적고 있었고, 거기에 점유 비트와 `alive_count` 가 각각 또 하나의 레코드였습니다. 삽입 한 건이 레코드 세 개였습니다.

그래서 리프 로깅과 같은 모양으로 논리 레코드 `SlotInsert`(WAL 타입 10)를 새로 두어, 세 레코드를 하나로 묶었습니다. 멱등성은 리프 삽입과 같은 근거로 성립합니다 — 슬롯 점유는 집합이고 삽입은 빈 슬롯만 겨냥하므로 레코드의 LSN 시점에 그 비트는 0 이었고, 디스크 이미지에 1 로 보이면 이미 적용된 것이니 건너뜁니다. 페이지 LSN 필드가 따로 필요하지 않습니다. **본문은 비교하지 않습니다** — 뒤따르는 `xmax` 델타가 정당하게 바꿔 놓을 수 있기 때문이고, `alive_count` 도 같은 이유로 비트맵에서 다시 셉니다.

네 번째는 `PageInit` 입니다. 페이지를 새로 만드는 시점에는 8KB 가 대부분 `0x00` 입니다 — 힙 페이지는 헤더 40 B 와 점유 비트맵, 첫 행 `row_stride` 까지가 내용이고 나머지 슬롯은 전부 비어 있습니다. 전 이미지가 아예 없는 레코드인데도 그 8KB 를 통째로 실었습니다. **뒤쪽 `0x00` 을 잘라** 앞부분만 싣고, 적용기가 8KB 를 `0x00` 으로 채운 뒤 그 앞부분만 올립니다.

처음 적어 둔 구상은 "헤더만 담는 레코드를 새로 만들거나 페이로드를 압축하자" 였는데 둘 다 하지 않았습니다. 뒤쪽 `0x00` 자르기는 **페이지 종류를 전혀 몰라도 되는** 변경이라, 다섯 군데 호출자(힙 새 페이지 둘 · LOB 청크 · 카탈로그 페이지 · B+Tree 새 노드)가 한 번에 같이 줄어듭니다. `payload_len = 25 + data_len` 공식이 그대로라 WAL 버전도 올리지 않았습니다 — `data_len = 8192` 로 적힌 옛 레코드도 같은 규칙으로 올바르게 적용됩니다.

| | 전 | 후 |
|---|---:|---:|
| 카탈로그 `PageDelta` 레코드 하나 | 16,417 B | **평균 83 B** |
| 페이지 헤더 `PageDelta` 레코드 하나 | 113 B | **35 B** |
| 삽입 한 건 (레코드 세 개) | 201 B | **82 B** (레코드 하나) |
| `PageInit` 레코드 하나 | 8,192 B (항상) | **평균 143 B** |
| 행당 WAL — 인덱스 없음 | 428 B | **83 B** (81% ↓) |
| 행당 WAL — PK + 보조 인덱스 | 698 B | **323 B** (54% ↓) |

인덱스를 끄면 WAL 의 **98%** 가 `SlotInsert` 하나로 모이고, 카탈로그 · 페이지 헤더 · `PageInit` 이 전부 행당 0 B 로 반올림됩니다. 남은 것은 레코드마다 붙는 33 B 머리말뿐입니다(`SlotInsert` 한 건 81 B 의 40%).

되돌아가는 것은 `CanonCatalogWalTest` · `CanonHeapWalTest` · `CanonSlotInsertWalTest` · `CanonPageInitWalTest` 가 막습니다. 상한만 걸면 "검사 대상이 없어서 통과" 가 될 수 있으므로, 먼저 그 레코드가 실제로 여러 번 적혔는지 세고 나서 가장 넓은 것에 상한을 둡니다. 고치기 전 코드로 되돌려 돌려 보면 각각 "가장 넓은 구간 8192 B", "통째로 적는 PageDelta 1,199건" 으로 실패합니다. 세 테스트 모두 롤백과 재시작 후 복구까지 함께 보는데, 전 이미지를 좁히거나 아예 빼는 것이 이 변경들의 유일한 위험한 곳이기 때문입니다.

#### 형식을 바꾸는 변경은 명세부터

세 번째는 WAL 형식이 바뀌는 변경이라 순서를 정해 두고 지켰습니다. **명세를 먼저 고치고, 독립 검증기를 구현이 아니라 명세 글을 보고 다시 쓰고, 그 다음 테스트를 돌립니다.** 구현을 보고 검증기를 쓰면 검증기가 구현의 거울이 되어 아무것도 잡아내지 못합니다.

이 순서에서 값이 하나 나왔습니다. 명세를 쓰다 보니 **빈 슬롯 불변식** — 점유되지 않은 슬롯의 본문 `row_stride` 바이트는 전부 `0x00` 이다 — 을 글로 적어야 했는데, 그게 전 이미지를 생략해도 되는 근거 전부였습니다. 구현만 보고 있었으면 암묵적으로 지나갔을 조건입니다. 그 다음 검증기에 그 불변식을 보는 **새 검사**(점유 비트가 0인 슬롯의 본문이 정말 0인지)가 생겼고, 결함 주입 13지점 × 5시나리오에서 통과했습니다.

`PageInit` 자르기에서도 같은 절차가 값을 냈습니다. 명세에 "기록하는 쪽은 뒤쪽 `0x00` 을 최대한 잘라야 한다 — `data_len > 0` 이면 마지막 바이트가 `0x00` 이 아니다" 를 **요구로** 적었더니, 자르기를 빼먹은 기록이 형식 위반이 되어 독립 검증기가 페이로드의 마지막 바이트만 보고 잡아냅니다. 성능 최적화가 형식 불변식이 되면 되돌아가는 것을 검증기가 막습니다.

#### 테스트가 노린 자리를 정말 때리는지

`PageInit` 자르기에서 제일 위험한 곳은 **밑에 무엇이 깔려 있어도 결과가 같은가** 입니다. 페이로드가 앞부분뿐이니, 적용기가 8KB 를 `0x00` 으로 채우지 않고 덧칠만 하면 그 자리에 살던 바이트가 뒤쪽에 남고 빈 슬롯 불변식이 깨집니다.

그 상황을 만드는 데 한 번 헛걸음을 했습니다. 처음에는 `DROP TABLE` 로 페이지를 프리 리스트에 돌리고 새 테이블이 같은 페이지를 받게 했는데, **적용기를 일부러 깨 놓아도 테스트가 통과했습니다**. 프리 경로가 비운 페이지를 `0x00` 으로 밀어 주기 때문이었습니다. 깨 보지 않았으면 "검사하고 있다" 고 착각한 채 넘어갈 자리였습니다. 그래서 복구 전 이미지의 그 페이지를 직접 쓰레기(`0xAB`)로 채웁니다 — 비우기 쓰기가 디스크에 닿기 전에 죽으면 실제로 그렇게 됩니다. 이제 적용기를 깨면 "페이지 10 슬롯 150 은 비어 있는데 본문이 0 이 아닙니다" 로 실패합니다.

새로 쓰는 회귀 테스트는 전부 이렇게 남깁니다 — **고치기 전 코드로 돌려 실패하는 것을 먼저 본 다음** 커밋합니다.

#### 준비된 문장: SQL 파싱이 적재 시간의 37%

`Execute(sql, params)` 는 매번 SQL 을 다시 파싱합니다. 같은 `INSERT` 를 21,000번 돌리면 파싱도 21,000번입니다. `Database::Prepare(sql)` 가 파싱 결과를 쥐고, 실행마다 파라미터만 다시 묶습니다.

다시 쓰는 것이 안전한 근거가 둘입니다. 파라미터 묶기가 AST 의 `bound_value` 자리에만 쓰므로 다시 묶으면 앞 실행의 값이 전부 덮이고, 실행기가 문장을 `const` 로 받아 읽기만 하므로 실행이 AST 를 고치지 않습니다. 문자열을 받는 `Execute` 와 핸들이 같은 뒷길을 지나게 떼어내서 두 길이 갈라질 여지를 없앴습니다. 낡은 계획으로 조용히 틀린 답을 낼 걱정도 없습니다 — 이름 해석은 실행할 때마다 카탈로그를 보므로, 테이블이 사라지면 그 실행이 오류로 떨어집니다.

**1행/문장을 그대로 두고 116.0 ms → 72.8 ms, 전체의 37.2% 입니다.** 이 값이 앞서 "문장당 고정 비용 22%" 로 재어 둔 것보다 큽니다. 그 값은 1행/문장을 100행/문장으로 바꿔 잰 것인데, 100행/문장도 **값 100벌을 여전히 파싱하고** 그만큼 긴 SQL 문자열을 만듭니다. 문장 수만 1/100 로 줄었을 뿐이었던 것입니다. 차이법으로 재는 값은 "무엇을 뺐는가" 를 정확히 적어 두지 않으면 이렇게 서로 다른 것을 재게 됩니다.

C ABI 의 `canon_prepare` 도 이름만 준비였고 `canon_step` 마다 다시 파싱했는데, 이제 로컬 세션에서는 이 핸들을 쥡니다 — Python · Node · JDBC · ODBC 네 드라이버가 같이 빨라집니다.

#### 인덱스 비용을 시간이 아니라 셀 수 있는 것으로

인덱스 두 개가 적재 시간의 절반 가까이를 가져가는데, WAL 에서 인덱스 논리 레코드가 쓰는 바이트는 행당 101 B 뿐입니다. "나머지는 탐색과 버퍼 고정일 것" 이라는 짐작을 시간으로 더 쪼개지 않고, **흔들리지 않는 것**을 셌습니다 — 버퍼 페이지 고정 횟수(변형 간 차이)와 적재가 끝난 파일에서 읽은 트리 기하.

| | 행당 버퍼 고정 |
|---|---:|
| 인덱스 없음 | 1.79 회 |
| PK 만 | 6.73 회 (+4.95) |
| PK + 보조 | 8.71 회 (+1.98 더) |

트리 높이는 둘 다 2 이니 내려가며 들르는 노드는 행당 4개뿐이고, 노드 안은 이분 탐색이라 키 비교가 36회입니다. **키 비교는 비용이 아니고**, 내려가는 것도 전부가 아닙니다 — 2.9회가 다른 데서 옵니다.

그러다 더 큰 것이 나왔습니다. **PK 인덱스의 리프 채움률이 50.7%** 입니다. 벤치마크의 `id` 는 0부터 차례로 올라가는 키라 삽입이 늘 맨 오른쪽 리프로 가는데, 끝에서조차 중간 분할과 똑같이 반으로 갈라고 있습니다. 끝 분할을 알아보게 고치면 PK 인덱스의 노드가 72개에서 40개 아래로 떨어지고, 노드 분할 델타(인덱스 둘일 때 WAL 의 34.7%)와 `PageInit`(8.4%)이 같이 줄어듭니다. 다음에 손댈 자리입니다.

위의 SQLite 비교 표는 리프 로깅을 고친 시점의 숫자입니다. 그 뒤로는 비교를 다시 돌리지 않았으므로 "10배" 에는 이번 다섯 가지 변경이 반영되어 있지 않습니다. 삭감 벤치마크에서 하나 배운 것도 적어 둡니다 — **WAL 바이트 수는 실행마다 한 바이트까지 같은데 시간은 10% 안에서 흔들리고, 그 폭이 조각 하나의 크기만 할 때도 있습니다.** 세 번 연속 실행에서 "PK 인덱스" 조각이 21.7 ms · 4.6 ms · 24.4 ms 로 나왔습니다. 그래서 조각별 표는 항목 사이의 서열을 보는 데까지만 쓰고, 어디를 고칠지는 흔들리지 않는 바이트 수로 정합니다.

파일 크기는 같은 잣대로 비교할 수 없습니다 — CanonDB 는 고정 폭, SQLite 는 가변 길이로 저장합니다. SQLite amalgamation 도 저장소에 넣지 않았습니다(`sqlite3.c` 하나가 9 MB). 비공개 저장소에서는 `-DCANON_SQLITE_DIR=<amalgamation 경로>` 를 주면 비교 타깃이 생기고, 주지 않으면 조용히 빠집니다. **이 공개 저장소에는 구현부가 없어 위 하네스가 빌드되지 않습니다** — 무엇을 어떻게 맞춰 재었는지 보여주기 위해 소스를 함께 올려두었습니다.

---

## 문서

| 문서 | 내용 |
|---|---|
| [docs/SPECIFICATION.md](docs/SPECIFICATION.md) | `.cdb` / `.cdb.wal` 바이트 오프셋, CRC-32 검증 범위, 컬럼 인코딩, MVCC 규약, 복구 절차, SQL 범위와 오류 코드 |
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | 타입 시스템, 페이지 포맷, MVCC 와 WAL 복구 개요 |

명세는 외부 도구가 그대로 파싱할 수 있을 만큼 바이트 단위로 적혀 있습니다. 실제로 [Canon Studio](https://github.com/HyunJoon-1019/CanonStudio) 의 헥스 인스펙터가 이 명세를 기준으로 페이지를 해석합니다.

## 검증

| 파일 | 내용 |
|---|---|
| [verification/test_canondb.cpp](verification/test_canondb.cpp) | 타입 거부, B+Tree 다단 분할, MVCC 격리, ARIES 복구, LOB 무결성, VACUUM 회수, BOM 처리, 스레드 스트레스, 외래 키와 `ALTER TABLE`, 외부 조인과 `NATURAL JOIN` 거부, CTE · 뷰 · `UNION ALL` · 서브쿼리, 그룹 커밋과 퍼지 체크포인트, 논리 WAL 레코드, 카탈로그·페이지 헤더 델타 폭, 힙 삽입 논리 레코드(`SlotInsert`)의 redo·undo·멱등성, `PageInit` 자르기와 0 채움, 준비된 문장 핸들, 바이트 리포트 회귀 |
| [verification/test_c_api.c](verification/test_c_api.c) | 순수 C 로 작성한 C ABI 계약 검증 |
| [verification/test_crash_injection.cpp](verification/test_crash_injection.cpp) | 지정 지점에서 프로세스를 죽이고 복구 불변식을 확인하는 결함 주입 |
| [verification/verify_format.py](verification/verify_format.py) | 명세만 근거로 `.cdb` · `.cdb.wal` 를 파싱하는 독립 검증기 |

### 판정 기준을 구현 밖에 두기

같은 코드로 쓰고 같은 코드로 읽는 왕복 테스트는, 구현이 명세와 전혀 다른 바이트를 써도 통과합니다. 그래서 포맷 검증은 **엔진 코드를 보지 않고 명세만 읽어 따로 쓴 파서**로 합니다. 헤더 CRC 범위, 카탈로그 직렬화, `row_stride` 계산, 페이지 수용량 불변식, B+Tree `max_keys` 공식과 `(key, RID)` 전순서, 8,172바이트를 넘는 LOB 청크 체인, WAL 프레임의 타입별 길이 공식을 문서에 적힌 그대로 재현해 실제 파일과 대조합니다. 이 검증기는 `ctest` 에 `CanonFormatVerifierPythonTest` 로 묶여 매번 돌아갑니다.

실제로 이 방식으로 세 가지를 잡았습니다. 크래시 복구 뒤 `VACUUM` 이 데이터 페이지 체인을 끊어 **같은 테이블이 순차 스캔 98행 · 인덱스 스캔 117행**으로 갈리던 문제, WAL 중간 프레임의 1비트 손상이 **커밋된 트랜잭션을 아무 말 없이 버리던** 문제, 그리고 회수된 `LobRef` 상태가 명세에 없어 외부 파서가 손상으로 오판하던 문제입니다. 지금은 셋 다 `CanonByteReportRegressionTest` 가 걸고 있고, WAL 손상은 오프셋 · LSN · `txn_id` · 저장/계산 CRC 를 담아 오픈을 거부합니다.

네 번째는 성능 쪽에서 나왔습니다. SQLite 기준선을 두고 나서야 B+Tree 리프 삽입이 바뀐 바이트 구간을 전·후 이미지로 적어 **행당 23 KB** 를 쌓고 있다는 게 보였습니다([성능](#성능--sqlite-를-기준선으로-두기)). 리프 연산을 논리 레코드로 바꿔 행당 ~675 B 로 줄였고, `CanonBTreeLogicalWalTest` 가 행당 WAL 상한 · 커밋 레코드 redo · 같은 WAL 재적용 멱등성 · 미커밋 레코드 크래시 undo · 프로세스 내 롤백 · 복합 키와 `CHAR` 파트 · 삭제 경로를 걸고 있습니다. 세 건은 바이트 단위 명세가, 이 한 건은 외부 기준선이 잡아낸 셈입니다.

그 기준선은 한 번 쓰고 버리지 않았습니다. 남은 격차를 조각으로 자르는 삭감 벤치마크를 만들어 두었고, 그 표가 다음 두 항목 — 카탈로그 페이지를 8KB 통째로, 힙 페이지 헤더를 40바이트 통째로 다시 적던 것 — 을 가리켰습니다([성능](#남은-10배를-조각으로-자르기)). 고친 뒤에는 `CanonCatalogWalTest` 와 `CanonHeapWalTest` 가 그 델타들의 폭에 상한을 걸어 되돌아가는 것을 막습니다. 벤치마크가 가리킨 자리를 고치고 나면 그 자리를 테스트로 묶어 두는 것이 여기서 정한 방식입니다.

CI 는 `windows-latest` · `ubuntu-latest` · `macos-latest` 에서 Debug · Release 로 빌드하고 ctest 36 케이스를 돌립니다. Release 에서는 벤치마크와 Python · Node 드라이버 테스트를, Windows Release 에서는 JDBC 네이티브 JAR 빌드와 JDBC 테스트를, 별도 잡에서 Clang ThreadSanitizer 빌드를 추가로 실행합니다. Node 드라이버 테스트는 `canondb_server` 를 띄워 TCP 로 붙어 엄격 타입 거부 · 트랜잭션 · 파라미터 바인딩 · LOB 왕복 · 토큰 인증 · 읽기 전용 거부를 세 플랫폼 모두에서 확인합니다. **이 공개 저장소에는 구현부가 없어 위 테스트가 빌드되지 않습니다** — 설계와 검증 범위를 보여주기 위해 함께 올려두었습니다.

---

## 라이선스

MIT — [LICENSE](LICENSE)

<sub>공개 저장소의 코드는 열람과 기술 검토 목적으로 제공됩니다.</sub>
