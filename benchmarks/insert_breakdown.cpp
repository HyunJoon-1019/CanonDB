// 적재 경로의 비용을 조각으로 나눠 재는 삭감 승산(ablation) 벤치마크.
//
// `canon_vs_sqlite` 가 "SQLite 보다 적재가 10배 느리다" 까지는 알려주지만,
// 그 10배가 어디서 오는지는 알려주지 않습니다. 이 프로그램은 같은 워크로드에서
// 한 번에 한 가지씩 빼면서(인덱스, 문장당 행 수, 커밋 동기화) 각 조각이
// 얼마를 먹는지 차이로 뽑습니다.
//
// 여기서 나온 수치가 docs/PERFORMANCE-TODO.md 의 근거입니다. 코드를 고친 뒤에는
// 이 프로그램을 다시 돌려 그 문서의 표를 갱신해 주세요.
//
//   cmake --build build --config Release --target insert_breakdown
//   ./build/Release/insert_breakdown.exe

#include "canondb/database.hpp"
#include "canondb/detail/wal.hpp"
#include "canondb/inspector.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <optional>
#include <cstdio>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <string>
#include <unordered_map>
#include <vector>

namespace fs = std::filesystem;
using namespace canondb;

namespace {

constexpr int kRows = 21000;
constexpr int kBatch = 100; // 다중 행 INSERT 변형에서 한 문장에 담을 행 수

// WAL 레코드 구성. "행당 WAL 428 B" 가 어느 레코드에서 오는지 보려고
// 커밋 직후의 .cdb.wal 을 그대로 다시 읽어 타입별로 바이트를 셉니다.
struct WalMixEntry {
    const char* type_name;
    uint64_t count = 0;
    uint64_t frame_bytes = 0;
};

/// 인덱스 유지 비용의 안쪽을 보는 데 쓰는, 적재가 끝난 파일에서 읽은 기하.
/// 시간은 실행마다 10% 씩 흔들리지만 이 숫자들은 흔들리지 않습니다.
struct IndexGeometry {
    std::string name;
    uint32_t height = 0;
    uint32_t total_nodes = 0;
    uint32_t leaf_nodes = 0;
    uint64_t total_entries = 0;
    uint16_t max_keys = 0;
    double leaf_fill = 0.0; // 리프 엔트리 / (리프 수 * max_keys)
};

struct Measurement {
    std::string name;
    std::string note;
    double ms = 0;
    uint64_t wal_bytes = 0;
    uint64_t buffer_misses = 0;
    // 버퍼 풀 고정 횟수(hit + miss). 인덱스 유지 비용이 로그 양이 아니라
    // 탐색과 페이지 고정이라는 짐작을, 흔들리지 않는 숫자로 바꿉니다.
    uint64_t buffer_pins = 0;
    std::vector<IndexGeometry> indexes;
    /// B+Tree 노드 페이지의 역할. PageDelta 가 리프에 적히는지 내부 노드에
    /// 적히는지는 삭감 방법이 전혀 달라서 따로 세어 둡니다.
    std::unordered_map<uint32_t, bool> btree_is_leaf;
    // 카탈로그 페이지를 향한 PageDelta 는 인덱스 노드 분할의 넓은 델타와
    // 성격이 전혀 달라서, 길이가 아니라 페이지 아이디로 갈라 봅니다.
    uint32_t catalog_page_id = kInvalidPageId;
};

void Remove(const fs::path& p) {
    std::error_code ec;
    fs::remove(p, ec);
    fs::path w = p;
    w += ".wal";
    fs::remove(w, ec);
    fs::path sn = p;
    sn += ".wal.snap";
    fs::remove(sn, ec);
}

double NowMs() {
    using clock = std::chrono::steady_clock;
    return std::chrono::duration<double, std::milli>(clock::now().time_since_epoch()).count();
}

// i 번째 행의 값. grp 을 흩어 놓아 보조 인덱스 리프의 중간 삽입이 실제로
// 일어나게 합니다 (끝에만 붙으면 B+Tree 비용이 비현실적으로 싸게 나옵니다).
int64_t GroupOf(int64_t i) {
    return (i * 7919) % 1000;
}

std::string RowLiteral(int64_t i) {
    char buf[96];
    std::snprintf(buf, sizeof(buf), "(%lld, %lld, %.6f)",
                  static_cast<long long>(i), static_cast<long long>(GroupOf(i)),
                  static_cast<double>(i) * 1.5);
    return buf;
}

/// `ddl` 로 스키마를 만들고 21,000행을 한 트랜잭션으로 넣으면서 시간을 잽니다.
/// `rows_per_stmt` 가 1 이면 행마다 Execute 를 한 번씩 부릅니다.
bool RunVariant(const fs::path& path,
                const std::vector<std::string>& ddl,
                int rows_per_stmt,
                bool sync_wal,
                Measurement& out,
                bool keep_files = false,
                bool use_prepared = false) {
    Remove(path);
    DbConfig cfg;
    cfg.sync_wal_on_commit = sync_wal;
    auto open = Database::Open(path, cfg);
    if (open.IsError()) {
        std::cerr << out.name << ": open 실패: " << open.Error() << "\n";
        return false;
    }
    auto db = std::move(open).Value();

    for (const auto& stmt : ddl) {
        auto r = db->Execute(stmt);
        if (r.IsError()) {
            std::cerr << out.name << ": DDL 실패: " << r.Error() << " / " << stmt << "\n";
            return false;
        }
    }

    const uint64_t wal_before = db->Stats().wal_bytes;
    const uint64_t miss_before = db->Stats().buffer_misses;
    const uint64_t pins_before = db->Stats().buffer_hits + db->Stats().buffer_misses;
    const double t0 = NowMs();

    if (auto b = db->Execute("BEGIN;"); b.IsError()) {
        std::cerr << out.name << ": BEGIN 실패: " << b.Error() << "\n";
        return false;
    }
    // 준비된 문장: SQL 을 한 번만 파싱하고 실행마다 파라미터만 다시 묶습니다.
    // 1행/문장일 때만 의미가 있어서 그 경우에만 씁니다.
    std::optional<PreparedStatement> prep;
    if (use_prepared) {
        auto pr = db->Prepare("INSERT INTO t VALUES (?, ?, ?);");
        if (pr.IsError()) {
            std::cerr << out.name << ": Prepare 실패: " << pr.Error() << "\n";
            return false;
        }
        prep.emplace(std::move(pr).Value());
        for (int64_t i = 0; i < kRows; ++i) {
            auto r = prep->Execute({Value{i}, Value{GroupOf(i)},
                                    Value{static_cast<double>(i) * 1.5}});
            if (r.IsError()) {
                std::cerr << out.name << ": 준비된 INSERT 실패: " << r.Error() << "\n";
                return false;
            }
        }
    }
    for (int64_t i = 0; !use_prepared && i < kRows;) {
        std::string sql = "INSERT INTO t VALUES ";
        const int64_t upto = (rows_per_stmt == 1)
                                 ? i + 1
                                 : (i + rows_per_stmt < kRows ? i + rows_per_stmt : kRows);
        for (int64_t j = i; j < upto; ++j) {
            if (j > i) sql += ", ";
            sql += RowLiteral(j);
        }
        sql += ";";
        auto r = db->Execute(sql);
        if (r.IsError()) {
            std::cerr << out.name << ": INSERT 실패: " << r.Error() << "\n";
            return false;
        }
        i = upto;
    }
    if (auto c = db->Execute("COMMIT;"); c.IsError()) {
        std::cerr << out.name << ": COMMIT 실패: " << c.Error() << "\n";
        return false;
    }

    out.ms = NowMs() - t0;
    out.wal_bytes = db->Stats().wal_bytes - wal_before;
    out.buffer_misses = db->Stats().buffer_misses - miss_before;
    out.buffer_pins = (db->Stats().buffer_hits + db->Stats().buffer_misses) - pins_before;

    // 적재가 끝난 상태의 인덱스 기하를 읽어 둡니다.
    if (auto sch = DatabaseInspector::InspectSchema(*db); sch.IsOk()) {
        for (const auto& ix : sch.Value().indexes) {
            auto bt = DatabaseInspector::InspectBTree(*db, ix.name);
            if (bt.IsError()) continue;
            const auto& t = bt.Value();
            IndexGeometry g;
            g.name = ix.name;
            g.height = t.height;
            g.total_nodes = t.total_nodes;
            g.total_entries = t.total_entries;
            uint64_t leaf_entries = 0;
            for (const auto& nd : t.nodes) {
                out.btree_is_leaf[nd.page_id] = nd.is_leaf;
                if (!nd.is_leaf) continue;
                ++g.leaf_nodes;
                leaf_entries += nd.key_count;
                g.max_keys = (std::max)(g.max_keys, nd.max_keys);
            }
            if (g.leaf_nodes != 0 && g.max_keys != 0) {
                g.leaf_fill = static_cast<double>(leaf_entries) /
                              (static_cast<double>(g.leaf_nodes) * g.max_keys);
            }
            out.indexes.push_back(std::move(g));
        }
    }

    if (auto fh = DatabaseInspector::InspectFileHeader(*db); fh.IsOk()) {
        out.catalog_page_id = fh.Value().catalog_page_id;
    }

    // Close() 는 체크포인트를 돌려 WAL 을 비웁니다. 레코드 구성을 보려면
    // 닫기 전에 .cdb.wal 을 그대로 떠 둬야 합니다.
    if (keep_files) {
        fs::path wal = path;
        wal += ".wal";
        fs::path snap = path;
        snap += ".wal.snap";
        std::error_code ec;
        fs::copy_file(wal, snap, fs::copy_options::overwrite_existing, ec);
        if (ec) {
            std::cerr << out.name << ": WAL 스냅샷 실패: " << ec.message() << "\n";
        }
    }

    db->Close();
    if (!keep_files) Remove(path);
    return true;
}

const char* WalTypeName(detail::WalRecordType t) {
    switch (t) {
        case detail::WalRecordType::BeginTxn: return "BeginTxn";
        case detail::WalRecordType::CommitTxn: return "CommitTxn";
        case detail::WalRecordType::AbortTxn: return "AbortTxn";
        case detail::WalRecordType::PageDelta: return "PageDelta";
        case detail::WalRecordType::Checkpoint: return "Checkpoint";
        case detail::WalRecordType::PageInit: return "PageInit";
        case detail::WalRecordType::FreePage: return "FreePage";
        case detail::WalRecordType::BTreeLeafInsert: return "BTreeLeafInsert";
        case detail::WalRecordType::BTreeLeafDelete: return "BTreeLeafDelete";
        case detail::WalRecordType::SlotInsert: return "SlotInsert";
        case detail::WalRecordType::PageZeroFill: return "PageZeroFill: 분할로 빈 구간";
        case detail::WalRecordType::PageImage: return "PageImage: 구간당 전 이미지";
    }
    return "?";
}

/// 프레임이 디스크에서 실제로 잡은 바이트. 명세 3.2 의 생략 비트 때문에
/// 타입과 data_len 만으로는 길이가 나오지 않으니, 다시 계산하지 않고 파서가
/// 알려준 것을 그대로 씁니다.
uint64_t FrameBytesOf(const detail::WalRecord& r) {
    return r.frame_bytes;
}

/// PageDelta 는 같은 타입이라도 쓰는 자리가 달라 비용 성격이 다릅니다
/// (슬롯 본문 / 점유 비트 / 페이지 헤더). 길이만으로는 못 가릅니다 — 델타를
/// 바뀐 구간만으로 좁힌 뒤로는 페이지 헤더 쓰임새도 1~2바이트로 줄어들어
/// 점유 비트와 길이가 같아졌습니다. 그래서 페이지 아이디와 오프셋으로 갈라
/// 봅니다. TuplePageHeader 는 40바이트이므로 [0,40) 안에 들어오는 델타가
/// 헤더 쓰임새이고, 인덱스 노드 분할처럼 넓은 델타는 여기 걸리지 않습니다.
const char* PageDeltaBucket(size_t data_len, uint16_t row_stride, uint32_t page_id,
                            uint32_t catalog_pid, uint16_t offset,
                            const std::unordered_map<uint32_t, bool>& btree_is_leaf) {
    if (page_id == catalog_pid) return "PageDelta: 카탈로그";
    if (static_cast<size_t>(offset) + data_len <= 40) return "PageDelta: 페이지 헤더";
    if (data_len == row_stride) return "PageDelta: 슬롯 본문";
    if (data_len == 1) return "PageDelta: 점유 비트 1B";
    if (data_len == 24) return "PageDelta: MVCC 헤더 24B";
    if (data_len == kPageSize) return "PageDelta: 전체 페이지 8KB";
    // 남은 것은 B+Tree 노드 수정입니다. 리프 분할과 내부 노드 분할·갱신은
    // 고치는 방법이 다르니 갈라 둡니다.
    auto it = btree_is_leaf.find(page_id);
    if (it != btree_is_leaf.end()) {
        return it->second ? "PageDelta: B+Tree 리프" : "PageDelta: B+Tree 내부 노드";
    }
    return "PageDelta: 그 외";
}

void PrintWalMix(const fs::path& wal_path, uint16_t row_stride, int rows,
                 uint32_t catalog_pid,
                 const std::unordered_map<uint32_t, bool>& btree_is_leaf) {
    auto rr = detail::WalManager::ReadAndRecover(wal_path);
    if (rr.IsError()) {
        std::cout << "    (WAL 재파싱 실패: " << rr.Error() << ")\n";
        return;
    }
    const auto& replay = rr.Value();
    std::vector<WalMixEntry> buckets;
    auto bump = [&](const char* name, uint64_t bytes) {
        for (auto& b : buckets) {
            if (std::string(b.type_name) == name) {
                b.count += 1;
                b.frame_bytes += bytes;
                return;
            }
        }
        buckets.push_back(WalMixEntry{name, 1, bytes});
    };
    uint64_t total = 0;
    // 전체 페이지 델타가 "한 페이지를 몇 번이고 다시 적는" 것인지 "새 페이지마다
    // 한 번씩" 인지는 삭감 방법이 전혀 달라서, 대상 페이지를 따로 세어 둡니다.
    std::vector<uint32_t> fullpage_pids;
    for (const auto& r : replay.records) {
        const uint64_t bytes = FrameBytesOf(r);
        total += bytes;
        if (r.type == detail::WalRecordType::PageDelta) {
            if (r.new_bytes.size() == kPageSize &&
                std::find(fullpage_pids.begin(), fullpage_pids.end(), r.page_id) ==
                    fullpage_pids.end()) {
                fullpage_pids.push_back(r.page_id);
            }
            bump(PageDeltaBucket(r.new_bytes.size(), row_stride, r.page_id, catalog_pid,
                                 r.offset, btree_is_leaf),
                 bytes);
        } else {
            bump(WalTypeName(r.type), bytes);
        }
    }
    std::cout << "    " << std::left << std::setw(30) << "레코드" << std::right
              << std::setw(9) << "건수" << std::setw(12) << "바이트"
              << std::setw(9) << "비중" << std::setw(11) << "행당" << "\n";
    for (const auto& b : buckets) {
        std::cout << "    " << std::left << std::setw(30) << b.type_name << std::right
                  << std::setw(9) << b.count << std::setw(12) << b.frame_bytes
                  << std::setw(8) << std::fixed << std::setprecision(1)
                  << (total ? 100.0 * static_cast<double>(b.frame_bytes) /
                                  static_cast<double>(total)
                            : 0.0)
                  << "%" << std::setw(9) << (b.frame_bytes / static_cast<uint64_t>(rows))
                  << " B" << "\n";
    }
    std::cout << "    " << std::left << std::setw(30) << "합계" << std::right
              << std::setw(21) << total << std::setw(9) << "100.0%"
              << std::setw(9) << (total / static_cast<uint64_t>(rows)) << " B" << "\n";

    if (!fullpage_pids.empty()) {
        std::cout << "      전체 페이지 델타가 건드린 페이지 수: "
                  << fullpage_pids.size() << " (첫 세 개:";
        for (size_t i = 0; i < fullpage_pids.size() && i < 3; ++i) {
            std::cout << " " << fullpage_pids[i];
        }
        std::cout << ")" << std::endl;
    }
}

void PrintRow(const Measurement& m) {
    std::cout << "  " << std::left << std::setw(34) << m.name << std::right
              << std::setw(10) << std::fixed << std::setprecision(1) << m.ms << " ms"
              << std::setw(12) << std::setprecision(0)
              << (static_cast<double>(kRows) / (m.ms / 1000.0)) << " rows/s"
              << std::setw(11) << (m.wal_bytes / 1024) << " KB"
              << std::setw(10) << (m.wal_bytes / kRows) << " B/행"
              << "\n";
    if (!m.note.empty()) {
        std::cout << "    " << m.note << "\n";
    }
}

} // namespace

int main() {
    const fs::path dir = fs::temp_directory_path();
    const fs::path path = dir / "canon_insert_breakdown.cdb";

    const std::vector<std::string> ddl_two_idx = {
        "CREATE TABLE t (id INT64 PRIMARY KEY, grp INT64 NOT NULL, amt FLOAT64 NOT NULL);",
        "CREATE INDEX idx_t_grp ON t (grp);",
    };
    const std::vector<std::string> ddl_pk_only = {
        "CREATE TABLE t (id INT64 PRIMARY KEY, grp INT64 NOT NULL, amt FLOAT64 NOT NULL);",
    };
    const std::vector<std::string> ddl_no_idx = {
        "CREATE TABLE t (id INT64 NOT NULL, grp INT64 NOT NULL, amt FLOAT64 NOT NULL);",
    };

    struct Variant {
        const char* name;
        const std::vector<std::string>* ddl;
        int rows_per_stmt;
        bool sync_wal;
        bool use_prepared = false;
    };
    const Variant variants[] = {
        {"기준: PK + 보조 인덱스, 1행/문장", &ddl_two_idx, 1, true},
        {"보조 인덱스 제거 (PK 만)", &ddl_pk_only, 1, true},
        {"인덱스 전부 제거", &ddl_no_idx, 1, true},
        {"커밋 동기화 끔 (인덱스 둘)", &ddl_two_idx, 1, false},
        {"100행/문장 (인덱스 둘)", &ddl_two_idx, kBatch, true},
        {"100행/문장 + 인덱스 없음", &ddl_no_idx, kBatch, true},
        {"준비된 문장 (1행/문장, 인덱스 둘)", &ddl_two_idx, 1, true, true},
    };

    std::cout << "=========================================================================\n"
              << " CanonDB 적재 경로 삭감 승산 — " << kRows << "행, 단일 트랜잭션\n"
              << "=========================================================================\n\n"
              << "  " << std::left << std::setw(34) << "변형" << std::right
              << std::setw(13) << "시간" << std::setw(18) << "처리량"
              << std::setw(13) << "WAL" << std::setw(14) << "행당 WAL" << "\n"
              << "  " << std::string(88, '-') << "\n";

    std::vector<Measurement> results;
    for (const auto& v : variants) {
        Measurement m;
        m.name = v.name;
        if (!RunVariant(path, *v.ddl, v.rows_per_stmt, v.sync_wal, m,
                        /*keep_files=*/false, v.use_prepared)) {
            return 1;
        }
        PrintRow(m);
        results.push_back(m);
    }

    // 차이로 조각별 비용을 뽑습니다. 각 항목은 "그 조각을 빼면 줄어드는 시간" 이므로
    // 합이 전체와 정확히 맞지는 않습니다(조각끼리 겹치는 비용이 있습니다).
    if (results.size() == 7) {
        const double base = results[0].ms;
        const double pk_only = results[1].ms;
        const double no_idx = results[2].ms;
        const double no_sync = results[3].ms;
        const double batched = results[4].ms;
        const double batched_no_idx = results[5].ms;
        const double prepared = results[6].ms;

        auto pct = [&](double d) { return 100.0 * d / base; };
        std::cout << "\n  차이로 본 조각별 비용 (기준 " << std::fixed << std::setprecision(1)
                  << base << " ms 대비)\n  " << std::string(88, '-') << "\n";
        std::cout << "    보조 인덱스 1개          : " << std::setw(8) << (base - pk_only)
                  << " ms (" << std::setprecision(1) << pct(base - pk_only) << "%)\n";
        std::cout << "    PK 인덱스                : " << std::setw(8) << (pk_only - no_idx)
                  << " ms (" << pct(pk_only - no_idx) << "%)\n";
        std::cout << "    커밋 fsync               : " << std::setw(8) << (base - no_sync)
                  << " ms (" << pct(base - no_sync) << "%)\n";
        std::cout << "    문장당 고정 비용         : " << std::setw(8) << (base - batched)
                  << " ms (" << pct(base - batched) << "%)\n";
        std::cout << "      (1행/문장 -> " << kBatch << "행/문장: 문장 수가 1/" << kBatch
                  << " 로 줄어든 효과)\n";
        std::cout << "    SQL 파싱                 : " << std::setw(8) << (base - prepared)
                  << " ms (" << pct(base - prepared) << "%)\n";
        std::cout << "      (1행/문장을 그대로 두고 준비된 문장 핸들만 쓴 효과.\n"
                     "       위 항목보다 큰 것은, " << kBatch << "행/문장도 값 " << kBatch
                  << "벌을\n"
                     "       여전히 파싱하고 그만큼 긴 SQL 문자열을 만들기 때문입니다)\n";
        std::cout << "    남는 저장 경로 바닥      : " << std::setw(8) << batched_no_idx
                  << " ms (" << pct(batched_no_idx) << "%)\n";
        std::cout << "      (인덱스 없음 + " << kBatch << "행/문장: 힙 쓰기와 WAL 만)\n";

        // 인덱스 유지 비용의 안쪽. 시간 차이는 실행마다 10% 씩 흔들려서
        // "인덱스가 절반을 가져간다" 말고는 아무것도 말해 주지 않습니다.
        // 그래서 흔들리지 않는 것을 셉니다 — 버퍼 고정 횟수와 트리 기하.
        const double rows = static_cast<double>(kRows);
        const double pin_base = static_cast<double>(results[0].buffer_pins) / rows;
        const double pin_pk = static_cast<double>(results[1].buffer_pins) / rows;
        const double pin_none = static_cast<double>(results[2].buffer_pins) / rows;

        std::cout << "\n  인덱스 유지 비용 안쪽 — 시간이 아니라 셀 수 있는 것으로\n  "
                  << std::string(88, '-') << "\n";
        std::cout << std::setprecision(2);
        std::cout << "    버퍼 페이지 고정 (hit + miss, 행당)\n";
        std::cout << "      인덱스 없음            : " << std::setw(7) << pin_none << " 회/행\n";
        std::cout << "      PK 만                  : " << std::setw(7) << pin_pk
                  << " 회/행   (+" << (pin_pk - pin_none) << ")\n";
        std::cout << "      PK + 보조              : " << std::setw(7) << pin_base
                  << " 회/행   (+" << (pin_base - pin_pk) << " 더)\n";

        if (!results[0].indexes.empty()) {
            std::cout << "\n    인덱스 기하 (적재가 끝난 파일에서 읽음)\n";
            // 한글은 setw 로 맞춰지지 않습니다(글자 수와 화면 폭이 달라서).
            // 머리글은 아래 데이터 줄의 폭에 맞춰 직접 띄웠습니다.
            std::cout << "      인덱스            높이     노드    리프     엔트리"
                         "   노드당키   리프채움\n";
            for (const auto& g : results[0].indexes) {
                std::cout << "      " << std::left << std::setw(16) << g.name
                          << std::right << std::setw(6) << g.height
                          << std::setw(9) << g.total_nodes
                          << std::setw(8) << g.leaf_nodes
                          << std::setw(11) << g.total_entries
                          << std::setw(11) << g.max_keys
                          << std::setw(10) << std::setprecision(1)
                          << (100.0 * g.leaf_fill) << "%"
                          << "\n";
                std::cout << std::setprecision(2);
            }
            // 노드 안 탐색은 이분 탐색입니다(src/btree.cpp 의 LowerBoundInLeaf).
            // 그러니 삽입 한 건이 내려가며 들르는 노드는 높이만큼이고, 키
            // 비교는 노드마다 ceil(log2(key_count + 1)) 쯤입니다. 아래는
            // 측정이 아니라 위 기하에서 따라오는 계산값입니다.
            std::cout << "\n    위 기하와 이분 탐색에서 따라오는 값 (측정이 아니라 계산)\n";
            double nodes_per_insert = 0.0;
            double cmps_per_insert = 0.0;
            for (const auto& g : results[0].indexes) {
                nodes_per_insert += g.height;
                const double keys = (g.max_keys == 0) ? 1.0 : g.max_keys * g.leaf_fill;
                cmps_per_insert += g.height * std::ceil(std::log2(keys + 1.0));
            }
            std::cout << "      내려가며 들르는 노드   : " << std::setw(7) << nodes_per_insert
                      << " 개/행 (인덱스 전부 합산)\n";
            std::cout << "      키 비교                : " << std::setw(7) << cmps_per_insert
                      << " 회/행 (이분 탐색 기준)\n";
            std::cout << "      고정 횟수와의 차이     : " << std::setw(7)
                      << ((pin_base - pin_none) - nodes_per_insert)
                      << " 회/행 — 내려가는 것 말고 더 고정하는 양\n";
        }
        std::cout << std::setprecision(1);
    }

    // 행당 WAL 이 어느 레코드에서 오는지. 커밋 직후의 .cdb.wal 을 다시 파싱해
    // 타입별로(그리고 PageDelta 는 쓰는 자리별로) 바이트를 셉니다.
    {
        fs::path wal = path;
        wal += ".wal.snap";
        // (INT64, INT64, FLOAT64) 이므로 row_stride = 24(MvccHeader)
        //  + 1(널 비트맵) + 24(페이로드) = 49 입니다.
        constexpr uint16_t kRowStride = 49;

        struct MixCase {
            const char* title;
            const std::vector<std::string>* ddl;
        };
        const MixCase mixes[] = {
            {"인덱스 없음", &ddl_no_idx},
            {"PK + 보조 인덱스", &ddl_two_idx},
        };
        for (const auto& mc : mixes) {
            std::cout << "\n  WAL 레코드 구성 — " << mc.title << ", " << kBatch
                      << "행/문장\n"
                      << "  " << std::string(88, '-') << "\n";
            Measurement mm;
            mm.name = mc.title;
            if (RunVariant(path, *mc.ddl, kBatch, true, mm, /*keep_files=*/true)) {
                PrintWalMix(wal, kRowStride, kRows, mm.catalog_page_id, mm.btree_is_leaf);
            }
            Remove(path);
        }
    }

    std::cout << "\n  주의: 행당 WAL 은 힙 PageDelta 와 인덱스 논리 레코드의 합입니다.\n"
                 "  buffer_misses 가 0 이 아니면 버퍼 풀이 부족해 디스크 I/O 가 섞인\n"
                 "  것이므로, 그 변형의 수치는 다른 변형과 직접 비교하지 마세요.\n";
    for (const auto& m : results) {
        if (m.buffer_misses != 0) {
            std::cout << "  * " << m.name << ": buffer_misses = " << m.buffer_misses << "\n";
        }
    }
    return 0;
}
