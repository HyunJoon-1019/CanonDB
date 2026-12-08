#include <gtest/gtest.h>
#include "canondb/database.hpp"
#include "canondb/inspector.hpp"
#include "canondb/detail/disk_manager.hpp"
#include "canondb/detail/wal.hpp"
#include "canondb/detail/crc32.hpp"
#include "canondb/detail/page.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

using namespace canondb;

namespace {

class TempDb {
public:
    explicit TempDb(const char* tag) {
        const auto ns = std::chrono::steady_clock::now().time_since_epoch().count();
        db_path_ = std::filesystem::temp_directory_path() /
                   (std::string("canondb_test_") + tag + "_" + std::to_string(ns) + ".cdb");
        wal_path_ = db_path_;
        wal_path_ += ".wal";
    }
    ~TempDb() {
        std::error_code ec;
        std::filesystem::remove(db_path_, ec);
        std::filesystem::remove(wal_path_, ec);
        // 이중 쓰기 버퍼 사이드카도 같이 치웁니다
        // (`TornPageProtection::DoubleWrite` 로 연 경우에만 생깁니다).
        std::filesystem::remove(db_path_.string() + ".dwb", ec);
    }
    const std::filesystem::path& Path() const { return db_path_; }
    const std::filesystem::path& WalPath() const { return wal_path_; }

private:
    std::filesystem::path db_path_;
    std::filesystem::path wal_path_;
};

} // namespace

TEST(CanonTypeSystemTest, RejectsVariableTypesAndEnforcesStrictTypes) {
    TempDb tmp("strict");
    auto res = Database::Open(tmp.Path());
    ASSERT_TRUE(res.IsOk()) << res.Error();
    auto db = std::move(res).Value();

    // Variable-length / ambiguous types must be rejected
    auto bad1 = db->Execute("CREATE TABLE bad (id INT64, name VARCHAR);");
    EXPECT_TRUE(bad1.IsError());
    EXPECT_EQ(bad1.Code(), ErrorCode::TypeMismatch);

    auto bad2 = db->Execute("CREATE TABLE bad2 (id INT64, bio TEXT);");
    EXPECT_TRUE(bad2.IsError());
    EXPECT_EQ(bad2.Code(), ErrorCode::TypeMismatch);

    // Fixed-width schema succeeds
    ASSERT_TRUE(db->Execute(
        "CREATE TABLE items ("
        "id INT64 PRIMARY KEY, "
        "code CHAR(8) NOT NULL, "
        "qty INT32 NOT NULL, "
        "price FLOAT64 NOT NULL, "
        "active BOOL NOT NULL, "
        "created TIMESTAMP NOT NULL, "
        "uid UUID UNIQUE);").IsOk());

    const auto sc = db->GetTableSchema("items");
    ASSERT_TRUE(sc.has_value());
    // 24 (MVCC) + 1 (null bitmap for 7 cols) + (8 + 10 + 4 + 8 + 1 + 8 + 16) = 80 bytes fixed stride!
    EXPECT_EQ(sc->row_stride, 80u);

    // String '123' must NOT coerce to INT64
    auto mm1 = db->Execute(
        "INSERT INTO items VALUES ('123', 'ABC', 5, 9.5, true, TIMESTAMP '2026-12-06T15:00:00Z', UUID '550e8400-e29b-41d4-a716-446655440000');");
    EXPECT_EQ(mm1.Code(), ErrorCode::TypeMismatch);

    // Float 9.5 must NOT coerce to INT32
    auto mm2 = db->Execute(
        "INSERT INTO items VALUES (1, 'ABC', 9.5, 9.5, true, TIMESTAMP '2026-12-06T15:00:00Z', UUID '550e8400-e29b-41d4-a716-446655440000');");
    EXPECT_EQ(mm2.Code(), ErrorCode::TypeMismatch);

    // CHAR(8) overflow must fail with ValueTooLong (never silently truncated!)
    auto too_long = db->Execute(
        "INSERT INTO items VALUES (1, 'TOO_LONG_STRING', 5, 9.5, true, TIMESTAMP '2026-12-06T15:00:00Z', UUID '550e8400-e29b-41d4-a716-446655440000');");
    EXPECT_EQ(too_long.Code(), ErrorCode::ValueTooLong);

    // NULL into NOT NULL column must fail
    auto null_viol = db->Execute(
        "INSERT INTO items VALUES (1, NULL, 5, 9.5, true, TIMESTAMP '2026-12-06T15:00:00Z', NULL);");
    EXPECT_EQ(null_viol.Code(), ErrorCode::ConstraintViolation);

    // Valid exact row succeeds
    auto ok = db->Execute(
        "INSERT INTO items VALUES (1, 'SKU-001', 5, 9.5, true, TIMESTAMP '2026-12-06T15:00:00Z', UUID '550e8400-e29b-41d4-a716-446655440000');");
    ASSERT_TRUE(ok.IsOk()) << ok.Error();

    // Duplicate PK fails with UniqueViolation
    auto dup = db->Execute(
        "INSERT INTO items VALUES (1, 'SKU-002', 1, 1.0, false, TIMESTAMP '2026-12-06T15:00:00Z', UUID '550e8400-e29b-41d4-a716-446655440001');");
    EXPECT_EQ(dup.Code(), ErrorCode::UniqueViolation);
}

TEST(CanonBTreeTest, MultiLevelSplitsBufferEvictionAndExplain) {
    TempDb tmp("btree");
    DbConfig cfg;
    cfg.buffer_pool_pages = 8; // Small 8-page pool forces frequent Clock evictions
    cfg.sync_wal_on_commit = false;

    auto res = Database::Open(tmp.Path(), cfg);
    ASSERT_TRUE(res.IsOk());
    auto db = std::move(res).Value();

    ASSERT_TRUE(db->Execute("CREATE TABLE metrics (k INT64 PRIMARY KEY, tag CHAR(12) NOT NULL, val FLOAT64 NOT NULL);").IsOk());

    // Insert 1,200 rows in scrambled order to trigger B+Tree leaf & internal splits + pool evictions
    {
        auto tx = db->BeginTransaction().Value();
        for (int i = 0; i < 1200; ++i) {
            const int k = (i * 97) % 1200;
            const std::string sql = "INSERT INTO metrics VALUES (" + std::to_string(k) + ", 'node-a', " +
                                    std::to_string(static_cast<double>(k) * 0.5) + ");";
            ASSERT_TRUE(tx.Execute(sql).IsOk());
        }
        ASSERT_TRUE(tx.Commit().IsOk());
    }

    EXPECT_GT(db->Stats().buffer_evictions, 0u);

    auto join_explain = [](const QueryOutput& qo) {
        std::string all;
        for (const auto& r : qo.rows) all += FormatValue(r[0]) + "\n";
        return all;
    };

    // Verify EXPLAIN chooses IndexPointScan and IndexRangeScan
    auto exp_pt = db->Execute("EXPLAIN SELECT * FROM metrics WHERE k = 777;");
    ASSERT_TRUE(exp_pt.IsOk());
    EXPECT_NE(join_explain(exp_pt.Value()).find("IndexPointScan"), std::string::npos);

    auto exp_rng = db->Execute("EXPLAIN SELECT * FROM metrics WHERE k BETWEEN 250 AND 279;");
    ASSERT_TRUE(exp_rng.IsOk());
    EXPECT_NE(join_explain(exp_rng.Value()).find("IndexRangeScan"), std::string::npos);

    auto pt = db->Execute("SELECT val FROM metrics WHERE k = 777;");
    ASSERT_TRUE(pt.IsOk());
    ASSERT_EQ(pt.Value().rows.size(), 1u);
    EXPECT_DOUBLE_EQ(std::get<double>(pt.Value().rows[0][0]), 388.5);

    auto rng = db->Execute("SELECT k FROM metrics WHERE k BETWEEN 250 AND 279 ORDER BY k ASC;");
    ASSERT_TRUE(rng.IsOk());
    ASSERT_EQ(rng.Value().rows.size(), 30u);
    EXPECT_EQ(std::get<int64_t>(rng.Value().rows.front()[0]), 250);
    EXPECT_EQ(std::get<int64_t>(rng.Value().rows.back()[0]), 279);
}

TEST(CanonMvccTest, SnapshotIsolationWriteConflictAndRollback) {
    TempDb tmp("mvcc");
    auto res = Database::Open(tmp.Path());
    ASSERT_TRUE(res.IsOk());
    auto db = std::move(res).Value();

    ASSERT_TRUE(db->Execute("CREATE TABLE accounts (id INT64 PRIMARY KEY, balance INT64 NOT NULL);").IsOk());
    ASSERT_TRUE(db->Execute("INSERT INTO accounts VALUES (1, 1000), (2, 500);").IsOk());

    // Start T1 and T2 concurrently
    auto t1 = db->BeginTransaction().Value();
    auto t2 = db->BeginTransaction().Value();

    // T1 updates account 1 -> 1200 (not yet committed)
    ASSERT_TRUE(t1.Execute("UPDATE accounts SET balance = 1200 WHERE id = 1;").IsOk());

    // T1 sees its own uncommitted update
    auto r1 = t1.Execute("SELECT balance FROM accounts WHERE id = 1;");
    ASSERT_TRUE(r1.IsOk());
    ASSERT_EQ(r1.Value().rows.size(), 1u);
    EXPECT_EQ(std::get<int64_t>(r1.Value().rows[0][0]), 1200);

    // T2 still sees 1000 (Snapshot Isolation!)
    auto r2 = t2.Execute("SELECT balance FROM accounts WHERE id = 1;");
    ASSERT_TRUE(r2.IsOk());
    ASSERT_EQ(r2.Value().rows.size(), 1u);
    EXPECT_EQ(std::get<int64_t>(r2.Value().rows[0][0]), 1000);

    // T2 trying to update account 1 concurrently must hit WriteConflict
    auto conflict = t2.Execute("UPDATE accounts SET balance = 900 WHERE id = 1;");
    EXPECT_EQ(conflict.Code(), ErrorCode::WriteConflict);

    // T1 commits
    ASSERT_TRUE(t1.Commit().IsOk());

    // T2's snapshot STILL predates T1 commit -> still sees 1000!
    auto r2_after = t2.Execute("SELECT balance FROM accounts WHERE id = 1;");
    ASSERT_TRUE(r2_after.IsOk());
    EXPECT_EQ(std::get<int64_t>(r2_after.Value().rows[0][0]), 1000);
    ASSERT_TRUE(t2.Rollback().IsOk());

    // New T3 sees committed 1200
    auto t3 = db->BeginTransaction().Value();
    auto r3 = t3.Execute("SELECT balance FROM accounts WHERE id = 1;");
    ASSERT_TRUE(r3.IsOk());
    EXPECT_EQ(std::get<int64_t>(r3.Value().rows[0][0]), 1200);

    // Explicit DELETE + ROLLBACK restores visibility
    ASSERT_TRUE(t3.Execute("DELETE FROM accounts WHERE id = 2;").IsOk());
    EXPECT_EQ(t3.Execute("SELECT * FROM accounts;").Value().rows.size(), 1u);
    ASSERT_TRUE(t3.Rollback().IsOk());
    EXPECT_EQ(db->Execute("SELECT * FROM accounts;").Value().rows.size(), 2u);
}

TEST(CanonSqlTest, JoinGroupByOrderByAndLimit) {
    TempDb tmp("sql");
    auto res = Database::Open(tmp.Path());
    ASSERT_TRUE(res.IsOk());
    auto db = std::move(res).Value();

    ASSERT_TRUE(db->Execute("CREATE TABLE dept (id INT64 PRIMARY KEY, name CHAR(16) NOT NULL);").IsOk());
    ASSERT_TRUE(db->Execute("CREATE TABLE emp (id INT64 PRIMARY KEY, dept_id INT64 NOT NULL, salary FLOAT64 NOT NULL);").IsOk());

    ASSERT_TRUE(db->Execute("INSERT INTO dept VALUES (1, 'Eng'), (2, 'Sales');").IsOk());
    ASSERT_TRUE(db->Execute("INSERT INTO emp VALUES (10, 1, 120.0), (11, 1, 140.0), (12, 2, 90.0);").IsOk());

    auto jr = db->Execute(
        "SELECT d.name, COUNT(*), SUM(e.salary), AVG(e.salary) "
        "FROM emp e INNER JOIN dept d ON e.dept_id = d.id "
        "GROUP BY name ORDER BY name ASC;");
    ASSERT_TRUE(jr.IsOk()) << jr.Error();
    ASSERT_EQ(jr.Value().rows.size(), 2u);
    EXPECT_EQ(std::get<std::string>(jr.Value().rows[0][0]), "Eng");
    EXPECT_EQ(std::get<int64_t>(jr.Value().rows[0][1]), 2);
    EXPECT_DOUBLE_EQ(std::get<double>(jr.Value().rows[0][2]), 260.0);
    EXPECT_DOUBLE_EQ(std::get<double>(jr.Value().rows[0][3]), 130.0);

    auto ord = db->Execute("SELECT id FROM emp ORDER BY salary DESC LIMIT 2;");
    ASSERT_TRUE(ord.IsOk());
    ASSERT_EQ(ord.Value().rows.size(), 2u);
    EXPECT_EQ(std::get<int64_t>(ord.Value().rows[0][0]), 11);
    EXPECT_EQ(std::get<int64_t>(ord.Value().rows[1][0]), 10);
}

TEST(CanonRecoveryTest, AriesWalRecoveryUndoesUncommittedAndSurvivesCorruptTail) {
    TempDb tmp("crash");

    // Populate initial committed data and close cleanly
    {
        auto db = Database::Open(tmp.Path()).Value();
        ASSERT_TRUE(db->Execute("CREATE TABLE log_tbl (id INT64 PRIMARY KEY, msg CHAR(24) NOT NULL);").IsOk());
        ASSERT_TRUE(db->Execute("INSERT INTO log_tbl VALUES (1, 'committed-1');").IsOk());
        db->Close();
    }

    // Reopen, commit #2, leave #3 uncommitted in WAL, and simulate crash (flush WAL without DB Close!)
    // Actually we open a raw WalManager / simulate by writing through Database with huge buffer pool
    // and appending a partial corrupt tail directly to WAL after committed + uncommitted txns!
    {
        DbConfig cfg;
        cfg.buffer_pool_pages = 256;
        cfg.sync_wal_on_commit = true;
        auto db = Database::Open(tmp.Path(), cfg).Value();
        ASSERT_TRUE(db->Execute("INSERT INTO log_tbl VALUES (2, 'committed-2');").IsOk());

        // Start session txn #3, insert row 3, do NOT commit, and let WAL flush without rolling back
        ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
        ASSERT_TRUE(db->Execute("INSERT INTO log_tbl VALUES (3, 'uncommitted-3');").IsOk());
        // Force Checkpoint/WAL flush of uncommitted record by closing raw disk? Wait: Database::Close rolls back!
        // Instead verify WAL ReadAndRecover directly on simulated partial tail AND Database::Open recovery:
        ASSERT_TRUE(db->Execute("COMMIT;").IsOk()); // commit 3 first, then test explicit WAL crash scenario below
        db->Close();
    }

    // Simulate crash mid-uncommitted transaction directly in WAL file
    {
        auto dm = detail::DiskManager::Open(tmp.Path()).Value();
        auto wal = detail::WalManager::Open(tmp.WalPath(), 500).Value();
        auto tx_committed = 100ULL;
        auto tx_loser = 101ULL;

        // Read page 1+ or tuple page to craft realistic PageDelta on existing header/page?
        // Even simpler: update FileHeaderPage reserved/next_txn_id or tuple slot in WAL!
        // Let's craft a committed PageDelta + an uncommitted PageDelta on an existing page and append garbage tail!
        // 바이트 단위 PageDelta 가 redo·undo 되는지만 보려는 것이므로, 페이지
        // 안에서 **엔진이 뜻을 두지 않는 자리** 를 골라 찔러야 합니다. 전에는
        // `+36`/`+37` 을 썼는데 `+36` 은 이제 `TupleData` 페이지의 체크섬
        // 자리입니다(`kTupleDataChecksumOffset`) — 거기 적어 둔 바이트는 내려쓸
        // 때 CRC 로 덮이고 읽을 때 `0` 으로 되돌려집니다. 그래서
        // `TuplePageHeader::reserved0`(`+1..3`)으로 옮깁니다. 이쪽은 직렬화·
        // 역직렬화가 값을 그대로 왕복시키고 아무도 쓰지 않습니다.
        //
        // 대상도 "마지막 페이지" 가 아니라 **TupleData 페이지** 로 분명히
        // 고릅니다. 마지막 페이지가 B+Tree 노드면 `+1` 은 `is_leaf` 라서 찔러선
        // 안 되는 자리입니다.
        std::vector<uint8_t> page_buf(kPageSize, 0);
        uint32_t target_pid = kInvalidPageId;
        for (uint32_t pid = dm.PageCount(); pid-- > 1;) {
            if (dm.ReadPage(pid, page_buf.data()).IsError()) continue;
            if (page_buf[0] == static_cast<uint8_t>(detail::PageType::TupleData)) {
                target_pid = pid;
                break;
            }
        }
        ASSERT_NE(target_pid, kInvalidPageId) << "TupleData 페이지를 못 찾았습니다";
        const uint8_t old_b0 = page_buf[1];
        const uint8_t new_b0_committed = 0x5Au;
        const uint8_t old_b1 = page_buf[2];
        const uint8_t loser_b1 = 0xAAu;

        ASSERT_TRUE(wal.LogBegin(tx_committed).IsOk());
        ASSERT_TRUE(wal.LogPageDelta(tx_committed, target_pid, 1, &old_b0, &new_b0_committed, 1).IsOk());
        ASSERT_TRUE(wal.LogCommit(tx_committed, true).IsOk());

        ASSERT_TRUE(wal.LogBegin(tx_loser).IsOk());
        ASSERT_TRUE(wal.LogPageDelta(tx_loser, target_pid, 2, &old_b1, &loser_b1, 1).IsOk());
        ASSERT_TRUE(wal.Flush(true).IsOk());
        wal.Close();
        dm.Close();

        // Append truncated garbage bytes at end of WAL
        {
            std::ofstream f(tmp.WalPath(), std::ios::binary | std::ios::app);
            const char junk[7] = {'\x10', '\x00', '\x00', '\x00', '\xDE', '\xAD', '\xBE'};
            f.write(junk, sizeof(junk));
        }

        // Open Database -> triggers ARIES Redo + Undo + corrupt tail truncation
        auto db2 = Database::Open(tmp.Path()).Value();
        auto qr = db2->Execute("SELECT * FROM log_tbl ORDER BY id ASC;");
        ASSERT_TRUE(qr.IsOk()) << qr.Error();
        EXPECT_EQ(qr.Value().rows.size(), 3u);
        db2->Close();

        // Verify committed WAL delta redone and uncommitted delta undone on disk
        auto dm2 = detail::DiskManager::Open(tmp.Path()).Value();
        std::vector<uint8_t> after_buf(kPageSize, 0);
        ASSERT_TRUE(dm2.ReadPage(target_pid, after_buf.data()).IsOk());
        EXPECT_EQ(after_buf[1], new_b0_committed);
        EXPECT_EQ(after_buf[2], old_b1);
    }
}

TEST(CanonInspectorTest, InspectsHeaderPagesBTreeWalAndBufferPoolWithoutPollutingHits) {
    TempDb tmp("inspector");
    auto db = Database::Open(tmp.Path()).Value();
    ASSERT_TRUE(db->Execute(
        "CREATE TABLE sensors (id INT64 NOT NULL PRIMARY KEY, tag CHAR(8) NOT NULL, val FLOAT64);").IsOk());
    ASSERT_TRUE(db->Execute("INSERT INTO sensors VALUES (1, 'alpha', 10.5), (2, 'beta', 20.25);").IsOk());

    auto hdr = DatabaseInspector::InspectFileHeader(*db).Value();
    EXPECT_EQ(hdr.magic, "CNDB");
    EXPECT_TRUE(hdr.crc_valid);
    EXPECT_GE(hdr.page_count, 3u);

    auto schema = DatabaseInspector::InspectSchema(*db).Value();
    ASSERT_EQ(schema.tables.size(), 1u);
    EXPECT_EQ(schema.tables[0].schema.name, "sensors");
    EXPECT_EQ(schema.tables[0].total_slots_occupied, 2u);
    ASSERT_EQ(schema.indexes.size(), 1u);

    const uint64_t hits_before = db->Stats().buffer_hits;
    const uint64_t misses_before = db->Stats().buffer_misses;

    auto pages = DatabaseInspector::InspectPages(*db).Value();
    EXPECT_EQ(pages.size(), hdr.page_count);
    auto detail0 = DatabaseInspector::InspectPage(*db, 0).Value();
    EXPECT_TRUE(detail0.page_crc_valid);
    EXPECT_EQ(detail0.raw_bytes.size(), kPageSize);

    // Find TupleData page and inspect decoded slots + byte lanes
    uint32_t tuple_pid = kInvalidPageId;
    for (const auto& p : pages) {
        if (p.page_type_name == "TupleData") {
            tuple_pid = p.page_id;
            break;
        }
    }
    ASSERT_NE(tuple_pid, kInvalidPageId);
    auto td = DatabaseInspector::InspectPage(*db, tuple_pid).Value();
    ASSERT_GE(td.tuple_slots.size(), 2u);
    EXPECT_EQ(td.tuple_slots[0].mvcc_status, "live");
    EXPECT_FALSE(td.byte_ranges.empty());

    auto bt = DatabaseInspector::InspectBTree(*db, schema.indexes[0].name).Value();
    EXPECT_EQ(bt.total_entries, 2u);
    EXPECT_GE(bt.total_nodes, 1u);

    auto wal = DatabaseInspector::InspectWal(*db).Value();
    EXPECT_TRUE(wal.header_valid);
    EXPECT_FALSE(wal.frames.empty());

    auto bp = DatabaseInspector::InspectBufferPool(*db).Value();
    EXPECT_EQ(bp.pool_pages, 512u);
    // Inspection must never pollute buffer pool hits/misses
    EXPECT_EQ(db->Stats().buffer_hits, hits_before);
    EXPECT_EQ(db->Stats().buffer_misses, misses_before);
}

TEST(CanonPreparedParamsTest, SupportsPositionalParamsWithStrictBindingAndBTreeLookup) {
    TempDb tmp("params");
    auto db = Database::Open(tmp.Path()).Value();
    ASSERT_TRUE(db->Execute(
        "CREATE TABLE items (id INT64 NOT NULL PRIMARY KEY, code CHAR(8) NOT NULL, ok BOOL NOT NULL, price FLOAT64);").IsOk());

    ASSERT_TRUE(db->Execute(
        "INSERT INTO items VALUES (?, ?, ?, ?);",
        {Value{int64_t{1}}, Value{std::string{"alpha"}}, Value{true}, Value{12.5}}).IsOk());
    ASSERT_TRUE(db->Execute(
        "INSERT INTO items VALUES (?, ?, ?, ?);",
        {Value{int64_t{2}}, Value{std::string{"beta"}}, Value{false}, Value{25.0}}).IsOk());

    // Strict parameter type mismatch must fail immediately without coercion
    auto bad_bool = db->Execute(
        "INSERT INTO items VALUES (?, ?, ?, ?);",
        {Value{int64_t{3}}, Value{std::string{"gamma"}}, Value{int64_t{1}}, Value{9.0}});
    EXPECT_EQ(bad_bool.Code(), ErrorCode::TypeMismatch);

    // Parameterized EXPLAIN must pick B+Tree IndexPointScan
    auto exp = db->Execute("EXPLAIN SELECT code FROM items WHERE id = ?;", {Value{int64_t{2}}});
    ASSERT_TRUE(exp.IsOk()) << exp.Error();
    std::string full_plan;
    for (const auto& r : exp.Value().rows) {
        full_plan += std::get<std::string>(r[0]) + "\n";
    }
    EXPECT_NE(full_plan.find("IndexPointScan"), std::string::npos) << full_plan;

    // Parameterized point SELECT
    auto qr = db->Execute("SELECT id, code, price FROM items WHERE id = ?;", {Value{int64_t{2}}});
    ASSERT_TRUE(qr.IsOk()) << qr.Error();
    ASSERT_EQ(qr.Value().rows.size(), 1u);
    EXPECT_EQ(std::get<std::string>(qr.Value().rows[0][1]), "beta");

    // Parameterized UPDATE inside Transaction handle
    auto tx = db->BeginTransaction().Value();
    ASSERT_TRUE(tx.Execute("UPDATE items SET price = ? WHERE id = ?;", {Value{99.5}, Value{int64_t{2}}}).IsOk());
    ASSERT_TRUE(tx.Commit().IsOk());

    auto qr2 = db->Execute("SELECT price FROM items WHERE id = ?;", {Value{int64_t{2}}});
    ASSERT_TRUE(qr2.IsOk());
    EXPECT_DOUBLE_EQ(std::get<double>(qr2.Value().rows[0][0]), 99.5);
}

TEST(CanonLobAndWideCharTest, SupportsWideChar4000ClobAndMultiPageBinaryBlob) {
    TempDb tmp("lob");
    {
        auto db = Database::Open(tmp.Path()).Value();
        // CHAR(4001) must fail; CHAR(4000) succeeds; PK on BLOB/CLOB or CHAR(300) (>256B key) rejected
        EXPECT_FALSE(db->Execute("CREATE TABLE bad1 (id INT64 PRIMARY KEY, s CHAR(4001));").IsOk());
        EXPECT_FALSE(db->Execute("CREATE TABLE bad2 (id BLOB PRIMARY KEY);").IsOk());
        EXPECT_FALSE(db->Execute("CREATE TABLE bad3 (id CHAR(300) PRIMARY KEY);").IsOk());

        ASSERT_TRUE(db->Execute(
            "CREATE TABLE docs (id INT64 PRIMARY KEY, wide CHAR(4000) NOT NULL, body CLOB NOT NULL, bin BLOB NOT NULL);").IsOk());

        std::string wide_val(3500, 'Z');
        std::string big_clob;
        for (int i = 0; i < 600; ++i) big_clob += "CanonDB-CLOB-UTF8-Text-Block|"; // ~17KB (>2 LobData pages)

        std::vector<uint8_t> big_blob(22000);
        for (size_t i = 0; i < big_blob.size(); ++i) big_blob[i] = static_cast<uint8_t>((i * 37u) & 0xFFu);
        big_blob[10] = 0x00;
        big_blob[10000] = 0x00;

        // Implicit coercion from text to BLOB fails
        auto bad = db->Execute(
            "INSERT INTO docs VALUES (?, ?, ?, ?);",
            {Value{int64_t{1}}, Value{wide_val}, Value{ClobData{big_clob}}, Value{std::string{"not-blob"}}});
        EXPECT_EQ(bad.Code(), ErrorCode::TypeMismatch);

        // Literal SQL X'...' hex BLOB works
        ASSERT_TRUE(db->Execute(
            "INSERT INTO docs VALUES (1, 'short-wide', 'literal-clob', X'00DEADBEEF00');").IsOk());

        // Multi-page LOB parameterized insert
        ASSERT_TRUE(db->Execute(
            "INSERT INTO docs VALUES (?, ?, ?, ?);",
            {Value{int64_t{2}}, Value{wide_val}, Value{ClobData{big_clob}}, Value{BlobData{big_blob}}}).IsOk());

        // Verify LobData pages appear in DatabaseInspector without corrupting hit stats
        auto pages = DatabaseInspector::InspectPages(*db).Value();
        int lob_pages = 0;
        for (const auto& p : pages) {
            if (p.page_type_name == "LobData") ++lob_pages;
        }
        EXPECT_GE(lob_pages, 6);

        db->Close();
    }

    // Reopen and verify persistence + LobData CRC integrity across reopen
    auto db2 = Database::Open(tmp.Path()).Value();
    auto r1 = db2->Execute("SELECT bin FROM docs WHERE id = 1;").Value();
    ASSERT_EQ(r1.rows.size(), 1u);
    const auto& b1 = std::get<BlobData>(r1.rows[0][0]).bytes;
    EXPECT_EQ(b1, (std::vector<uint8_t>{0x00, 0xDE, 0xAD, 0xBE, 0xEF, 0x00}));

    auto r2 = db2->Execute("SELECT wide, body, bin FROM docs WHERE id = 2;").Value();
    ASSERT_EQ(r2.rows.size(), 1u);
    EXPECT_EQ(std::get<std::string>(r2.rows[0][0]).size(), 3500u);
    EXPECT_EQ(std::get<ClobData>(r2.rows[0][1]).text.size(), 17400u);
    EXPECT_EQ(std::get<BlobData>(r2.rows[0][2]).bytes.size(), 22000u);
    EXPECT_EQ(std::get<BlobData>(r2.rows[0][2]).bytes[10000], 0x00);
}

namespace {

/// 디스크의 페이지 하나를 손으로 고칩니다. `restamp` 가 참이면 고친 뒤 전체
/// 페이지 체크섬을 **다시 찍습니다.**
///
/// 포맷 버전 4 부터 `Catalog` 와 `LobData` 도 전체 페이지 체크섬을 들기 때문에,
/// 파일을 손으로 고치는 실험은 전부 `DiskManager::ReadPage` 에서 **먼저**
/// 걸립니다. 그래서 그 아래 층 — 조각 CRC, 체인 순환 검출 — 을 그대로
/// 시험하려면 체크섬을 다시 맞춰서 "체크섬은 통과하지만 내용이 틀린" 페이지를
/// 만들어야 합니다. `restamp = false` 는 그 반대로, 체크섬 자체가 잡아내는지를
/// 봅니다.
template <typename Edit>
void TamperPageOnDisk(const std::filesystem::path& path, uint32_t pid, bool restamp, Edit edit) {
    std::vector<uint8_t> page(kPageSize, 0);
    {
        std::ifstream f(path, std::ios::binary);
        ASSERT_TRUE(f.is_open());
        f.seekg(static_cast<std::streamoff>(pid) * kPageSize);
        f.read(reinterpret_cast<char*>(page.data()), kPageSize);
    }
    edit(page.data());
    if (restamp) {
        const size_t off = detail::PageChecksumOffset(page[0], detail::FileHeaderPage::kFormatVersion);
        ASSERT_NE(off, detail::kNoPageChecksum);
        detail::PagePutU32LE(page.data() + off, 0u);
        detail::PagePutU32LE(page.data() + off, detail::ComputePageChecksum(page.data(), off));
    }
    {
        std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
        ASSERT_TRUE(f.is_open());
        f.seekp(static_cast<std::streamoff>(pid) * kPageSize);
        f.write(reinterpret_cast<const char*>(page.data()), kPageSize);
        f.flush();
    }
}

void PutU32LE(uint8_t* dst, uint32_t v) { detail::PagePutU32LE(dst, v); }

} // namespace

TEST(CanonLobIntegrityAndReclaimTest, DetectsChunkCrcTamperAndChainCycles) {
    TempDb tmp("lob_corrupt");
    uint32_t lob_pid1 = kInvalidPageId;
    uint32_t lob_pid2 = kInvalidPageId;
    {
        auto db = Database::Open(tmp.Path()).Value();
        ASSERT_TRUE(db->Execute("CREATE TABLE t (id INT64 PRIMARY KEY, bin BLOB NOT NULL);").IsOk());
        std::vector<uint8_t> payload(20000, 0xAB); // 3 LobData pages
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);", {Value{int64_t{1}}, Value{BlobData{payload}}}).IsOk());
        auto pages = DatabaseInspector::InspectPages(*db).Value();
        for (const auto& p : pages) {
            if (p.page_type_name == "LobData") {
                if (lob_pid1 == kInvalidPageId) lob_pid1 = p.page_id;
                else if (lob_pid2 == kInvalidPageId) lob_pid2 = p.page_id;
            }
        }
        db->Close();
    }
    ASSERT_NE(lob_pid2, kInvalidPageId);

    // 1) 가운데 LobData 페이지의 내용 1바이트를 뒤집습니다 -> 조각 CRC 불일치.
    //    체크섬은 다시 찍어 줍니다 — 안 그러면 체크섬에서 먼저 걸려서 조각
    //    CRC 쪽 길을 시험할 수가 없습니다.
    TamperPageOnDisk(tmp.Path(), lob_pid2, /*restamp=*/true,
                     [](uint8_t* page) { page[25] ^= 0x01; });
    {
        auto db = Database::Open(tmp.Path()).Value();
        auto r = db->Execute("SELECT bin FROM t WHERE id = 1;");
        EXPECT_TRUE(r.IsError());
        EXPECT_EQ(r.Code(), ErrorCode::CorruptedData);
        EXPECT_NE(r.Error().find("chunk CRC"), std::string::npos);
    }

    // 2) lob_pid1 의 `next_page_id` 를 자기 자신으로 바꿉니다 -> 순환 검출.
    //    여기도 체크섬을 다시 찍습니다.
    TamperPageOnDisk(tmp.Path(), lob_pid1, /*restamp=*/true,
                     [lob_pid1](uint8_t* page) { PutU32LE(page + 4, lob_pid1); });
    {
        auto db = Database::Open(tmp.Path()).Value();
        auto r = db->Execute("SELECT bin FROM t WHERE id = 1;");
        EXPECT_TRUE(r.IsError());
        EXPECT_EQ(r.Code(), ErrorCode::CorruptedData);
        EXPECT_NE(r.Error().find("Cycle"), std::string::npos);
    }
}

// ---------------------------------------------------------------------------
// LobData · Catalog 헤더도 체크섬이 덮는다 (포맷 버전 4)
//
// 버전 3 까지 이 두 종류는 **조각만** 덮는 CRC 에 기대고 있었습니다
// (`LobPageHeader::chunk_crc32`, `CatalogPageHeader::crc32`). 헤더 20바이트는
// 어느 CRC 에도 안 들어가서, `next_page_id` 한 비트가 뒤집히면 체인이 엉뚱한
// 곳으로 이어져도 CRC 는 멀쩡했습니다. 위의 순환 검출이 그 자리를 막고 있었지만
// 그건 "자기 자신을 가리키는" 모양만 잡습니다 — 다른 멀쩡한 페이지를 가리키면
// 조용히 지나갑니다.
//
// 또 그 CRC 는 카탈로그를 **읽어 들일 때** 와 LOB 를 **조립할 때** 만 돌았습니다.
// 전체 페이지 체크섬은 `DiskManager::ReadPage` 에 있으므로 **모든 읽기** 에서
// 걸립니다.
// ---------------------------------------------------------------------------
TEST(CanonPageChecksumTest, CoversLobDataHeaderNotJustTheChunk) {
    TempDb tmp("lob_hdr_crc");
    uint32_t lob_pid = kInvalidPageId;
    {
        auto db = Database::Open(tmp.Path()).Value();
        ASSERT_TRUE(db->Execute("CREATE TABLE t (id INT64 PRIMARY KEY, bin BLOB NOT NULL);").IsOk());
        std::vector<uint8_t> payload(20000, 0xAB);
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                {Value{int64_t{1}}, Value{BlobData{payload}}}).IsOk());
        const auto pages = DatabaseInspector::InspectPages(*db).Value();
        for (const auto& pg : pages) {
            if (pg.page_type_name == "LobData") { lob_pid = pg.page_id; break; }
        }
        db->Close();
    }
    ASSERT_NE(lob_pid, kInvalidPageId);

    // 조각은 손대지 않고 **헤더의 next_page_id 만** 바꿉니다. 조각 CRC 는
    // 그대로 맞으므로, 잡아낼 수 있는 것은 전체 페이지 체크섬뿐입니다.
    TamperPageOnDisk(tmp.Path(), lob_pid, /*restamp=*/false,
                     [](uint8_t* page) { PutU32LE(page + 4, 12345u); });

    auto db = Database::Open(tmp.Path()).Value();
    auto r = db->Execute("SELECT bin FROM t WHERE id = 1;");
    EXPECT_TRUE(r.IsError()) << "헤더를 고친 LobData 페이지가 그대로 읽혔습니다";
    EXPECT_EQ(r.Code(), ErrorCode::CorruptedData);
    EXPECT_NE(r.Error().find("Page checksum mismatch"), std::string::npos) << r.Error();
}

TEST(CanonPageChecksumTest, CoversCatalogPages) {
    TempDb tmp("cat_crc");
    uint32_t cat_pid = kInvalidPageId;
    {
        auto db = Database::Open(tmp.Path()).Value();
        ASSERT_TRUE(db->Execute("CREATE TABLE t (id INT64 PRIMARY KEY, nm CHAR(32) NOT NULL);").IsOk());
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (1, 'a');").IsOk());
        ASSERT_TRUE(db->Checkpoint().IsOk());
        const auto pages = DatabaseInspector::InspectPages(*db).Value();
        for (const auto& pg : pages) {
            if (pg.page_type_name == "Catalog") { cat_pid = pg.page_id; break; }
        }
        db->Close();
    }
    ASSERT_NE(cat_pid, kInvalidPageId);

    // 카탈로그 헤더의 `next_page_id` 를 고칩니다. 조각 CRC 는 조각만 덮으므로
    // 이것만으로는 전에 아무 검사도 걸리지 않았습니다.
    TamperPageOnDisk(tmp.Path(), cat_pid, /*restamp=*/false,
                     [](uint8_t* page) { PutU32LE(page + 4, 9999u); });

    auto opened = Database::Open(tmp.Path());
    EXPECT_TRUE(opened.IsError()) << "헤더를 고친 카탈로그 페이지가 그대로 열렸습니다";
    if (opened.IsError()) {
        EXPECT_EQ(opened.Code(), ErrorCode::CorruptedData);
        EXPECT_NE(opened.Error().find("Page checksum mismatch"), std::string::npos)
            << opened.Error();
    }
}

// 카탈로그 체인이 중간에서 끊기면 거부해야 합니다. 첫 장이 적어 둔
// `total_bytes` 를 넣어 두고 쓰지 않아서, 끊긴 체인에서 모은 짧은 블롭이
// 레코드 경계에서 딱 끝나면 그대로 받아들였습니다 — 표가 조용히 사라집니다.
// 여기서는 체크섬을 다시 찍어 주므로, 잡아낼 수 있는 것은 길이 검사뿐입니다.
TEST(CanonCatalogIntegrityTest, RejectsATruncatedCatalogChain) {
    TempDb tmp("cat_chain");
    uint32_t first_multi = kInvalidPageId;
    {
        auto db = Database::Open(tmp.Path()).Value();
        // 카탈로그를 여러 장으로 밀어냅니다 (한 장은 8168B).
        for (int i = 0; i < 80; ++i) {
            const std::string t = "tbl_with_a_fairly_long_name_" + std::to_string(i);
            auto r = db->Execute("CREATE TABLE " + t +
                                 " (id INT64 NOT NULL PRIMARY KEY, first_column_name CHAR(32) NOT NULL,"
                                 " second_column_name CHAR(32), third_column_name INT64);");
            ASSERT_TRUE(r.IsOk()) << r.Error();
        }
        ASSERT_TRUE(db->Checkpoint().IsOk());

        const auto pages = DatabaseInspector::InspectPages(*db).Value();
        size_t n_cat = 0;
        for (const auto& pg : pages) {
            if (pg.page_type_name == "Catalog") {
                ++n_cat;
                if (first_multi == kInvalidPageId) first_multi = pg.page_id;
            }
        }
        ASSERT_GT(n_cat, 1u) << "카탈로그가 한 장뿐이어서 체인을 끊어 볼 수 없습니다";
        db->Close();
    }
    ASSERT_NE(first_multi, kInvalidPageId);

    // 첫 장의 `next_page_id` 를 `kInvalidPageId` 로 — 체인을 거기서 끊습니다.
    TamperPageOnDisk(tmp.Path(), first_multi, /*restamp=*/true,
                     [](uint8_t* page) { PutU32LE(page + 4, kInvalidPageId); });

    auto opened = Database::Open(tmp.Path());
    EXPECT_TRUE(opened.IsError()) << "끊긴 카탈로그 체인이 그대로 열렸습니다";
    if (opened.IsError()) {
        EXPECT_EQ(opened.Code(), ErrorCode::CorruptedData);
        EXPECT_NE(opened.Error().find("Catalog chain length mismatch"), std::string::npos)
            << opened.Error();
    }
}

TEST(CanonLobIntegrityAndReclaimTest, ReclaimsLobPagesOnRollbackUpdateDropAndCrashWithSingleWalAmp) {
    TempDb tmp("lob_reclaim");
    auto db = Database::Open(tmp.Path()).Value();
    ASSERT_TRUE(db->Execute("CREATE TABLE blobs (id INT64 PRIMARY KEY, bin BLOB NOT NULL);").IsOk());
    ASSERT_TRUE(db->Checkpoint().IsOk());

    const std::vector<uint8_t> chunk(512 * 1024, 0x5A); // 512KB (~65 LobData pages)

    // 1) Measure WAL growth for 512KB BLOB: PageInit writes 1x (~525KB), NOT 2x (>1,024KB)
    const uint64_t wal_before = db->Stats().wal_bytes;
    ASSERT_TRUE(db->Execute("INSERT INTO blobs VALUES (?, ?);", {Value{int64_t{1}}, Value{BlobData{chunk}}}).IsOk());
    const uint64_t wal_delta = db->Stats().wal_bytes - wal_before;
    EXPECT_LT(wal_delta, 600ULL * 1024ULL);
    ASSERT_TRUE(db->Checkpoint().IsOk());
    const uint64_t base_file_bytes = std::filesystem::file_size(tmp.Path());

    // 2) Repeat 512KB INSERT + ROLLBACK 20 times -> peaks at ~2x chunk (~1.1MB), NOT 21x (~11MB)
    for (int i = 0; i < 20; ++i) {
        auto tx = db->BeginTransaction().Value();
        ASSERT_TRUE(tx.Execute("INSERT INTO blobs VALUES (?, ?);", {Value{int64_t{100 + i}}, Value{BlobData{chunk}}}).IsOk());
        ASSERT_TRUE(tx.Rollback().IsOk());
    }
    ASSERT_TRUE(db->Checkpoint().IsOk());
    const uint64_t file_after_rollbacks = std::filesystem::file_size(tmp.Path());
    EXPECT_LE(file_after_rollbacks, base_file_bytes + 600ULL * 1024ULL);

    // 3) Repeat 512KB UPDATE 20 times -> old LobData chains freed & reused, bounded file size (~1.1MB, NOT 11MB)
    for (int i = 0; i < 20; ++i) {
        std::vector<uint8_t> upd(512 * 1024, static_cast<uint8_t>(i + 1));
        ASSERT_TRUE(db->Execute("UPDATE blobs SET bin = ? WHERE id = 1;", {Value{BlobData{upd}}}).IsOk());
    }
    const uint64_t file_after_updates = std::filesystem::file_size(tmp.Path());
    EXPECT_LE(file_after_updates, base_file_bytes + 640ULL * 1024ULL);

    // 4) Snapshot safety: open reader keeps old 512KB version visible while writer updates; freed once reader closes
    auto reader = db->BeginTransaction().Value();
    auto read_before = reader.Execute("SELECT bin FROM blobs WHERE id = 1;").Value();
    EXPECT_EQ(std::get<BlobData>(read_before.rows[0][0]).bytes[0], 20u);

    std::vector<uint8_t> newer(512 * 1024, 0xEE);
    ASSERT_TRUE(db->Execute("UPDATE blobs SET bin = ? WHERE id = 1;", {Value{BlobData{newer}}}).IsOk());

    // Reader must STILL read the exact old 0x14 byte payload untouched!
    auto read_during = reader.Execute("SELECT bin FROM blobs WHERE id = 1;").Value();
    EXPECT_EQ(std::get<BlobData>(read_during.rows[0][0]).bytes[0], 20u);
    ASSERT_TRUE(reader.Commit().IsOk());
    ASSERT_TRUE(db->Checkpoint().IsOk());

    // 5) DROP TABLE releases pages onto free_page_head; Checkpoint() truncates trailing free pages back to OS
    ASSERT_TRUE(db->Execute("DROP TABLE blobs;").IsOk());
    auto hdr_before_ckpt = DatabaseInspector::InspectFileHeader(*db).Value();
    EXPECT_NE(hdr_before_ckpt.free_page_head, kInvalidPageId);
    ASSERT_TRUE(db->Checkpoint().IsOk());
    EXPECT_LT(std::filesystem::file_size(tmp.Path()), 64ULL * 1024ULL);
}

TEST(CanonLobIntegrityAndReclaimTest, CrashRecoveryReturnsUncommittedPageInitToFreeList) {
    TempDb tmp("lob_crash");
    std::vector<uint8_t> wal_backup;
    {
        auto db = Database::Open(tmp.Path()).Value();
        ASSERT_TRUE(db->Execute("CREATE TABLE c (id INT64 PRIMARY KEY, bin BLOB NOT NULL);").IsOk());
        ASSERT_TRUE(db->Checkpoint().IsOk());
    }
    // Append an uncommitted BeginTxn + PageInit to disk WAL without CommitTxn
    std::vector<uint8_t> db_bytes;
    {
        std::ifstream f(tmp.Path(), std::ios::binary);
        db_bytes.assign((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
    }
    const uint32_t new_pid = static_cast<uint32_t>(db_bytes.size() / kPageSize);
    {
        auto wal = detail::WalManager::Open(tmp.WalPath(), 50).Value();
        (void)wal.LogBegin(99).Value();
        std::vector<uint8_t> fake_lob(kPageSize, 0x33);
        fake_lob[0] = static_cast<uint8_t>(detail::PageType::LobData);
        (void)wal.LogPageInit(99, new_pid, fake_lob.data()).Value();
        ASSERT_TRUE(wal.Flush(true).IsOk());
    }

    auto recovered = Database::Open(tmp.Path()).Value();
    auto hdr = DatabaseInspector::InspectFileHeader(*recovered).Value();
    EXPECT_NE(hdr.free_page_head, kInvalidPageId);
    auto pages = DatabaseInspector::InspectPages(*recovered).Value();
    EXPECT_EQ(pages.at(new_pid).page_type_name, "Free");
}

TEST(CanonFormatVersionTest, RejectsV1FormatWithClearMigrationMessage) {
    TempDb tmp("v1_reject");
    {
        auto db = Database::Open(tmp.Path()).Value();
        db->Close();
    }
    // Patch version at +4 to 1 and recompute valid v1 header CRC
    std::vector<uint8_t> page0(kPageSize, 0);
    {
        std::ifstream f(tmp.Path(), std::ios::binary);
        f.read(reinterpret_cast<char*>(page0.data()), kPageSize);
    }
    detail::FileHeaderPage hdr{};
    detail::DeserializeFileHeader(page0.data(), hdr);
    hdr.version = 1;
    hdr.crc32 = 0;
    hdr.crc32 = detail::ComputeFileHeaderCrc(hdr);
    detail::SerializeFileHeader(hdr, page0.data());
    {
        std::fstream f(tmp.Path(), std::ios::in | std::ios::out | std::ios::binary);
        f.write(reinterpret_cast<const char*>(page0.data()), kPageSize);
        f.flush();
    }

    auto res = Database::Open(tmp.Path());
    ASSERT_TRUE(res.IsError());
    EXPECT_EQ(res.Code(), ErrorCode::CorruptedData);
    EXPECT_NE(res.Error().find("v1"), std::string::npos);
}

TEST(CanonVacuumAndDropIndexTest, ShrinksTrailingFreePagesAndDropsSecondaryIndex) {
    TempDb tmp("vacuum_dropidx");
    auto db = Database::Open(tmp.Path()).Value();
    ASSERT_TRUE(db->Execute("CREATE TABLE t (id INT64 PRIMARY KEY, tag CHAR(16) NOT NULL, bin BLOB NOT NULL);").IsOk());
    ASSERT_TRUE(db->Execute("CREATE INDEX idx_t_tag ON t (tag);").IsOk());

    const std::vector<uint8_t> big(256 * 1024, 0x7E);
    ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?, ?);", {Value{int64_t{1}}, Value{std::string{"alpha"}}, Value{BlobData{big}}}).IsOk());
    const uint64_t size_with_blob = std::filesystem::file_size(tmp.Path());
    EXPECT_GE(size_with_blob, 256ULL * 1024ULL);

    // Dropping constraint-backed PK index directly must fail
    EXPECT_TRUE(db->Execute("DROP INDEX __pk_t_id;").IsError());

    // Dropping secondary index & table, then running VACUUM must physically shrink .cdb on OS disk
    ASSERT_TRUE(db->Execute("DROP INDEX idx_t_tag;").IsOk());
    ASSERT_TRUE(db->Execute("DROP TABLE t;").IsOk());
    auto vac = db->Execute("VACUUM;");
    ASSERT_TRUE(vac.IsOk()) << vac.Error();

    const uint64_t size_after_vacuum = std::filesystem::file_size(tmp.Path());
    EXPECT_LT(size_after_vacuum, 64ULL * 1024ULL);

    auto hdr = DatabaseInspector::InspectFileHeader(*db).Value();
    EXPECT_EQ(hdr.page_count * kPageSize, size_after_vacuum);
}

TEST(CanonVacuumAndReclaimTest, ReclaimsDeadTupleSlotsPagesAndReusesSpaceOnUpdateAndDelete) {
    TempDb tmp("vacuum_dead_tuples");
    auto db = Database::Open(tmp.Path()).Value();
    ASSERT_TRUE(db->Execute("CREATE TABLE t (id INT32 PRIMARY KEY, v CHAR(100) NOT NULL);").IsOk());

    ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
    for (int32_t i = 1; i <= 200; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                {Value{i}, Value{std::string(80, 'a')}})
                        .IsOk());
    }
    ASSERT_TRUE(db->Execute("COMMIT;").IsOk());
    ASSERT_TRUE(db->Execute("VACUUM;").IsOk());
    const uint64_t size_initial = std::filesystem::file_size(tmp.Path());

    // Repeated updates accumulate dead tuple versions
    for (int round = 0; round < 10; ++round) {
        ASSERT_TRUE(db->Execute("UPDATE t SET v = ?;",
                                {Value{std::string(80, static_cast<char>('b' + round))}})
                        .IsOk());
    }
    const uint64_t size_bloated = std::filesystem::file_size(tmp.Path());
    EXPECT_GT(size_bloated, size_initial * 3);

    // R1: VACUUM reclaims dead slots, unlinks dead index entries, frees empty pages & truncates file
    auto vac1 = db->Execute("VACUUM;");
    ASSERT_TRUE(vac1.IsOk()) << vac1.Error();
    EXPECT_EQ(vac1.Value().affected_rows, 0u);
    EXPECT_NE(vac1.Value().message.find("B)"), std::string::npos);
    EXPECT_EQ(vac1.Value().message.rfind(" B)"), vac1.Value().message.size() - 3);
    const uint64_t size_reclaimed = std::filesystem::file_size(tmp.Path());
    EXPECT_LE(size_reclaimed, size_initial + kPageSize * 2);

    // Point lookups via PK index must only see the 200 live rows (0 dangling RIDs)
    auto cnt_res = db->Execute("SELECT COUNT(*) FROM t;").Value();
    EXPECT_EQ(std::get<int64_t>(cnt_res.rows[0][0]), 200);
    auto pt = db->Execute("SELECT id FROM t WHERE id = 150;").Value();
    ASSERT_EQ(pt.rows.size(), 1u);
    EXPECT_EQ(std::get<int32_t>(pt.rows[0][0]), 150);

    // Full delete + VACUUM shrinks table back to minimal footprint
    ASSERT_TRUE(db->Execute("DELETE FROM t;").IsOk());
    ASSERT_TRUE(db->Execute("VACUUM;").IsOk());
    const uint64_t size_empty = std::filesystem::file_size(tmp.Path());
    EXPECT_LT(size_empty, size_initial);

    // Re-insert 200 rows: total size stays bounded within size_initial (+ at most 1 page)
    ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
    for (int32_t i = 1; i <= 200; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                {Value{i}, Value{std::string(80, 'z')}})
                        .IsOk());
    }
    ASSERT_TRUE(db->Execute("COMMIT;").IsOk());
    EXPECT_LE(std::filesystem::file_size(tmp.Path()), size_initial + kPageSize * 2);
}

TEST(CanonBTreeReclaimTest, ShrinksIndexPagesAndHeightOnBulkDeleteAndMaintainsScanAccuracy) {
    TempDb tmp("btree_reclaim");
    auto db = Database::Open(tmp.Path()).Value();
    ASSERT_TRUE(db->Execute("CREATE TABLE bt (id INT64 PRIMARY KEY, k INT64 NOT NULL);").IsOk());
    ASSERT_TRUE(db->Execute("CREATE INDEX idx_bt_k ON bt (k);").IsOk());

    ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
    for (int64_t i = 1; i <= 1000; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO bt VALUES (?, ?);", {Value{i}, Value{i}}).IsOk());
    }
    ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

    auto bt_before = DatabaseInspector::InspectBTree(*db, "idx_bt_k").Value();
    EXPECT_EQ(bt_before.total_entries, 1000u);
    EXPECT_GE(bt_before.height, 2u);
    EXPECT_GE(bt_before.total_nodes, 3u);

    ASSERT_TRUE(db->Execute("DELETE FROM bt WHERE id <= 990;").IsOk());
    ASSERT_TRUE(db->Execute("VACUUM;").IsOk());

    auto bt_after = DatabaseInspector::InspectBTree(*db, "idx_bt_k").Value();
    EXPECT_EQ(bt_after.total_entries, 10u);
    EXPECT_LE(bt_after.total_nodes, 2u);

    auto range_res = db->Execute("SELECT id FROM bt WHERE k >= 991 AND k <= 1000 ORDER BY k ASC;").Value();
    ASSERT_EQ(range_res.rows.size(), 10u);
    EXPECT_EQ(std::get<int64_t>(range_res.rows[0][0]), 991);
    EXPECT_EQ(std::get<int64_t>(range_res.rows[9][0]), 1000);

    // Deleting remaining 10 rows + VACUUM collapses tree root to kInvalidPageId (0 pages)
    ASSERT_TRUE(db->Execute("DELETE FROM bt;").IsOk());
    ASSERT_TRUE(db->Execute("VACUUM;").IsOk());
    auto bt_empty = DatabaseInspector::InspectBTree(*db, "idx_bt_k").Value();
    EXPECT_EQ(bt_empty.total_entries, 0u);
    EXPECT_EQ(bt_empty.total_nodes, 0u);
    EXPECT_EQ(bt_empty.root_page_id, kInvalidPageId);
}

TEST(CanonSqlParserBomAndQuotesTest, StripsLeadingUtf8BomAndParsesQuotedIdentifiers) {
    TempDb tmp("utf8_bom");
    auto db = Database::Open(tmp.Path()).Value();

    const std::string bom_create = "\xEF\xBB\xBF" "CREATE TABLE \"bom_t\" (\"id\" INT32 PRIMARY KEY, \"note\" CHAR(24) NOT NULL);";
    const std::string bom_insert = "\xEF\xBB\xBF" "INSERT INTO \"bom_t\" (\"id\", \"note\") VALUES (1, 'bom-ok');";
    const std::string bom_select = "\xEF\xBB\xBF" "SELECT \"id\", \"note\" FROM \"bom_t\" WHERE \"id\" = 1;";

    ASSERT_TRUE(db->Execute(bom_create).IsOk());
    ASSERT_TRUE(db->Execute(bom_insert).IsOk());
    auto res = db->Execute(bom_select);
    ASSERT_TRUE(res.IsOk()) << res.Error();
    ASSERT_EQ(res.Value().rows.size(), 1u);
    EXPECT_EQ(std::get<int32_t>(res.Value().rows[0][0]), 1);
    EXPECT_EQ(std::get<std::string>(res.Value().rows[0][1]), "bom-ok");
}

TEST(CanonOuterJoinRejectionTest, SupportsRightFullCrossJoinsAndRejectsMalformedOrNaturalJoins) {
    TempDb tmp("outer_join_phase7");
    auto db = Database::Open(tmp.Path()).Value();

    ASSERT_TRUE(db->Execute("CREATE TABLE oj_a (id INT32 PRIMARY KEY, nm CHAR(8) NOT NULL);").IsOk());
    ASSERT_TRUE(db->Execute("CREATE TABLE oj_b (id INT32 PRIMARY KEY, aid INT32 NOT NULL);").IsOk());
    ASSERT_TRUE(db->Execute("INSERT INTO oj_a VALUES (1,'x'),(2,'y'),(3,'z');").IsOk());
    ASSERT_TRUE(db->Execute("INSERT INTO oj_b VALUES (10,1),(11,1),(12,2),(13,99);").IsOk());

    for (const char* bad_sql : {
             "SELECT oj_a.nm FROM oj_a NATURAL JOIN oj_b ON oj_a.id = oj_b.aid;",
             "SELECT oj_a.nm FROM oj_a INNER JOIN oj_b LEFT ON oj_a.id = oj_b.aid;",
         }) {
        auto res = db->Execute(bad_sql);
        ASSERT_TRUE(res.IsError()) << "Unexpectedly succeeded: " << bad_sql;
        EXPECT_EQ(res.Code(), ErrorCode::SyntaxError) << bad_sql;
    }

    // LEFT JOIN & LEFT OUTER JOIN (unmatched oj_a.id=3)
    for (const char* lsql : {
             "SELECT oj_a.id, oj_a.nm, oj_b.id FROM oj_a LEFT JOIN oj_b ON oj_a.id = oj_b.aid ORDER BY oj_a.id ASC;",
             "SELECT oj_a.id, oj_a.nm, oj_b.id FROM oj_a LEFT OUTER JOIN oj_b ON oj_a.id = oj_b.aid ORDER BY oj_a.id ASC;",
         }) {
        auto lj = db->Execute(lsql);
        ASSERT_TRUE(lj.IsOk()) << lj.Error();
        ASSERT_EQ(lj.Value().rows.size(), 4u); // id=1 (2 rows), id=2 (1 row), id=3 (NULL)
        EXPECT_EQ(std::get<int32_t>(lj.Value().rows[3][0]), 3);
        EXPECT_EQ(std::get<std::string>(lj.Value().rows[3][1]), "z");
        EXPECT_TRUE(IsNull(lj.Value().rows[3][2]));
    }

    // RIGHT JOIN preserves unmatched right row (oj_b.id=13, aid=99)
    auto rj = db->Execute("SELECT oj_a.id, oj_b.id FROM oj_a RIGHT JOIN oj_b ON oj_a.id = oj_b.aid ORDER BY oj_b.id ASC;");
    ASSERT_TRUE(rj.IsOk()) << rj.Error();
    ASSERT_EQ(rj.Value().rows.size(), 4u);
    EXPECT_TRUE(IsNull(rj.Value().rows[3][0]));
    EXPECT_EQ(std::get<int32_t>(rj.Value().rows[3][1]), 13);

    // FULL OUTER JOIN preserves BOTH unmatched left (id=3) AND unmatched right (id=13)
    auto fj = db->Execute("SELECT oj_a.id, oj_b.id FROM oj_a FULL OUTER JOIN oj_b ON oj_a.id = oj_b.aid;");
    ASSERT_TRUE(fj.IsOk()) << fj.Error();
    ASSERT_EQ(fj.Value().rows.size(), 5u);

    // CROSS JOIN produces 3 * 4 = 12 Cartesian product rows
    auto cj = db->Execute("SELECT COUNT(*) FROM oj_a CROSS JOIN oj_b;");
    ASSERT_TRUE(cj.IsOk()) << cj.Error();
    EXPECT_EQ(std::get<int64_t>(cj.Value().rows[0][0]), 12);

    // anti-join pattern: LEFT JOIN ... WHERE right.col IS NULL
    auto anti = db->Execute("SELECT oj_a.id FROM oj_a LEFT JOIN oj_b ON oj_a.id = oj_b.aid WHERE oj_b.id IS NULL;");
    ASSERT_TRUE(anti.IsOk()) << anti.Error();
    ASSERT_EQ(anti.Value().rows.size(), 1u);
    EXPECT_EQ(std::get<int32_t>(anti.Value().rows[0][0]), 3);

    // INNER JOIN (3 matched rows)
    auto ok = db->Execute("SELECT oj_a.nm, oj_b.aid FROM oj_a INNER JOIN oj_b ON oj_a.id = oj_b.aid;");
    ASSERT_TRUE(ok.IsOk()) << ok.Error();
    EXPECT_EQ(ok.Value().rows.size(), 3u);

    // Plain alias works normally
    auto alias_ok = db->Execute("SELECT t.nm FROM oj_a t WHERE t.id = 3;");
    ASSERT_TRUE(alias_ok.IsOk()) << alias_ok.Error();
    ASSERT_EQ(alias_ok.Value().rows.size(), 1u);
    EXPECT_EQ(std::get<std::string>(alias_ok.Value().rows[0][0]), "z");
}

TEST(CanonConcurrencyStressTest, MultiThreadTransactionsAndWriteConflictConsistency) {
    TempDb tmp("thread_stress");
    auto db = Database::Open(tmp.Path()).Value();
    ASSERT_TRUE(db->Execute("CREATE TABLE mt (id INT64 PRIMARY KEY, val INT64 NOT NULL);").IsOk());

    constexpr int kThreads = 8;
    constexpr int kRowsPerThread = 125; // 8 * 125 = 1000 total rows
    std::atomic<int> committed_inserts{0};
    std::atomic<int> unexpected_errors{0};

    {
        std::vector<std::thread> workers;
        workers.reserve(kThreads);
        for (int t = 0; t < kThreads; ++t) {
            workers.emplace_back([&, t]() {
                for (int j = 0; j < kRowsPerThread; ++j) {
                    const int64_t id = static_cast<int64_t>(t) * kRowsPerThread + j + 1;
                    auto tr = db->BeginTransaction();
                    if (tr.IsError()) {
                        ++unexpected_errors;
                        continue;
                    }
                    auto tx = std::move(tr).Value();
                    auto ir = tx.Execute("INSERT INTO mt VALUES (?, ?);", {Value{id}, Value{id}});
                    if (ir.IsError()) {
                        ++unexpected_errors;
                        continue;
                    }
                    if (j % 25 == 0) {
                        auto sr = tx.Execute("SELECT COUNT(*) FROM mt;");
                        if (sr.IsError()) {
                            ++unexpected_errors;
                            continue;
                        }
                    }
                    if (tx.Commit().IsOk()) {
                        ++committed_inserts;
                    } else {
                        ++unexpected_errors;
                    }
                }
            });
        }
        for (auto& w : workers) w.join();
    }

    EXPECT_EQ(unexpected_errors.load(), 0);
    EXPECT_EQ(committed_inserts.load(), kThreads * kRowsPerThread);

    auto agg = db->Execute("SELECT COUNT(*), SUM(val) FROM mt;").Value();
    EXPECT_EQ(std::get<int64_t>(agg.rows[0][0]), 1000);
    EXPECT_EQ(std::get<int64_t>(agg.rows[0][1]), 500500);

    // Concurrent WriteConflict race on row id=1 using simultaneous snapshots
    std::vector<Transaction> race_txns;
    for (int t = 0; t < kThreads; ++t) {
        race_txns.push_back(db->BeginTransaction().Value());
    }
    std::atomic<int> update_wins{0};
    std::atomic<int> write_conflicts{0};
    {
        std::vector<std::thread> racers;
        racers.reserve(kThreads);
        for (int t = 0; t < kThreads; ++t) {
            racers.emplace_back([&, t]() {
                auto ur = race_txns[t].Execute("UPDATE mt SET val = ? WHERE id = 1;",
                                               {Value{static_cast<int64_t>(10000 + t)}});
                if (ur.IsOk()) {
                    if (race_txns[t].Commit().IsOk()) {
                        ++update_wins;
                    }
                } else if (ur.Code() == ErrorCode::WriteConflict) {
                    ++write_conflicts;
                    (void)race_txns[t].Rollback();
                }
            });
        }
        for (auto& w : racers) w.join();
    }

    EXPECT_EQ(update_wins.load(), 1);
    EXPECT_EQ(write_conflicts.load(), kThreads - 1);
}

TEST(CanonSqlExtensionsTest, SupportsInLikeDistinctHavingMultiOrderByOffsetCompositeIndexAndCheckpoint) {
    TempDb tmp("sql_ext");
    {
        auto db = Database::Open(tmp.Path()).Value();
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE sales ("
            "id INT32 PRIMARY KEY, "
            "dept CHAR(16) NOT NULL, "
            "yr INT32 NOT NULL, "
            "emp CHAR(16), "
            "amount INT32 NOT NULL, "
            "note CLOB);").IsOk());

        ASSERT_TRUE(db->Execute(
            "INSERT INTO sales VALUES "
            "(1, 'eng', 2025, 'alice', 100, CLOB 'alpha-team'), "
            "(2, 'eng', 2025, 'bob',   200, CLOB 'beta-core'), "
            "(3, 'eng', 2026, 'carol', 150, CLOB '한국어테스트'), "
            "(4, 'eng', 2026, NULL,     50, NULL), "
            "(5, 'sales', 2025, 'dave', 300, CLOB 'apac-east'), "
            "(6, 'sales', 2026, 'eve',   80, CLOB 'emea-west'), "
            "(7, 'hr',   2025, NULL,    120, NULL);").IsOk());

        // 1. IN (...) and NOT IN (...) with index optimization + NULL SQL semantics
        auto exp_in = db->Execute("EXPLAIN SELECT id FROM sales WHERE id IN (1, 3, 5);");
        ASSERT_TRUE(exp_in.IsOk()) << exp_in.Error();
        std::string in_plan;
        for (const auto& r : exp_in.Value().rows) in_plan += std::get<std::string>(r[0]) + "\n";
        EXPECT_NE(in_plan.find("IndexInScan"), std::string::npos) << in_plan;

        auto in_r = db->Execute("SELECT id FROM sales WHERE id IN (5, ?, 1) ORDER BY id ASC;", {Value{int32_t{3}}});
        ASSERT_TRUE(in_r.IsOk()) << in_r.Error();
        ASSERT_EQ(in_r.Value().rows.size(), 3u);
        EXPECT_EQ(std::get<int32_t>(in_r.Value().rows[0][0]), 1);
        EXPECT_EQ(std::get<int32_t>(in_r.Value().rows[1][0]), 3);
        EXPECT_EQ(std::get<int32_t>(in_r.Value().rows[2][0]), 5);

        auto nin_r = db->Execute("SELECT id FROM sales WHERE emp NOT IN ('alice', 'dave') ORDER BY id ASC;");
        ASSERT_TRUE(nin_r.IsOk()) << nin_r.Error();
        // NULL emp rows (4, 7) must not match NOT IN
        ASSERT_EQ(nin_r.Value().rows.size(), 3u);
        EXPECT_EQ(std::get<int32_t>(nin_r.Value().rows[0][0]), 2);
        EXPECT_EQ(std::get<int32_t>(nin_r.Value().rows[1][0]), 3);
        EXPECT_EQ(std::get<int32_t>(nin_r.Value().rows[2][0]), 6);

        // NULL inside NOT IN yields empty result in SQL 3-valued logic
        auto nin_null = db->Execute("SELECT id FROM sales WHERE dept NOT IN ('hr', NULL);");
        ASSERT_TRUE(nin_null.IsOk());
        EXPECT_TRUE(nin_null.Value().rows.empty());

        // 2. Multi-column ORDER BY + LIMIT + OFFSET
        auto mob = db->Execute("SELECT id, dept, amount FROM sales ORDER BY dept ASC, amount DESC LIMIT 3 OFFSET 1;");
        ASSERT_TRUE(mob.IsOk()) << mob.Error();
        ASSERT_EQ(mob.Value().rows.size(), 3u);
        // Sorted by (dept ASC, amount DESC): (2,eng,200), (3,eng,150), (1,eng,100), (4,eng,50), (7,hr,120), (5,sales,300), (6,sales,80)
        // Skipping first (id=2), next 3 are 3, 1, 4
        EXPECT_EQ(std::get<int32_t>(mob.Value().rows[0][0]), 3);
        EXPECT_EQ(std::get<int32_t>(mob.Value().rows[1][0]), 1);
        EXPECT_EQ(std::get<int32_t>(mob.Value().rows[2][0]), 4);

        auto off_only = db->Execute("SELECT id FROM sales ORDER BY id ASC OFFSET 5;");
        ASSERT_TRUE(off_only.IsOk()) << off_only.Error();
        ASSERT_EQ(off_only.Value().rows.size(), 2u);
        EXPECT_EQ(std::get<int32_t>(off_only.Value().rows[0][0]), 6);
        EXPECT_EQ(std::get<int32_t>(off_only.Value().rows[1][0]), 7);

        // 3. DISTINCT (including NULL deduplication + ORDER BY guard)
        auto dist_dept = db->Execute("SELECT DISTINCT dept FROM sales ORDER BY dept DESC;");
        ASSERT_TRUE(dist_dept.IsOk()) << dist_dept.Error();
        ASSERT_EQ(dist_dept.Value().rows.size(), 3u);
        EXPECT_EQ(std::get<std::string>(dist_dept.Value().rows[0][0]), "sales");
        EXPECT_EQ(std::get<std::string>(dist_dept.Value().rows[1][0]), "hr");
        EXPECT_EQ(std::get<std::string>(dist_dept.Value().rows[2][0]), "eng");

        auto dist_emp = db->Execute("SELECT DISTINCT emp FROM sales ORDER BY emp ASC;");
        ASSERT_TRUE(dist_emp.IsOk()) << dist_emp.Error();
        // 5 distinct names + 1 deduplicated NULL = 6 rows
        EXPECT_EQ(dist_emp.Value().rows.size(), 6u);

        auto dist_bad_ord = db->Execute("SELECT DISTINCT dept FROM sales ORDER BY id;");
        EXPECT_TRUE(dist_bad_ord.IsError());

        // 4. HAVING (aggregate expr, alias, GROUP BY col, global empty-table HAVING)
        auto hav = db->Execute(
            "SELECT dept, COUNT(*) AS cnt, SUM(amount) AS total "
            "FROM sales GROUP BY dept HAVING COUNT(*) >= 2 AND total >= 380 ORDER BY total ASC;");
        ASSERT_TRUE(hav.IsOk()) << hav.Error();
        ASSERT_EQ(hav.Value().rows.size(), 2u);
        EXPECT_EQ(std::get<std::string>(hav.Value().rows[0][0]), "sales"); // 380
        EXPECT_EQ(std::get<std::string>(hav.Value().rows[1][0]), "eng");   // 500

        auto hav_off = db->Execute(
            "SELECT dept, SUM(amount) AS total FROM sales GROUP BY dept ORDER BY total DESC LIMIT 1 OFFSET 1;");
        ASSERT_TRUE(hav_off.IsOk()) << hav_off.Error();
        ASSERT_EQ(hav_off.Value().rows.size(), 1u);
        EXPECT_EQ(std::get<std::string>(hav_off.Value().rows[0][0]), "sales");

        auto hav_empty = db->Execute("SELECT COUNT(*) FROM sales WHERE id = -999 HAVING COUNT(*) > 0;");
        ASSERT_TRUE(hav_empty.IsOk()) << hav_empty.Error();
        EXPECT_TRUE(hav_empty.Value().rows.empty());

        auto bad_where_agg = db->Execute("SELECT id FROM sales WHERE COUNT(*) > 1;");
        EXPECT_TRUE(bad_where_agg.IsError());

        // 5. Composite Index + prefix & full lookup + uniqueness + LIKE prefix optimization
        ASSERT_TRUE(db->Execute("CREATE INDEX ix_dept_yr ON sales (dept, yr);").IsOk());
        ASSERT_TRUE(db->Execute("CREATE UNIQUE INDEX uq_dept_emp ON sales (dept, emp);").IsOk());

        auto dup_comp = db->Execute("INSERT INTO sales VALUES (8, 'eng', 2025, 'alice', 10, NULL);");
        EXPECT_EQ(dup_comp.Code(), ErrorCode::UniqueViolation);

        // Full composite equality -> IndexPointScan
        auto exp_full = db->Execute("EXPLAIN SELECT id FROM sales WHERE dept = 'eng' AND yr = 2026;");
        ASSERT_TRUE(exp_full.IsOk()) << exp_full.Error();
        std::string full_plan;
        for (const auto& r : exp_full.Value().rows) full_plan += std::get<std::string>(r[0]) + "\n";
        EXPECT_NE(full_plan.find("IndexPointScan"), std::string::npos) << full_plan;
        EXPECT_NE(full_plan.find("ix_dept_yr"), std::string::npos) << full_plan;

        auto comp_full = db->Execute("SELECT id FROM sales WHERE dept = 'eng' AND yr = 2026 ORDER BY id ASC;");
        ASSERT_TRUE(comp_full.IsOk()) << comp_full.Error();
        ASSERT_EQ(comp_full.Value().rows.size(), 2u);
        EXPECT_EQ(std::get<int32_t>(comp_full.Value().rows[0][0]), 3);
        EXPECT_EQ(std::get<int32_t>(comp_full.Value().rows[1][0]), 4);

        // Leading prefix + range on second column -> IndexRangeScan
        auto exp_pref = db->Execute("EXPLAIN SELECT id FROM sales WHERE dept = 'eng' AND yr >= 2025;");
        ASSERT_TRUE(exp_pref.IsOk()) << exp_pref.Error();
        std::string pref_plan;
        for (const auto& r : exp_pref.Value().rows) pref_plan += std::get<std::string>(r[0]) + "\n";
        EXPECT_NE(pref_plan.find("IndexRangeScan"), std::string::npos) << pref_plan;

        // LIKE prefix optimization on leading CHAR column + UTF-8 '_' + CLOB LIKE
        auto exp_like = db->Execute("EXPLAIN SELECT id FROM sales WHERE dept LIKE 'en%';");
        ASSERT_TRUE(exp_like.IsOk()) << exp_like.Error();
        std::string like_plan;
        for (const auto& r : exp_like.Value().rows) like_plan += std::get<std::string>(r[0]) + "\n";
        EXPECT_NE(like_plan.find("IndexRangeScan"), std::string::npos) << like_plan;

        auto like_pre = db->Execute("SELECT id FROM sales WHERE dept LIKE 'sa%';");
        ASSERT_TRUE(like_pre.IsOk()) << like_pre.Error();
        EXPECT_EQ(like_pre.Value().rows.size(), 2u);

        auto like_clob = db->Execute("SELECT id FROM sales WHERE note LIKE '%국어테_트';");
        ASSERT_TRUE(like_clob.IsOk()) << like_clob.Error();
        ASSERT_EQ(like_clob.Value().rows.size(), 1u);
        EXPECT_EQ(std::get<int32_t>(like_clob.Value().rows[0][0]), 3);

        auto like_neg = db->Execute("SELECT id FROM sales WHERE dept NOT LIKE 'en%' ORDER BY id ASC;");
        ASSERT_TRUE(like_neg.IsOk()) << like_neg.Error();
        EXPECT_EQ(like_neg.Value().rows.size(), 3u);

        auto like_bad_col = db->Execute("SELECT id FROM sales WHERE id LIKE '1%';");
        EXPECT_EQ(like_bad_col.Code(), ErrorCode::TypeMismatch);

        // Oversized composite key (>256B) rejected cleanly
        ASSERT_TRUE(db->Execute("CREATE TABLE wide_c (a CHAR(150), b CHAR(150));").IsOk());
        auto wide_idx = db->Execute("CREATE INDEX ix_wide ON wide_c (a, b);");
        EXPECT_EQ(wide_idx.Code(), ErrorCode::InvalidArgument);

        // 6. CHECKPOINT SQL
        auto cp = db->Execute("CHECKPOINT;");
        ASSERT_TRUE(cp.IsOk()) << cp.Error();
        EXPECT_EQ(cp.Value().affected_rows, 0u);
        EXPECT_EQ(cp.Value().message, "Checkpoint completed");
    }

    // Reopen and verify composite index metadata + queries persist cleanly across reload
    auto db2 = Database::Open(tmp.Path()).Value();
    auto comp_reload = db2->Execute("SELECT id FROM sales WHERE dept = 'eng' AND yr = 2025 ORDER BY id ASC;");
    ASSERT_TRUE(comp_reload.IsOk()) << comp_reload.Error();
    ASSERT_EQ(comp_reload.Value().rows.size(), 2u);
    EXPECT_EQ(std::get<int32_t>(comp_reload.Value().rows[0][0]), 1);
    EXPECT_EQ(std::get<int32_t>(comp_reload.Value().rows[1][0]), 2);

    // Delete + VACUUM must maintain composite index cleanly
    ASSERT_TRUE(db2->Execute("DELETE FROM sales WHERE id = 1;").IsOk());
    ASSERT_TRUE(db2->Execute("VACUUM;").IsOk());
    auto comp_after_vac = db2->Execute("SELECT id FROM sales WHERE dept = 'eng' AND yr = 2025;");
    ASSERT_TRUE(comp_after_vac.IsOk()) << comp_after_vac.Error();
    ASSERT_EQ(comp_after_vac.Value().rows.size(), 1u);
    EXPECT_EQ(std::get<int32_t>(comp_after_vac.Value().rows[0][0]), 2);
}

TEST(CanonPhase3ConcurrencyAndPlannerTest, ReadParallelismMixedStressStatsInljPrefetchAndExclusiveLock) {
    TempDb tmp("phase3");
    {
        DbConfig cfg;
        cfg.buffer_pool_pages = 32; // Small 256 KB pool to test evictions & prefetch
        cfg.sync_wal_on_commit = false;
        cfg.enable_prefetch = true;
        auto db = Database::Open(tmp.Path(), cfg).Value();

        ASSERT_TRUE(db->Execute("CREATE TABLE dim (id INT32 PRIMARY KEY, tag CHAR(16) NOT NULL);").IsOk());
        ASSERT_TRUE(db->Execute("CREATE TABLE big (id INT32 PRIMARY KEY, dim_id INT32 NOT NULL, pad CHAR(200) NOT NULL);").IsOk());
        ASSERT_TRUE(db->Execute("CREATE INDEX ix_big_dim ON big (dim_id);").IsOk());

        ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
        for (int32_t i = 1; i <= 15; ++i) {
            ASSERT_TRUE(db->Execute("INSERT INTO dim VALUES (?, ?);", {Value{i}, Value{"tag-" + std::to_string(i)}}).IsOk());
        }
        for (int32_t i = 1; i <= 1500; ++i) {
            const int32_t did = (i % 15) + 1;
            ASSERT_TRUE(db->Execute("INSERT INTO big VALUES (?, ?, ?);",
                                    {Value{i}, Value{did}, Value{std::string(180, 'p')}}).IsOk());
        }
        ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

        // 3-3: VACUUM collects row/NDV stats; EXPLAIN reports est_rows & picks IndexNestedLoopJoin (3-2)
        ASSERT_TRUE(db->Execute("VACUUM;").IsOk());

        auto exp_join = db->Execute(
            "EXPLAIN SELECT d.id, b.id FROM dim d INNER JOIN big b ON d.id = b.dim_id;");
        ASSERT_TRUE(exp_join.IsOk()) << exp_join.Error();
        std::string plan_txt;
        for (const auto& r : exp_join.Value().rows) plan_txt += std::get<std::string>(r[0]) + "\n";
        EXPECT_NE(plan_txt.find("IndexNestedLoopJoin"), std::string::npos) << plan_txt;
        EXPECT_NE(plan_txt.find("est_rows="), std::string::npos) << plan_txt;

        auto inlj_res = db->Execute(
            "SELECT COUNT(*), MIN(b.id), MAX(b.id) FROM dim d INNER JOIN big b ON d.id = b.dim_id;");
        ASSERT_TRUE(inlj_res.IsOk()) << inlj_res.Error();
        EXPECT_EQ(std::get<int64_t>(inlj_res.Value().rows[0][0]), 1500);
        EXPECT_EQ(std::get<int32_t>(inlj_res.Value().rows[0][1]), 1);
        EXPECT_EQ(std::get<int32_t>(inlj_res.Value().rows[0][2]), 1500);

        // Reversed join order also picks INLJ with dim as outer and big as inner
        auto exp_rev = db->Execute(
            "EXPLAIN SELECT b.id, d.tag FROM big b INNER JOIN dim d ON b.dim_id = d.id;");
        ASSERT_TRUE(exp_rev.IsOk()) << exp_rev.Error();
        std::string rev_txt;
        for (const auto& r : exp_rev.Value().rows) rev_txt += std::get<std::string>(r[0]) + "\n";
        EXPECT_NE(rev_txt.find("IndexNestedLoopJoin"), std::string::npos) << rev_txt;

        // 3-4: Range scan over larger-than-pool dataset (1500 * ~240B > 32 * 8KB pool) returns exact ordered rows
        auto rng = db->Execute("SELECT id FROM big WHERE id BETWEEN 400 AND 899;");
        ASSERT_TRUE(rng.IsOk()) << rng.Error();
        ASSERT_EQ(rng.Value().rows.size(), 500u);
        EXPECT_EQ(std::get<int32_t>(rng.Value().rows.front()[0]), 400);
        EXPECT_EQ(std::get<int32_t>(rng.Value().rows.back()[0]), 899);

        // 3-1: Mixed parallel readers + concurrent writers preserve Snapshot Isolation
        std::atomic<int> read_errors{0};
        std::atomic<int> write_errors{0};
        std::atomic<bool> stop_flag{false};

        std::vector<std::thread> readers;
        for (int t = 0; t < 8; ++t) {
            readers.emplace_back([&, t]() {
                for (int i = 0; i < 60 && !stop_flag.load(); ++i) {
                    const int32_t target = ((t * 60 + i) % 1500) + 1;
                    auto qr = db->Execute("SELECT id, dim_id FROM big WHERE id = ?;", {Value{target}});
                    if (qr.IsError() || qr.Value().rows.size() != 1u ||
                        std::get<int32_t>(qr.Value().rows[0][0]) != target) {
                        ++read_errors;
                    }
                    if (i % 15 == 0) {
                        auto ar = db->Execute("SELECT COUNT(*) FROM dim;");
                        if (ar.IsError() || std::get<int64_t>(ar.Value().rows[0][0]) < 15) {
                            ++read_errors;
                        }
                    }
                }
            });
        }
        std::thread writer([&]() {
            for (int32_t w = 1501; w <= 1525; ++w) {
                if (db->Execute("INSERT INTO big VALUES (?, 1, 'live-writer');", {Value{w}}).IsError()) {
                    ++write_errors;
                }
            }
        });
        writer.join();
        for (auto& r : readers) r.join();
        EXPECT_EQ(read_errors.load(), 0);
        EXPECT_EQ(write_errors.load(), 0);

        // 3-5: Second write-mode open on the same DB file must fail cleanly (OS lock / flock)
        auto second_open = Database::Open(tmp.Path(), cfg);
        EXPECT_TRUE(second_open.IsError());
        EXPECT_EQ(second_open.Code(), ErrorCode::IoError);

        db->Close();
    }
}

TEST(CanonByteReportRegressionTest, PostRecoveryVacuumChainInteriorWalBitFlipAndLobRefFlags) {
    // 1. Finding A & C: crash after committed LOB update -> reopen -> VACUUM -> chain & free-list stay intact
    {
        TempDb tmp("vac_chain_reg");
        {
            auto db = Database::Open(tmp.Path()).Value();
            ASSERT_TRUE(db->Execute(
                "CREATE TABLE allt (id INT32 PRIMARY KEY, big INT64 NOT NULL, nm CHAR(32) UNIQUE, doc CLOB, bin BLOB);").IsOk());
            ASSERT_TRUE(db->Execute("CREATE INDEX idx_allt_big ON allt (big);").IsOk());
            ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
            for (int32_t i = 1; i <= 120; ++i) {
                std::string nm = "row_" + std::to_string(i);
                Value doc = (i % 4 == 0) ? Value{ClobData{std::string(9000, 'a' + (i % 20))}} : Value{};
                Value bin = (i % 5 == 0) ? Value{BlobData{std::vector<uint8_t>(9500, static_cast<uint8_t>(i))}} : Value{};
                ASSERT_TRUE(db->Execute("INSERT INTO allt VALUES (?, ?, ?, ?, ?);",
                                        {Value{i}, Value{int64_t(i * 10)}, Value{nm}, doc, bin}).IsOk());
            }
            ASSERT_TRUE(db->Execute("COMMIT;").IsOk());
            ASSERT_TRUE(db->Execute("DELETE FROM allt WHERE id BETWEEN 10 AND 25;").IsOk());
            db->Close();
        }

        // Simulate abrupt crash immediately after committed UPDATE (copy WAL aside before Close overwrites it)
        std::filesystem::path saved_wal = tmp.WalPath();
        saved_wal += ".crash_snap";
        std::filesystem::path saved_db = tmp.Path();
        saved_db += ".crash_snap";
        {
            DbConfig cfg;
            cfg.sync_wal_on_commit = true;
            auto db = Database::Open(tmp.Path(), cfg).Value();
            ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
            ASSERT_TRUE(db->Execute("UPDATE allt SET big = -2 WHERE id BETWEEN 30 AND 50;").IsOk());
            ASSERT_TRUE(db->Execute("COMMIT;").IsOk());
            std::filesystem::copy_file(tmp.Path(), saved_db, std::filesystem::copy_options::overwrite_existing);
            std::filesystem::copy_file(tmp.WalPath(), saved_wal, std::filesystem::copy_options::overwrite_existing);
            db->Close();
        }
        std::filesystem::copy_file(saved_db, tmp.Path(), std::filesystem::copy_options::overwrite_existing);
        std::filesystem::copy_file(saved_wal, tmp.WalPath(), std::filesystem::copy_options::overwrite_existing);
        std::filesystem::remove(saved_db);
        std::filesystem::remove(saved_wal);

        auto db2 = Database::Open(tmp.Path()).Value();
        ASSERT_TRUE(db2->Execute("VACUUM;").IsOk());

        auto seq_r = db2->Execute("SELECT COUNT(*) FROM allt;").Value();
        auto idx_r = db2->Execute("SELECT COUNT(*) FROM allt WHERE id BETWEEN 1 AND 1000;").Value();
        EXPECT_EQ(std::get<int64_t>(seq_r.rows[0][0]), 104);
        EXPECT_EQ(std::get<int64_t>(idx_r.rows[0][0]), 104);

        // Verify zero orphaned TupleData pages and zero Free list mismatch
        auto pages = DatabaseInspector::InspectPages(*db2).Value();
        auto schema = DatabaseInspector::InspectSchema(*db2).Value();
        ASSERT_EQ(schema.tables.size(), 1u);
        std::set<uint32_t> owned_tuple;
        uint32_t free_type_cnt = 0;
        std::unordered_map<uint32_t, InspectedPageSummary> pmap;
        for (const auto& p : pages) {
            pmap[p.page_id] = p;
            if (p.page_type == static_cast<uint8_t>(detail::PageType::TupleData) &&
                p.table_id == schema.tables[0].schema.table_id) {
                owned_tuple.insert(p.page_id);
            }
            if (p.page_type == static_cast<uint8_t>(detail::PageType::Free)) ++free_type_cnt;
        }
        std::set<uint32_t> chain_tuple;
        uint32_t cur = schema.tables[0].first_page_id;
        uint32_t tail = kInvalidPageId;
        while (cur != kInvalidPageId) {
            ASSERT_TRUE(chain_tuple.insert(cur).second);
            tail = cur;
            cur = pmap.at(cur).next_page_id;
        }
        EXPECT_EQ(owned_tuple, chain_tuple);
        EXPECT_EQ(tail, schema.tables[0].last_page_id);
        db2->Close();

        // Verify Free list chain length == count of PageType::Free pages on disk (Finding A/C)
        auto dm_chk = detail::DiskManager::Open(tmp.Path()).Value();
        uint32_t fp = dm_chk.Header().free_page_head;
        uint32_t free_chain_len = 0;
        std::vector<uint8_t> fbuf(kPageSize, 0);
        while (fp != kInvalidPageId) {
            ++free_chain_len;
            ASSERT_TRUE(dm_chk.ReadPage(fp, fbuf.data()).IsOk());
            fp = detail::ReadFreePageNext(fbuf.data());
        }
        EXPECT_EQ(free_chain_len, free_type_cnt);
        dm_chk.Close();
    }

    // 2. Finding B: 1-bit flip inside interior WAL frame refuses silent commit loss by default
    {
        TempDb tmp("wal_bitflip");
        std::filesystem::path crash_db = tmp.Path();
        crash_db += ".snap";
        std::filesystem::path crash_wal = tmp.WalPath();
        crash_wal += ".snap";
        {
            auto db = Database::Open(tmp.Path()).Value();
            ASSERT_TRUE(db->Execute("CREATE TABLE side (id INT64 PRIMARY KEY, v INT64 NOT NULL);").IsOk());
            ASSERT_TRUE(db->Execute("INSERT INTO side VALUES (1, 100);").IsOk());
            db->Close();
        }
        {
            auto db = Database::Open(tmp.Path()).Value();
            ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
            ASSERT_TRUE(db->Execute("INSERT INTO side VALUES (2, 200);").IsOk());
            ASSERT_TRUE(db->Execute("COMMIT;").IsOk());
            std::filesystem::copy_file(tmp.Path(), crash_db, std::filesystem::copy_options::overwrite_existing);
            std::filesystem::copy_file(tmp.WalPath(), crash_wal, std::filesystem::copy_options::overwrite_existing);
            db->Close();
        }
        std::filesystem::copy_file(crash_db, tmp.Path(), std::filesystem::copy_options::overwrite_existing);
        std::filesystem::copy_file(crash_wal, tmp.WalPath(), std::filesystem::copy_options::overwrite_existing);
        std::filesystem::remove(crash_db);
        std::filesystem::remove(crash_wal);

        // Flip 1 bit inside first WAL frame payload (after 16B file header + 8B frame header + 25B fixed fields)
        {
            std::fstream wf(tmp.WalPath(), std::ios::binary | std::ios::in | std::ios::out);
            ASSERT_TRUE(wf.is_open());
            wf.seekg(16 + 8 + 10);
            char b = 0;
            wf.read(&b, 1);
            b ^= 0x20;
            wf.seekp(16 + 8 + 10);
            wf.write(&b, 1);
        }

        // Default Database::Open refuses silent commit loss
        auto r_strict = Database::Open(tmp.Path());
        ASSERT_TRUE(r_strict.IsError());
        EXPECT_EQ(r_strict.Code(), ErrorCode::CorruptedData);
        EXPECT_NE(r_strict.Error().find("WAL corruption"), std::string::npos);

        // Explicit opt-in allows truncation recovery with warning
        DbConfig opt_cfg;
        opt_cfg.allow_corrupt_wal_truncation = true;
        auto r_opt = Database::Open(tmp.Path(), opt_cfg);
        ASSERT_TRUE(r_opt.IsOk()) << r_opt.Error();
        auto cnt = r_opt.Value()->Execute("SELECT COUNT(*) FROM side;").Value();
        EXPECT_EQ(std::get<int64_t>(cnt.rows[0][0]), 1);
        r_opt.Value()->Close();
    }
}

TEST(CanonPhase4FeaturesTest, CompositeIndexMetadataTruncateTableIndexIfExistsAndReadOnlyMode) {
    TempDb tmp("phase4");
    {
        auto db = Database::Open(tmp.Path()).Value();
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE ledger (id INT64 PRIMARY KEY, acct INT32 NOT NULL, sub CHAR(8) NOT NULL, val FLOAT64 NOT NULL);").IsOk());
        ASSERT_TRUE(db->Execute("CREATE INDEX IF NOT EXISTS idx_ledger_acct_sub ON ledger (acct, sub);").IsOk());
        // Idempotent IF NOT EXISTS succeeds
        ASSERT_TRUE(db->Execute("CREATE INDEX IF NOT EXISTS idx_ledger_acct_sub ON ledger (acct, sub);").IsOk());
        // Duplicate without IF NOT EXISTS fails cleanly
        auto dup_err = db->Execute("CREATE INDEX idx_ledger_acct_sub ON ledger (acct, sub);");
        EXPECT_TRUE(dup_err.IsError());
        EXPECT_EQ(dup_err.Code(), ErrorCode::AlreadyExists);

        ASSERT_TRUE(db->Execute("INSERT INTO ledger VALUES (1, 10, 'alpha', 100.5), (2, 10, 'beta', 200.5);").IsOk());

        // Inspector exposes full composite col_names and col_idxs
        auto sch = DatabaseInspector::InspectSchema(*db).Value();
        const InspectedIndexInfo* comp = nullptr;
        for (const auto& im : sch.indexes) {
            if (im.name == "idx_ledger_acct_sub") comp = &im;
        }
        ASSERT_NE(comp, nullptr);
        EXPECT_EQ(comp->col_name, "acct, sub");
        ASSERT_EQ(comp->col_names.size(), 2u);
        EXPECT_EQ(comp->col_names[0], "acct");
        EXPECT_EQ(comp->col_names[1], "sub");
        ASSERT_EQ(comp->col_idxs.size(), 2u);

        auto bt = DatabaseInspector::InspectBTree(*db, "idx_ledger_acct_sub").Value();
        EXPECT_EQ(bt.col_name, "acct, sub");
        EXPECT_EQ(bt.col_names.size(), 2u);
        ASSERT_FALSE(bt.nodes.empty());
        EXPECT_NE(bt.nodes[0].entries[0].key_display.find("10, alpha"), std::string::npos);

        // TRUNCATE TABLE clears rows and re-initializes empty B+Tree indexes while keeping schema
        ASSERT_TRUE(db->Execute("TRUNCATE TABLE ledger;").IsOk());
        auto c0 = db->Execute("SELECT COUNT(*) FROM ledger;").Value();
        EXPECT_EQ(std::get<int64_t>(c0.rows[0][0]), 0);
        auto lk0 = db->Execute("SELECT id FROM ledger WHERE acct = 10 AND sub = 'alpha';").Value();
        EXPECT_EQ(lk0.rows.size(), 0u);

        // Re-inserting after TRUNCATE uses clean empty indexes & pages
        ASSERT_TRUE(db->Execute("INSERT INTO ledger VALUES (10, 42, 'gamma', 33.3);").IsOk());
        auto lk1 = db->Execute("SELECT val FROM ledger WHERE acct = 42 AND sub = 'gamma';").Value();
        ASSERT_EQ(lk1.rows.size(), 1u);
        EXPECT_DOUBLE_EQ(std::get<double>(lk1.rows[0][0]), 33.3);

        ASSERT_TRUE(db->Execute("DROP INDEX IF EXISTS idx_ledger_acct_sub;").IsOk());
        ASSERT_TRUE(db->Execute("DROP INDEX IF EXISTS idx_never_existed;").IsOk());
        db->Close();
    }

    // Read-only shared multi-reader open: two concurrent readers allowed, all writes rejected
    DbConfig ro_cfg;
    ro_cfg.read_only = true;
    auto ro1 = Database::Open(tmp.Path(), ro_cfg);
    ASSERT_TRUE(ro1.IsOk()) << ro1.Error();
    auto ro2 = Database::Open(tmp.Path(), ro_cfg);
    ASSERT_TRUE(ro2.IsOk()) << ro2.Error();

    auto q1 = ro1.Value()->Execute("SELECT id, acct, sub FROM ledger WHERE id = 10;");
    ASSERT_TRUE(q1.IsOk()) << q1.Error();
    ASSERT_EQ(q1.Value().rows.size(), 1u);
    auto q2 = ro2.Value()->Execute("SELECT COUNT(*) FROM ledger;");
    ASSERT_TRUE(q2.IsOk()) << q2.Error();
    EXPECT_EQ(std::get<int64_t>(q2.Value().rows[0][0]), 1);

    EXPECT_TRUE(ro1.Value()->Execute("INSERT INTO ledger VALUES (99, 1, 'fail', 1.0);").IsError());
    EXPECT_TRUE(ro1.Value()->Execute("VACUUM;").IsError());
    EXPECT_TRUE(ro1.Value()->BeginTransaction().IsError());
    EXPECT_TRUE(ro1.Value()->Checkpoint().IsError());

    ro2.Value()->Close();
    ro1.Value()->Close();
}

TEST(CanonTrackASqlFeaturesTest, ForeignKeysArithmeticUInt64TablelessSelectAndAlterTable) {
    TempDb tmp("track_a_sql");
    {
        auto db = Database::Open(tmp.Path()).Value();

        // 1. Table-less SELECT & arithmetic precedence & unary neg & full-range UINT64
        auto tl = db->Execute("SELECT 1 + 2 * 3 AS calc, -10 + 4 AS neg, 18446744073709551000 AS big_u, 'hello' AS greeting;");
        ASSERT_TRUE(tl.IsOk()) << tl.Error();
        ASSERT_EQ(tl.Value().rows.size(), 1u);
        EXPECT_EQ(std::get<int64_t>(tl.Value().rows[0][0]), 7);
        EXPECT_EQ(std::get<int64_t>(tl.Value().rows[0][1]), -6);
        EXPECT_EQ(std::get<uint64_t>(tl.Value().rows[0][2]), 18446744073709551000ULL);
        EXPECT_EQ(std::get<std::string>(tl.Value().rows[0][3]), "hello");

        // 2. FOREIGN KEY parent & child (both inline REFERENCES and table-level FOREIGN KEY)
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE depts (dept_id INT64 PRIMARY KEY, name CHAR(16) NOT NULL);").IsOk());
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE staff ("
            " emp_id UINT64 PRIMARY KEY,"
            " dept_id INT64 REFERENCES depts(dept_id),"
            " mgr_id UINT64,"
            " salary INT64 NOT NULL,"
            " CONSTRAINT fk_staff_mgr FOREIGN KEY (mgr_id) REFERENCES staff(emp_id)"
            ");").IsOk());
        ASSERT_TRUE(db->Execute("CREATE INDEX idx_staff_dept ON staff(dept_id);").IsOk());

        ASSERT_TRUE(db->Execute("INSERT INTO depts VALUES (1, 'Eng'), (2, 'Sales'), (3, 'EmptyDept');").IsOk());
        ASSERT_TRUE(db->Execute("INSERT INTO staff VALUES (18446744073709551000, 1, NULL, 100);").IsOk());
        ASSERT_TRUE(db->Execute("INSERT INTO staff VALUES (18446744073709551001, 1, 18446744073709551000, 80);").IsOk());
        // Nullable FK allowed
        ASSERT_TRUE(db->Execute("INSERT INTO staff VALUES (18446744073709551002, NULL, NULL, 60);").IsOk());

        // Missing parent rejected
        auto fk_bad = db->Execute("INSERT INTO staff VALUES (99, 999, NULL, 50);");
        ASSERT_TRUE(fk_bad.IsError());
        EXPECT_EQ(fk_bad.Code(), ErrorCode::ConstraintViolation);

        // Cannot DELETE / DROP / TRUNCATE referenced parent while child exists
        auto del_bad = db->Execute("DELETE FROM depts WHERE dept_id = 1;");
        ASSERT_TRUE(del_bad.IsError());
        EXPECT_EQ(del_bad.Code(), ErrorCode::ConstraintViolation);
        EXPECT_TRUE(db->Execute("TRUNCATE TABLE depts;").IsError());
        EXPECT_TRUE(db->Execute("DROP TABLE depts;").IsError());

        // Deleting unreferenced parent dept_id = 2 works!
        ASSERT_TRUE(db->Execute("DELETE FROM depts WHERE dept_id = 2;").IsOk());

        // Computed projection & UPDATE arithmetic expression + parent key protection
        ASSERT_TRUE(db->Execute("UPDATE staff SET salary = salary + 20 * 2 WHERE emp_id = 18446744073709551002;").IsOk());
        auto up_chk = db->Execute("SELECT salary, salary % 7, salary / 10 FROM staff WHERE emp_id = 18446744073709551002;").Value();
        ASSERT_EQ(up_chk.rows.size(), 1u);
        EXPECT_EQ(std::get<int64_t>(up_chk.rows[0][0]), 100);
        EXPECT_EQ(std::get<int64_t>(up_chk.rows[0][1]), 2);
        EXPECT_EQ(std::get<int64_t>(up_chk.rows[0][2]), 10);

        // Indexed LEFT JOIN (both depts left, dept 3 unmatched)
        auto lj = db->Execute("SELECT d.dept_id, s.emp_id FROM depts d LEFT JOIN staff s ON d.dept_id = s.dept_id ORDER BY d.dept_id ASC;").Value();
        ASSERT_EQ(lj.rows.size(), 3u);
        EXPECT_EQ(std::get<int64_t>(lj.rows[2][0]), 3);
        EXPECT_TRUE(IsNull(lj.rows[2][1]));

        // 3. ALTER TABLE ADD COLUMN with DEFAULT + rebuilds indexes cleanly
        ASSERT_TRUE(db->Execute("ALTER TABLE staff ADD COLUMN bonus FLOAT64 NOT NULL DEFAULT 12.5;").IsOk());
        auto alt = db->Execute("SELECT emp_id, bonus FROM staff WHERE dept_id = 1 ORDER BY salary DESC;").Value();
        ASSERT_EQ(alt.rows.size(), 2u);
        EXPECT_DOUBLE_EQ(std::get<double>(alt.rows[0][1]), 12.5);

        ASSERT_TRUE(db->Checkpoint().IsOk());
        db->Close();
    }

    // Reopen checks catalog "FKEY" persistence & ALTER TABLE persistence
    auto db2 = Database::Open(tmp.Path()).Value();
    EXPECT_TRUE(db2->Execute("INSERT INTO staff VALUES (55, 777, NULL, 10, 1.0);").IsError());
    auto sel = db2->Execute("SELECT emp_id, bonus FROM staff WHERE emp_id = 18446744073709551000;").Value();
    ASSERT_EQ(sel.rows.size(), 1u);
    EXPECT_EQ(std::get<uint64_t>(sel.rows[0][0]), 18446744073709551000ULL);
    EXPECT_DOUBLE_EQ(std::get<double>(sel.rows[0][1]), 12.5);
    db2->Close();
}

TEST(CanonTrackCEngineOptimizationsTest, GroupCommitFastFilterScanAndFuzzyCheckpoint) {
    // 1. WAL Group Commit coalesces concurrent durable LogCommit calls into fewer OS syncs
    {
        const auto wpath = std::filesystem::temp_directory_path() /
                           ("canondb_gc_test_" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + ".wal");
        {
            auto wr = detail::WalManager::Open(wpath);
            ASSERT_TRUE(wr.IsOk()) << wr.Error();
            auto wm = std::move(wr).Value();

            constexpr int kThreads = 8;
            constexpr int kPerThread = 15;
            std::atomic<uint64_t> next_tid{1};
            std::vector<std::thread> ths;
            for (int t = 0; t < kThreads; ++t) {
                ths.emplace_back([&]() {
                    for (int k = 0; k < kPerThread; ++k) {
                        const uint64_t tid = next_tid.fetch_add(1, std::memory_order_relaxed);
                        ASSERT_TRUE(wm.LogBegin(tid).IsOk());
                        ASSERT_TRUE(wm.LogCommit(tid, true).IsOk());
                    }
                });
            }
            for (auto& th : ths) th.join();
            const uint64_t total_commits = static_cast<uint64_t>(kThreads) * kPerThread;
            const uint64_t syncs = wm.GroupCommitSyncCount();
            EXPECT_GE(syncs, 1u);
            EXPECT_LT(syncs, total_commits); // Batched across threads cleanly
            EXPECT_GE(wm.SyncedLsn(), total_commits * 2u);
            wm.Close();
        }
        std::error_code ec;
        std::filesystem::remove(wpath, ec);
    }

    // 2. Fast Fixed-Stride Filter Scan correctness across NULLs & all scalar types + EXPLAIN label
    TempDb tmp("track_c_opt");
    {
        auto db = Database::Open(tmp.Path()).Value();
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE items ("
            " id INT64 PRIMARY KEY,"
            " i32 INT32,"
            " u64 UINT64,"
            " flt FLOAT64,"
            " flag BOOL NOT NULL"
            ");").IsOk());

        ASSERT_TRUE(db->Execute("INSERT INTO items VALUES (1, 10, 100, 1.5, true);").IsOk());
        ASSERT_TRUE(db->Execute("INSERT INTO items VALUES (2, NULL, NULL, NULL, false);").IsOk());
        ASSERT_TRUE(db->Execute("INSERT INTO items VALUES (3, 30, 18446744073709551000, 9.5, true);").IsOk());

        auto exp = db->Execute("EXPLAIN SELECT id FROM items WHERE i32 >= 20 AND flag = true;").Value();
        std::string plan;
        for (const auto& r : exp.rows) plan += FormatValue(r[0]) + "\n";
        EXPECT_NE(plan.find("FastFilterScan on items"), std::string::npos);

        auto res = db->Execute("SELECT id, u64 FROM items WHERE i32 >= 20 AND flag = true AND flt > 5.0;").Value();
        ASSERT_EQ(res.rows.size(), 1u);
        EXPECT_EQ(std::get<int64_t>(res.rows[0][0]), 3);
        EXPECT_EQ(std::get<uint64_t>(res.rows[0][1]), 18446744073709551000ULL);

        // Fuzzy checkpoint inside open session + reopen verification
        ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
        ASSERT_TRUE(db->Execute("CHECKPOINT;").IsOk());
        ASSERT_TRUE(db->Execute("COMMIT;").IsOk());
        db->Close();
    }

    auto db2 = Database::Open(tmp.Path()).Value();
    auto sel = db2->Execute("SELECT COUNT(*) FROM items WHERE flag = true;").Value();
    ASSERT_EQ(sel.rows.size(), 1u);
    EXPECT_EQ(std::get<int64_t>(sel.rows[0][0]), 2);
    db2->Close();
}

TEST(CanonPhase7SqlAndStreamingTest, MultiWayJoinsCtesViewsUnionSubqueriesFunctionsConstraintsAndStreaming) {
    TempDb tmp("phase7_full");
    {
        DbConfig cfg;
        cfg.auto_checkpoint_wal_bytes = 64 * 1024;
        auto db = Database::Open(tmp.Path(), cfg).Value();

        ASSERT_TRUE(db->Execute(
            "CREATE TABLE depts ("
            " dept_id INT32 PRIMARY KEY,"
            " name CHAR(32) NOT NULL,"
            " budget INT64 DEFAULT 100000 CHECK (budget >= 0)"
            ");").IsOk());
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE emps ("
            " emp_id INT32 PRIMARY KEY,"
            " dept_id INT32 REFERENCES depts(dept_id) ON DELETE SET NULL,"
            " full_name CHAR(32) NOT NULL,"
            " role CHAR(16) DEFAULT 'ENGINEER',"
            " salary INT64 NOT NULL,"
            " CONSTRAINT chk_salary CHECK (salary >= 1000)"
            ");").IsOk());
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE tasks ("
            " task_id INT32 PRIMARY KEY,"
            " emp_id INT32 NOT NULL REFERENCES emps(emp_id) ON DELETE CASCADE,"
            " hours INT32 CHECK (hours > 0 OR hours IS NULL),"
            " tag CHAR(16)"
            ");").IsOk());

        // CHECK constraint violations & NULL 3-valued CHECK pass
        EXPECT_TRUE(db->Execute("INSERT INTO depts (dept_id, name, budget) VALUES (1, 'Eng', -5);").IsError());
        EXPECT_TRUE(db->Execute("INSERT INTO depts (dept_id, name) VALUES (1, 'Core'), (2, 'Sales');").IsOk());
        auto dsel = db->Execute("SELECT budget FROM depts WHERE dept_id = 1;").Value();
        ASSERT_EQ(dsel.rows.size(), 1u);
        EXPECT_EQ(std::get<int64_t>(dsel.rows[0][0]), 100000);

        EXPECT_TRUE(db->Execute("INSERT INTO emps (emp_id, dept_id, full_name, salary) VALUES (10, 1, 'Alice', 500);").IsError());
        ASSERT_TRUE(db->Execute("INSERT INTO emps (emp_id, dept_id, full_name, salary) VALUES "
                                "(10, 1, '  Alice  ', 80000), "
                                "(11, 1, 'Bob', 60000), "
                                "(12, 2, 'Carol', 95000);").IsOk());
        auto rrole = db->Execute("SELECT role FROM emps WHERE emp_id = 10;").Value();
        EXPECT_EQ(std::get<std::string>(rrole.rows[0][0]), "ENGINEER");

        ASSERT_TRUE(db->Execute("INSERT INTO tasks VALUES (100, 10, 5, 'core'), (101, 10, NULL, 'docs'), (102, 11, 3, 'bug');").IsOk());

        // 3-way JOIN chain
        auto j3 = db->Execute(
            "SELECT d.name, e.emp_id, t.task_id FROM depts d "
            "INNER JOIN emps e ON d.dept_id = e.dept_id "
            "INNER JOIN tasks t ON e.emp_id = t.emp_id "
            "ORDER BY t.task_id ASC;").Value();
        ASSERT_EQ(j3.rows.size(), 3u);
        EXPECT_EQ(std::get<int32_t>(j3.rows[0][2]), 100);
        EXPECT_EQ(std::get<int32_t>(j3.rows[2][2]), 102);

        // Correlated EXISTS, IN (SELECT ...), scalar subquery
        auto sq1 = db->Execute(
            "SELECT e.emp_id FROM emps e WHERE EXISTS (SELECT 1 FROM tasks t WHERE t.emp_id = e.emp_id) ORDER BY e.emp_id ASC;").Value();
        ASSERT_EQ(sq1.rows.size(), 2u);
        EXPECT_EQ(std::get<int32_t>(sq1.rows[0][0]), 10);
        EXPECT_EQ(std::get<int32_t>(sq1.rows[1][0]), 11);

        auto sq2 = db->Execute(
            "SELECT emp_id, (SELECT COUNT(*) FROM tasks t WHERE t.emp_id = e.emp_id) AS cnt "
            "FROM emps e WHERE emp_id NOT IN (SELECT emp_id FROM tasks WHERE hours IS NULL) "
            "ORDER BY emp_id ASC;").Value();
        ASSERT_EQ(sq2.rows.size(), 2u);
        EXPECT_EQ(std::get<int32_t>(sq2.rows[0][0]), 11);
        EXPECT_EQ(std::get<int64_t>(sq2.rows[0][1]), 1);

        // CTE WITH + UNION ALL + Scalar Functions
        auto cte_res = db->Execute(
            "WITH hi_paid (id, nm, tier) AS ("
            "  SELECT emp_id, UPPER(TRIM(full_name)), "
            "    CASE WHEN salary >= 80000 THEN 'SENIOR' ELSE 'MID' END "
            "  FROM emps WHERE salary >= 60000"
            ") "
            "SELECT id, SUBSTR(LOWER(nm), 1, 3) AS short_nm, CAST(id AS CHAR(8)) AS id_str, "
            "  LENGTH(tier) AS tlen, COALESCE(NULL, 42) AS fallback "
            "FROM hi_paid WHERE tier = 'SENIOR' "
            "UNION ALL "
            "SELECT 99, 'z', '99', 1, 42 "
            "ORDER BY id ASC LIMIT 2;").Value();
        ASSERT_EQ(cte_res.rows.size(), 2u);
        EXPECT_EQ(std::get<int32_t>(cte_res.rows[0][0]), 10);
        EXPECT_EQ(std::get<std::string>(cte_res.rows[0][1]), "ali");
        EXPECT_EQ(std::get<std::string>(cte_res.rows[0][2]), "10");
        EXPECT_EQ(std::get<int64_t>(cte_res.rows[0][3]), 6);
        EXPECT_EQ(std::get<int64_t>(cte_res.rows[0][4]), 42);

        // NOW() / CURRENT_TIMESTAMP tableless
        auto now_res = db->Execute("SELECT NOW() AS ts1, CURRENT_TIMESTAMP AS ts2;").Value();
        ASSERT_EQ(now_res.rows.size(), 1u);
        EXPECT_TRUE(std::holds_alternative<Timestamp>(now_res.rows[0][0]));

        // CREATE VIEW + DROP VIEW
        ASSERT_TRUE(db->Execute("CREATE VIEW v_active_tasks AS SELECT task_id, emp_id FROM tasks WHERE tag = 'core';").IsOk());
        auto vr = db->Execute("SELECT * FROM v_active_tasks;").Value();
        ASSERT_EQ(vr.rows.size(), 1u);
        EXPECT_EQ(std::get<int32_t>(vr.rows[0][0]), 100);

        // Streaming expression aggregate SUM(salary + 100) + HAVING
        auto agg = db->Execute("SELECT e.dept_id, SUM(e.salary + 100) AS total_s FROM emps e GROUP BY e.dept_id HAVING SUM(e.salary + 100) > 100000 ORDER BY e.dept_id ASC;").Value();
        ASSERT_EQ(agg.rows.size(), 1u);
        EXPECT_EQ(std::get<int64_t>(agg.rows[0][1]), 140200);

        // ALTER TABLE RENAME COLUMN + DROP COLUMN
        ASSERT_TRUE(db->Execute("ALTER TABLE depts ADD COLUMN code CHAR(8) DEFAULT 'DFLT';").IsOk());
        ASSERT_TRUE(db->Execute("ALTER TABLE depts RENAME COLUMN code TO dept_code;").IsOk());
        auto rnm = db->Execute("SELECT dept_code FROM depts WHERE dept_id = 1;").Value();
        EXPECT_EQ(std::get<std::string>(rnm.rows[0][0]), "DFLT");
        ASSERT_TRUE(db->Execute("ALTER TABLE depts DROP COLUMN dept_code;").IsOk());

        // ON DELETE SET NULL
        ASSERT_TRUE(db->Execute("DELETE FROM depts WHERE dept_id = 1;").IsOk());
        auto e_null = db->Execute("SELECT COUNT(*) FROM emps WHERE dept_id IS NULL;").Value();
        EXPECT_EQ(std::get<int64_t>(e_null.rows[0][0]), 2);

        // ON DELETE CASCADE
        ASSERT_TRUE(db->Execute("DELETE FROM emps WHERE emp_id = 10;").IsOk());
        auto t_cnt = db->Execute("SELECT COUNT(*) FROM tasks;").Value();
        EXPECT_EQ(std::get<int64_t>(t_cnt.rows[0][0]), 1);

        // EXPLAIN TopNSort
        auto exp = db->Execute("EXPLAIN SELECT emp_id, salary FROM emps ORDER BY salary DESC LIMIT 1;").Value();
        std::string plan;
        for (const auto& r : exp.rows) plan += FormatValue(r[0]) + "\n";
        EXPECT_NE(plan.find("TopNSort"), std::string::npos);

        // Trigger auto-checkpoint WAL threshold cleanly
        for (int i = 0; i < 60; ++i) {
            ASSERT_TRUE(db->Execute("UPDATE emps SET salary = salary + 1 WHERE emp_id = 12;").IsOk());
        }
        db->Close();
    }

    {
        auto db2 = Database::Open(tmp.Path()).Value();
        auto schema = DatabaseInspector::InspectSchema(*db2).Value();
        ASSERT_EQ(schema.views.size(), 1u);
        EXPECT_EQ(schema.views[0].name, "v_active_tasks");
        EXPECT_TRUE(db2->Execute("INSERT INTO depts (dept_id, name, budget) VALUES (9, 'Bad', -1);").IsError());
        ASSERT_TRUE(db2->Execute("DROP VIEW v_active_tasks;").IsOk());
        db2->Close();
    }
}

TEST(CanonBTreeLogicalWalTest, LeafOpsLogLogicalRecordsAndSurviveRedoUndoRollback) {
    // 1. 로그 양: 인덱스 두 개가 붙은 테이블에 대량 삽입할 때 행당 WAL 바이트.
    //    리프 삽입이 물리 델타로 되돌아가면(바뀐 바이트 구간의 전·후 이미지)
    //    행당 수 KB 가 되므로 이 상한에서 바로 걸립니다.
    {
        TempDb tmp("wal_volume");
        auto db = Database::Open(tmp.Path()).Value();
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE t (id INT64 PRIMARY KEY, grp INT64 NOT NULL, amt FLOAT64 NOT NULL);").IsOk());
        ASSERT_TRUE(db->Execute("CREATE INDEX idx_t_grp ON t (grp);").IsOk());

        const int64_t kRows = 2000;
        const uint64_t before = db->Stats().wal_bytes;
        ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
        for (int64_t i = 0; i < kRows; ++i) {
            // grp 을 흩어 놓아 리프 중간 삽입이 실제로 일어나게 합니다.
            const int64_t grp = (i * 7919) % 1000;
            ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?, ?);",
                                    {Value{i}, Value{grp}, Value{static_cast<double>(i) * 1.5}}).IsOk());
        }
        ASSERT_TRUE(db->Execute("COMMIT;").IsOk());
        const uint64_t after = db->Stats().wal_bytes;
        const double per_row = static_cast<double>(after - before) / static_cast<double>(kRows);
        std::cout << "[logical WAL] 행당 WAL 바이트 = " << per_row << "\n";
        EXPECT_LT(per_row, 1000.0)
            << "리프 삽입이 다시 물리 델타로 적히는 것 같습니다 (행당 " << per_row << " B)";
        db->Close();
    }

    // 2. 커밋된 논리 레코드의 Redo, 그리고 같은 WAL 을 두 번 적용해도 같은 결과(멱등).
    {
        TempDb tmp("logical_redo");
        std::filesystem::path snap_db = tmp.Path();
        snap_db += ".snap";
        std::filesystem::path snap_wal = tmp.WalPath();
        snap_wal += ".snap";

        {
            DbConfig cfg;
            cfg.sync_wal_on_commit = true;
            auto db = Database::Open(tmp.Path(), cfg).Value();
            ASSERT_TRUE(db->Execute(
                "CREATE TABLE t (id INT64 PRIMARY KEY, grp INT64 NOT NULL);").IsOk());
            ASSERT_TRUE(db->Execute("CREATE INDEX idx_t_grp ON t (grp);").IsOk());
            ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
            for (int64_t i = 0; i < 600; ++i) {
                ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                        {Value{i}, Value{(i * 7919) % 300}}).IsOk());
            }
            ASSERT_TRUE(db->Execute("COMMIT;").IsOk());
            std::filesystem::copy_file(tmp.Path(), snap_db,
                                       std::filesystem::copy_options::overwrite_existing);
            std::filesystem::copy_file(tmp.WalPath(), snap_wal,
                                       std::filesystem::copy_options::overwrite_existing);
            db->Close();
        }

        auto restore = [&]() {
            std::filesystem::copy_file(snap_db, tmp.Path(),
                                       std::filesystem::copy_options::overwrite_existing);
            std::filesystem::copy_file(snap_wal, tmp.WalPath(),
                                       std::filesystem::copy_options::overwrite_existing);
        };
        auto counts = [](Database& db) {
            auto seq = db.Execute("SELECT COUNT(*) FROM t;").Value();
            auto idx = db.Execute("SELECT COUNT(*) FROM t WHERE grp BETWEEN 0 AND 100000;").Value();
            return std::pair<int64_t, int64_t>{std::get<int64_t>(seq.rows[0][0]),
                                               std::get<int64_t>(idx.rows[0][0])};
        };

        restore();
        {
            auto db = Database::Open(tmp.Path()).Value();
            const auto c = counts(*db);
            EXPECT_EQ(c.first, 600);
            EXPECT_EQ(c.second, 600) << "순차 스캔과 인덱스 스캔이 갈립니다";
            db->Close();
        }

        // 이미 적용이 끝난 데이터 파일에 같은 WAL 을 다시 물려 복구를 한 번 더
        // 돌립니다. 적용기가 멱등하지 않으면 리프에 중복 엔트리가 생겨
        // 인덱스 스캔이 순차 스캔보다 많이 셉니다.
        std::filesystem::copy_file(snap_wal, tmp.WalPath(),
                                   std::filesystem::copy_options::overwrite_existing);
        {
            auto reopened = Database::Open(tmp.Path());
            ASSERT_TRUE(reopened.IsOk()) << reopened.Error();
            auto db = std::move(reopened).Value();
            const auto c = counts(*db);
            EXPECT_EQ(c.first, 600);
            EXPECT_EQ(c.second, 600) << "같은 WAL 재적용에서 멱등성이 깨졌습니다";
            db->Close();
        }

        std::error_code ec;
        std::filesystem::remove(snap_db, ec);
        std::filesystem::remove(snap_wal, ec);
    }

    // 3. 미커밋 논리 레코드의 크래시 Undo.
    {
        TempDb tmp("logical_undo");
        std::filesystem::path snap_db = tmp.Path();
        snap_db += ".snap";
        std::filesystem::path snap_wal = tmp.WalPath();
        snap_wal += ".snap";
        {
            DbConfig cfg;
            cfg.sync_wal_on_commit = true;
            auto db = Database::Open(tmp.Path(), cfg).Value();
            ASSERT_TRUE(db->Execute(
                "CREATE TABLE t (id INT64 PRIMARY KEY, grp INT64 NOT NULL);").IsOk());
            ASSERT_TRUE(db->Execute("CREATE INDEX idx_t_grp ON t (grp);").IsOk());
            ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
            for (int64_t i = 0; i < 200; ++i) {
                ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                        {Value{i}, Value{(i * 31) % 100}}).IsOk());
            }
            ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

            // 커밋하지 않은 채로 더 넣고, 그 상태를 그대로 떠 둡니다.
            ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
            for (int64_t i = 200; i < 400; ++i) {
                ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                        {Value{i}, Value{(i * 31) % 100}}).IsOk());
            }
            ASSERT_TRUE(db->Checkpoint().IsOk());
            std::filesystem::copy_file(tmp.Path(), snap_db,
                                       std::filesystem::copy_options::overwrite_existing);
            std::filesystem::copy_file(tmp.WalPath(), snap_wal,
                                       std::filesystem::copy_options::overwrite_existing);
            ASSERT_TRUE(db->Execute("ROLLBACK;").IsOk());
            db->Close();
        }
        std::filesystem::copy_file(snap_db, tmp.Path(),
                                   std::filesystem::copy_options::overwrite_existing);
        std::filesystem::copy_file(snap_wal, tmp.WalPath(),
                                   std::filesystem::copy_options::overwrite_existing);
        {
            auto db = Database::Open(tmp.Path()).Value();
            auto seq = db->Execute("SELECT COUNT(*) FROM t;").Value();
            auto idx = db->Execute("SELECT COUNT(*) FROM t WHERE grp BETWEEN 0 AND 100000;").Value();
            EXPECT_EQ(std::get<int64_t>(seq.rows[0][0]), 200) << "미커밋 행이 살아남았습니다";
            EXPECT_EQ(std::get<int64_t>(idx.rows[0][0]), 200)
                << "미커밋 인덱스 엔트리가 되돌려지지 않았습니다";
            db->Close();
        }
        std::error_code ec;
        std::filesystem::remove(snap_db, ec);
        std::filesystem::remove(snap_wal, ec);
    }

    // 4. 같은 프로세스 안에서의 ROLLBACK, 그리고 복합 키(CHAR 포함)·삭제 경로.
    {
        TempDb tmp("logical_rollback");
        auto db = Database::Open(tmp.Path()).Value();
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE t (id INT64 PRIMARY KEY, nm CHAR(16) NOT NULL, grp INT32 NOT NULL);").IsOk());
        // 복합 키 + CHAR 파트로 파트 서술자 경로(n_parts > 1, 가변 폭)를 함께 태웁니다.
        ASSERT_TRUE(db->Execute("CREATE INDEX idx_t_nm_grp ON t (nm, grp);").IsOk());

        ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
        for (int64_t i = 0; i < 300; ++i) {
            ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?, ?);",
                                    {Value{i}, Value{std::string("n") + std::to_string((i * 13) % 300)},
                                     Value{static_cast<int32_t>(i % 7)}}).IsOk());
        }
        ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

        ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
        for (int64_t i = 300; i < 500; ++i) {
            ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?, ?);",
                                    {Value{i}, Value{std::string("n") + std::to_string(i)},
                                     Value{static_cast<int32_t>(i % 7)}}).IsOk());
        }
        ASSERT_TRUE(db->Execute("ROLLBACK;").IsOk());

        auto seq1 = db->Execute("SELECT COUNT(*) FROM t;").Value();
        auto idx1 = db->Execute("SELECT COUNT(*) FROM t WHERE nm >= 'n' AND nm <= 'nz';").Value();
        EXPECT_EQ(std::get<int64_t>(seq1.rows[0][0]), 300);
        EXPECT_EQ(std::get<int64_t>(idx1.rows[0][0]), 300) << "롤백 뒤 인덱스가 순차 스캔과 갈립니다";

        // 삭제 경로(리프 논리 삭제) 후에도 두 스캔이 일치해야 합니다.
        ASSERT_TRUE(db->Execute("DELETE FROM t WHERE id BETWEEN 100 AND 199;").IsOk());
        ASSERT_TRUE(db->Execute("VACUUM;").IsOk());
        auto seq2 = db->Execute("SELECT COUNT(*) FROM t;").Value();
        auto idx2 = db->Execute("SELECT COUNT(*) FROM t WHERE nm >= 'n' AND nm <= 'nz';").Value();
        EXPECT_EQ(std::get<int64_t>(seq2.rows[0][0]), 200);
        EXPECT_EQ(std::get<int64_t>(idx2.rows[0][0]), 200) << "삭제 뒤 인덱스가 순차 스캔과 갈립니다";
        db->Close();
    }
}

TEST(CanonCatalogWalTest, CatalogSaveLogsOnlyTheChangedByteSpan) {
    // Catalog::Save 는 저장할 때마다 카탈로그 페이지를 8KB 통째로, 그것도
    // 전·후 이미지 둘 다 PageDelta 에 적고 있었습니다. 테이블이 힙 페이지를
    // 하나 얻을 때마다(그리고 B+Tree 루트가 옮겨질 때마다) 불리는 함수라,
    // 적재 중 WAL 의 23% 가 "u32 네 바이트가 바뀌었다" 를 레코드 16KB 로
    // 적는 데 쓰였습니다. docs/PERFORMANCE-TODO.md 1번 항목이 이것입니다.
    //
    // 되돌아가면 바로 걸리게, 카탈로그 페이지를 가리키는 PageDelta 의 폭에
    // 상한을 둡니다. 보조 인덱스를 두지 않아 B+Tree 분할의 넓은 델타가
    // 섞이지 않게 했습니다.
    TempDb tmp("catalog_delta_span");
    DbConfig cfg;
    cfg.sync_wal_on_commit = false;
    auto db = Database::Open(tmp.Path(), cfg).Value();
    ASSERT_TRUE(db->Execute(
        "CREATE TABLE t (id INT64 PRIMARY KEY, pad CHAR(200) NOT NULL);").IsOk());

    auto hdr = DatabaseInspector::InspectFileHeader(*db);
    ASSERT_TRUE(hdr.IsOk()) << hdr.Error();
    const uint32_t catalog_pid = hdr.Value().catalog_page_id;
    ASSERT_NE(catalog_pid, kInvalidPageId);

    // 행을 넓게 잡아 힙 페이지를 수십 장 얻게 만듭니다 — 그만큼 Save() 가
    // 불립니다.
    const std::string pad(200, 'x');
    ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
    for (int64_t i = 0; i < 1200; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                {Value{i}, Value{pad}}).IsOk());
    }
    ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

    auto wal = DatabaseInspector::InspectWal(*db);
    ASSERT_TRUE(wal.IsOk()) << wal.Error();

    int catalog_deltas = 0;
    uint16_t widest = 0;
    for (const auto& f : wal.Value().frames) {
        if (f.type_name != "PageDelta" || f.page_id != catalog_pid) continue;
        ++catalog_deltas;
        widest = (std::max)(widest, f.data_len);
    }

    // 카탈로그 델타가 아예 안 보이면 상한 검사가 빈 집합을 보고 통과하는
    // 꼴이 되므로, 실제로 여러 번 적혔다는 것부터 확인합니다.
    ASSERT_GT(catalog_deltas, 10)
        << "카탈로그 PageDelta 가 " << catalog_deltas
        << "건뿐입니다. 힙이 자라지 않았거나 Save() 가 불리지 않은 것 같습니다";
    EXPECT_LT(widest, 1024)
        << "카탈로그 PageDelta 가 " << widest
        << " B 까지 넓어졌습니다. 바뀐 구간만 적는 것이 아니라 페이지를 통째로 "
           "적고 있는 것 같습니다 (페이지 크기 " << kPageSize << " B)";
    std::cout << "[catalog WAL] 카탈로그 PageDelta " << catalog_deltas
              << "건, 가장 넓은 구간 " << widest << " B" << std::endl;

    // 좁힌 전 이미지로 롤백도 제대로 되는지. 힙이 더 자라는 트랜잭션을
    // 되돌린 뒤 카탈로그를 다시 읽어 테이블이 멀쩡한지 봅니다.
    ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
    for (int64_t i = 2000; i < 2400; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                {Value{i}, Value{pad}}).IsOk());
    }
    ASSERT_TRUE(db->Execute("ROLLBACK;").IsOk());
    {
        auto cnt = db->Execute("SELECT COUNT(*) FROM t;");
        ASSERT_TRUE(cnt.IsOk()) << cnt.Error();
        EXPECT_EQ(std::get<int64_t>(cnt.Value().rows[0][0]), 1200);
    }
    db->Close();

    // 다시 열어 복구를 돌립니다. 좁힌 델타가 잘못 적혔다면 카탈로그 CRC 가
    // 깨져 Open 이나 스키마 조회에서 드러납니다.
    auto reopened = Database::Open(tmp.Path());
    ASSERT_TRUE(reopened.IsOk()) << reopened.Error();
    auto db2 = std::move(reopened).Value();
    auto schema = DatabaseInspector::InspectSchema(*db2);
    ASSERT_TRUE(schema.IsOk()) << schema.Error();
    auto cnt2 = db2->Execute("SELECT COUNT(*) FROM t;");
    ASSERT_TRUE(cnt2.IsOk()) << cnt2.Error();
    EXPECT_EQ(std::get<int64_t>(cnt2.Value().rows[0][0]), 1200);
    db2->Close();
}

TEST(CanonHeapWalTest, PageHeaderDeltaLogsOnlyTheChangedBytes) {
    // 행을 하나 넣을 때마다 TuplePageHeader 40바이트를 전·후로 적고 있었습니다.
    // 실제로 바뀌는 것은 alive_count 뿐이고, 그것도 보통 낮은 바이트 하나입니다.
    // PageDelta 는 전·후를 둘 다 실으니 40바이트 구간이 로그 80바이트가 되어,
    // 인덱스 없는 적재에서 행당 112 B, WAL 의 34% 를 쓰고 있었습니다
    // (docs/PERFORMANCE-TODO.md 2번).
    //
    // 여기서 보는 것은 "헤더 영역에 적힌 델타가 좁아야 한다" 입니다. 헤더는
    // 페이지 맨 앞 40바이트이므로 [0,40) 안에 들어오는 델타가 헤더 쓰임새이고,
    // 인덱스 노드 분할처럼 넓은 델타는 여기 걸리지 않습니다. 보조 인덱스를
    // 두지 않아 애초에 섞이지도 않게 했습니다.
    TempDb tmp("heap_header_delta");
    DbConfig cfg;
    cfg.sync_wal_on_commit = false;
    auto db = Database::Open(tmp.Path(), cfg).Value();
    ASSERT_TRUE(db->Execute(
        "CREATE TABLE t (id INT64 PRIMARY KEY, pad CHAR(200) NOT NULL);").IsOk());

    auto hdr = DatabaseInspector::InspectFileHeader(*db);
    ASSERT_TRUE(hdr.IsOk()) << hdr.Error();
    const uint32_t catalog_pid = hdr.Value().catalog_page_id;

    const std::string pad(200, 'x');
    const int64_t kRows = 1200;
    ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
    for (int64_t i = 0; i < kRows; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                {Value{i}, Value{pad}}).IsOk());
    }
    ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

    auto wal = DatabaseInspector::InspectWal(*db);
    ASSERT_TRUE(wal.IsOk()) << wal.Error();

    int header_deltas = 0;
    uint16_t widest = 0;
    int full_header_writes = 0;
    for (const auto& f : wal.Value().frames) {
        if (f.type_name != "PageDelta" || f.page_id == catalog_pid) continue;
        if (static_cast<size_t>(f.offset) + f.data_len > 40) continue;
        ++header_deltas;
        widest = (std::max)(widest, f.data_len);
        if (f.offset == 0 && f.data_len == 40) ++full_header_writes;
    }

    // 상한 검사가 빈 집합을 보고 통과하지 않도록, 헤더 영역 델타가 실제로
    // 적혔다는 것부터 확인합니다. 행 수와는 상관이 없습니다 — 빈 슬롯에 넣는
    // 삽입은 이제 SlotInsert 레코드 하나로 나가고 그 안에서 alive_count 까지
    // 책임지므로(명세 3.2), 행마다 생기던 헤더 델타가 사라졌습니다. 남은
    // 헤더 영역 델타는 페이지를 새로 붙일 때 앞 페이지에 적는 next_page_id
    // 4바이트짜리입니다. 그래서 건수는 페이지 수만큼입니다.
    ASSERT_GT(header_deltas, 10)
        << "헤더 영역 델타가 " << header_deltas << "건뿐입니다. 힙이 자라지 "
           "않았거나 이 테스트가 엉뚱한 것을 세고 있습니다";
    EXPECT_EQ(full_header_writes, 0)
        << "헤더 40바이트를 통째로 적는 PageDelta 가 " << full_header_writes
        << "건 있습니다. 바뀐 구간만 적는 것으로 되돌려야 합니다";
    // 남은 것은 페이지 링크(next_page_id) 4바이트입니다. VACUUM 이 헤더를
    // 고치는 경로도 같은 좁히기를 지납니다.
    EXPECT_LE(widest, 8)
        << "헤더 영역 델타가 " << widest << " B 까지 넓어졌습니다";
    std::cout << "[heap WAL] 헤더 델타 " << header_deltas << "건, 가장 넓은 구간 "
              << widest << " B" << std::endl;

    // 좁힌 전 이미지로 롤백이 되는지, 그리고 재시작 복구가 같은 결과를 내는지.
    ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
    for (int64_t i = 5000; i < 5400; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                {Value{i}, Value{pad}}).IsOk());
    }
    ASSERT_TRUE(db->Execute("ROLLBACK;").IsOk());
    {
        auto cnt = db->Execute("SELECT COUNT(*) FROM t;");
        ASSERT_TRUE(cnt.IsOk()) << cnt.Error();
        EXPECT_EQ(std::get<int64_t>(cnt.Value().rows[0][0]), kRows);
    }
    db->Close();

    auto reopened = Database::Open(tmp.Path());
    ASSERT_TRUE(reopened.IsOk()) << reopened.Error();
    auto db2 = std::move(reopened).Value();
    auto cnt2 = db2->Execute("SELECT COUNT(*) FROM t;");
    ASSERT_TRUE(cnt2.IsOk()) << cnt2.Error();
    EXPECT_EQ(std::get<int64_t>(cnt2.Value().rows[0][0]), kRows);
    // 되돌린 뒤 같은 키를 다시 넣을 수 있어야 합니다 — 롤백이 점유 비트와
    // alive_count 를 모두 제대로 되돌렸다는 뜻입니다.
    ASSERT_TRUE(db2->Execute("INSERT INTO t VALUES (?, ?);",
                             {Value{int64_t{5000}}, Value{pad}}).IsOk());
    auto cnt3 = db2->Execute("SELECT COUNT(*) FROM t;");
    ASSERT_TRUE(cnt3.IsOk()) << cnt3.Error();
    EXPECT_EQ(std::get<int64_t>(cnt3.Value().rows[0][0]), kRows + 1);
    db2->Close();
}

TEST(CanonSlotInsertWalTest, HeapInsertLogsOneLogicalRecordAndSurvivesRedoUndoRollback) {
    // 빈 슬롯에 행을 넣는 것을 물리 델타로 적으면 레코드 셋이 나갑니다 —
    // 슬롯 본문(PageDelta 라 전·후 둘 다, 행 크기의 두 배), 점유 비트
    // 1바이트, alive_count 를 담은 헤더 구간. 그런데 빈 슬롯에 덮어쓰는
    // 것이라 변경 전 이미지가 필요하지 않습니다. 되돌릴 때는 점유 비트를
    // 내리고 본문을 0 으로 채우면 명세 2.3 의 빈 슬롯 불변식이 복원됩니다.
    // 그래서 SlotInsert(명세 3.2) 하나로 줄였습니다.
    //
    // 1. 로그 양과 모양: 삽입마다 SlotInsert 가 하나씩, 행 크기만큼만.
    {
        TempDb tmp("slot_insert_shape");
        DbConfig cfg;
        cfg.sync_wal_on_commit = false;
        auto db = Database::Open(tmp.Path(), cfg).Value();
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE t (id INT64 PRIMARY KEY, pad CHAR(200) NOT NULL);").IsOk());
        const auto schema = db->GetTableSchema("t");
        ASSERT_TRUE(schema.has_value());
        const uint16_t stride = schema->row_stride;

        const std::string pad(200, 'x');
        const int64_t kRows = 1200;
        ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
        for (int64_t i = 0; i < kRows; ++i) {
            ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                    {Value{i}, Value{pad}}).IsOk());
        }
        ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

        auto wal = DatabaseInspector::InspectWal(*db);
        ASSERT_TRUE(wal.IsOk()) << wal.Error();
        int slot_inserts = 0;
        int body_sized_deltas = 0;
        for (const auto& f : wal.Value().frames) {
            if (f.type_name == "SlotInsert") {
                ++slot_inserts;
                EXPECT_EQ(f.data_len, stride)
                    << "SlotInsert 의 data_len 은 row_stride 여야 합니다";
            } else if (f.type_name == "PageDelta" && f.data_len == stride) {
                ++body_sized_deltas;
            }
        }
        // 새 페이지를 붙일 때는 첫 행이 PageInit 안에 담기므로 SlotInsert 가
        // 행 수보다 페이지 수만큼 적습니다.
        EXPECT_GT(slot_inserts, static_cast<int>(kRows) / 2)
            << "SlotInsert 가 " << slot_inserts << "건뿐입니다";
        EXPECT_EQ(body_sized_deltas, 0)
            << "슬롯 본문 크기의 PageDelta 가 " << body_sized_deltas
            << "건 있습니다. 힙 삽입이 물리 델타로 되돌아간 것 같습니다";
        std::cout << "[slot WAL] SlotInsert " << slot_inserts << "건, row_stride "
                  << stride << " B" << std::endl;
        db->Close();
    }

    // 2. 롤백: 되돌린 슬롯의 본문이 0 으로 채워져 있어야 합니다. 이것이
    //    명세 2.3 의 빈 슬롯 불변식이고, 전 이미지를 싣지 않아도 되는 근거가
    //    바로 이것입니다. 깨져 있으면 되돌린 행의 바이트가 디스크에 남고,
    //    외부 파서가 그 슬롯의 LobRef 를 해석하면 회수된 페이지를 가리킵니다.
    {
        TempDb tmp("slot_insert_rollback");
        auto db = Database::Open(tmp.Path()).Value();
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE t (id INT64 PRIMARY KEY, nm CHAR(40) NOT NULL);").IsOk());
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (1, 'keep');").IsOk());

        ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
        for (int64_t i = 100; i < 140; ++i) {
            ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, 'gone');",
                                    {Value{i}}).IsOk());
        }
        ASSERT_TRUE(db->Execute("ROLLBACK;").IsOk());

        auto cnt = db->Execute("SELECT COUNT(*) FROM t;");
        ASSERT_TRUE(cnt.IsOk()) << cnt.Error();
        EXPECT_EQ(std::get<int64_t>(cnt.Value().rows[0][0]), 1);

        const auto pages = DatabaseInspector::InspectPages(*db);
        ASSERT_TRUE(pages.IsOk()) << pages.Error();
        int checked_empty_slots = 0;
        for (const auto& ps : pages.Value()) {
            if (ps.page_type_name != "TupleData") continue;
            auto det = DatabaseInspector::InspectPage(*db, ps.page_id);
            ASSERT_TRUE(det.IsOk()) << det.Error();
            const auto& d = det.Value();
            ASSERT_EQ(d.raw_bytes.size(), static_cast<size_t>(kPageSize));
            for (const auto& slot : d.tuple_slots) {
                if (slot.occupied) continue;
                ++checked_empty_slots;
                for (uint16_t b = 0; b < d.summary.row_stride; ++b) {
                    ASSERT_EQ(d.raw_bytes[slot.offset + b], 0u)
                        << "페이지 " << ps.page_id << " 슬롯 " << slot.slot_idx
                        << " 는 비어 있는데 본문 " << b << "번 바이트가 0 이 "
                           "아닙니다. 되돌린 삽입의 바이트가 남아 있습니다";
                }
            }
        }
        EXPECT_GT(checked_empty_slots, 0) << "검사한 빈 슬롯이 없습니다";

        // 되돌린 키를 다시 넣을 수 있어야 합니다 — 점유 비트와 alive_count 가
        // 둘 다 제대로 내려갔다는 뜻입니다.
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (100, 'again');").IsOk());
        auto cnt2 = db->Execute("SELECT COUNT(*) FROM t;");
        ASSERT_TRUE(cnt2.IsOk()) << cnt2.Error();
        EXPECT_EQ(std::get<int64_t>(cnt2.Value().rows[0][0]), 2);
        db->Close();
    }

    // 3. 커밋된 SlotInsert 의 Redo, 그리고 같은 WAL 을 두 번 적용해도 같은
    //    결과(멱등). 적용기가 "비트가 이미 1이면 넘김" 이 아니면 두 번째
    //    적용에서 alive_count 가 어긋나거나 행이 겹칩니다.
    {
        TempDb tmp("slot_insert_redo");
        std::filesystem::path snap_db = tmp.Path();
        snap_db += ".snap";
        std::filesystem::path snap_wal = tmp.WalPath();
        snap_wal += ".snap";

        {
            DbConfig cfg;
            cfg.sync_wal_on_commit = true;
            auto db = Database::Open(tmp.Path(), cfg).Value();
            ASSERT_TRUE(db->Execute(
                "CREATE TABLE t (id INT64 PRIMARY KEY, grp INT64 NOT NULL);").IsOk());
            ASSERT_TRUE(db->Execute("CREATE INDEX idx_t_grp ON t (grp);").IsOk());
            ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
            for (int64_t i = 0; i < 700; ++i) {
                ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                        {Value{i}, Value{(i * 7919) % 350}}).IsOk());
            }
            ASSERT_TRUE(db->Execute("COMMIT;").IsOk());
            std::filesystem::copy_file(tmp.Path(), snap_db,
                                       std::filesystem::copy_options::overwrite_existing);
            std::filesystem::copy_file(tmp.WalPath(), snap_wal,
                                       std::filesystem::copy_options::overwrite_existing);
            db->Close();
        }

        auto counts = [](Database& db) {
            auto seq = db.Execute("SELECT COUNT(*) FROM t;").Value();
            auto idx = db.Execute("SELECT COUNT(*) FROM t WHERE grp BETWEEN 0 AND 100000;").Value();
            return std::pair<int64_t, int64_t>{std::get<int64_t>(seq.rows[0][0]),
                                               std::get<int64_t>(idx.rows[0][0])};
        };

        std::filesystem::copy_file(snap_db, tmp.Path(),
                                   std::filesystem::copy_options::overwrite_existing);
        std::filesystem::copy_file(snap_wal, tmp.WalPath(),
                                   std::filesystem::copy_options::overwrite_existing);
        {
            auto db = Database::Open(tmp.Path()).Value();
            const auto c = counts(*db);
            EXPECT_EQ(c.first, 700) << "커밋된 SlotInsert 의 redo 가 빠졌습니다";
            EXPECT_EQ(c.second, 700) << "순차 스캔과 인덱스 스캔이 갈립니다";
            db->Close();
        }

        // 이미 적용이 끝난 데이터 파일에 같은 WAL 을 다시 물려 복구를 한 번 더.
        std::filesystem::copy_file(snap_wal, tmp.WalPath(),
                                   std::filesystem::copy_options::overwrite_existing);
        {
            auto reopened = Database::Open(tmp.Path());
            ASSERT_TRUE(reopened.IsOk()) << reopened.Error();
            auto db = std::move(reopened).Value();
            const auto c = counts(*db);
            EXPECT_EQ(c.first, 700) << "같은 WAL 재적용에서 멱등성이 깨졌습니다";
            EXPECT_EQ(c.second, 700) << "같은 WAL 재적용에서 멱등성이 깨졌습니다";
            db->Close();
        }

        std::error_code ec;
        std::filesystem::remove(snap_db, ec);
        std::filesystem::remove(snap_wal, ec);
    }

    // 4. 미커밋 SlotInsert 의 복구 Undo. 커밋 전에 파일을 떠 두고 그 상태로
    //    다시 열면, 복구가 미커밋 삽입을 되돌려야 합니다.
    {
        TempDb tmp("slot_insert_crash_undo");
        std::filesystem::path snap_db = tmp.Path();
        snap_db += ".snap";
        std::filesystem::path snap_wal = tmp.WalPath();
        snap_wal += ".snap";

        {
            DbConfig cfg;
            cfg.sync_wal_on_commit = true;
            auto db = Database::Open(tmp.Path(), cfg).Value();
            ASSERT_TRUE(db->Execute(
                "CREATE TABLE t (id INT64 PRIMARY KEY, nm CHAR(30) NOT NULL);").IsOk());
            ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (1, 'committed');").IsOk());
            ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
            for (int64_t i = 10; i < 60; ++i) {
                ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, 'pending');",
                                        {Value{i}}).IsOk());
            }
            ASSERT_TRUE(db->Execute("CHECKPOINT;").IsOk());
            std::filesystem::copy_file(tmp.Path(), snap_db,
                                       std::filesystem::copy_options::overwrite_existing);
            std::filesystem::copy_file(tmp.WalPath(), snap_wal,
                                       std::filesystem::copy_options::overwrite_existing);
            ASSERT_TRUE(db->Execute("ROLLBACK;").IsOk());
            db->Close();
        }

        std::filesystem::copy_file(snap_db, tmp.Path(),
                                   std::filesystem::copy_options::overwrite_existing);
        std::filesystem::copy_file(snap_wal, tmp.WalPath(),
                                   std::filesystem::copy_options::overwrite_existing);
        {
            auto reopened = Database::Open(tmp.Path());
            ASSERT_TRUE(reopened.IsOk()) << reopened.Error();
            auto db = std::move(reopened).Value();
            auto cnt = db->Execute("SELECT COUNT(*) FROM t;");
            ASSERT_TRUE(cnt.IsOk()) << cnt.Error();
            EXPECT_EQ(std::get<int64_t>(cnt.Value().rows[0][0]), 1)
                << "미커밋 SlotInsert 가 되돌려지지 않았습니다";
            // 되돌린 슬롯 본문도 0 이어야 합니다.
            const auto pages = DatabaseInspector::InspectPages(*db);
            ASSERT_TRUE(pages.IsOk()) << pages.Error();
            for (const auto& ps : pages.Value()) {
                if (ps.page_type_name != "TupleData") continue;
                auto det = DatabaseInspector::InspectPage(*db, ps.page_id);
                ASSERT_TRUE(det.IsOk()) << det.Error();
                const auto& d = det.Value();
                for (const auto& slot : d.tuple_slots) {
                    if (slot.occupied) continue;
                    for (uint16_t b = 0; b < d.summary.row_stride; ++b) {
                        ASSERT_EQ(d.raw_bytes[slot.offset + b], 0u)
                            << "복구 undo 뒤 페이지 " << ps.page_id << " 슬롯 "
                            << slot.slot_idx << " 본문이 0 이 아닙니다";
                    }
                }
            }
            db->Close();
        }

        std::error_code ec;
        std::filesystem::remove(snap_db, ec);
        std::filesystem::remove(snap_wal, ec);
    }
}

TEST(CanonPageInitWalTest, PageInitLogsOnlyTheNonZeroPrefixAndZeroFillsOnRedo) {
    // PageInit 은 "방금 할당한 페이지가 이렇게 생겼다" 를 적는 레코드입니다.
    // 전 이미지가 없으니 증폭은 없지만, 8KB 를 통째로 실었습니다. 그런데 페이지를
    // 새로 만드는 시점에는 그 8KB 가 대부분 0 입니다 — 힙 페이지는 헤더 40 B 와
    // 비트맵 몇 바이트, 첫 행 row_stride 까지가 내용이고 나머지 슬롯은 전부
    // 비어 있습니다. 그래서 뒤쪽 0 을 잘라 앞부분만 싣고, 적용기가 8KB 를 0 으로
    // 채운 뒤 그 앞부분만 올립니다(명세 3.2).
    //
    // 1. 로그 모양: 8KB 를 통째로 싣는 PageInit 이 하나도 없어야 합니다.
    {
        TempDb tmp("page_init_shape");
        DbConfig cfg;
        cfg.sync_wal_on_commit = false;
        auto db = Database::Open(tmp.Path(), cfg).Value();
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE t (id INT64 PRIMARY KEY, pad CHAR(200) NOT NULL);").IsOk());

        const std::string pad(200, 'x');
        const int64_t kRows = 1200;
        ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
        for (int64_t i = 0; i < kRows; ++i) {
            ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                    {Value{i}, Value{pad}}).IsOk());
        }
        ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

        auto wal = DatabaseInspector::InspectWal(*db);
        ASSERT_TRUE(wal.IsOk()) << wal.Error();
        int page_inits = 0;
        int full_page_inits = 0;
        uint16_t widest = 0;
        uint64_t total_bytes = 0;
        for (const auto& f : wal.Value().frames) {
            if (f.type_name != "PageInit") continue;
            ++page_inits;
            total_bytes += f.data_len;
            widest = (std::max)(widest, f.data_len);
            if (f.data_len == static_cast<uint16_t>(kPageSize)) ++full_page_inits;
            EXPECT_EQ(f.offset, 0u) << "PageInit 은 offset 을 쓰지 않습니다";
            EXPECT_NE(f.page_id, kInvalidPageId) << "PageInit 에 page_id 가 없습니다";
        }
        EXPECT_GT(page_inits, 10) << "검사할 PageInit 이 " << page_inits << "건뿐입니다";
        EXPECT_EQ(full_page_inits, 0)
            << "8KB 를 통째로 싣는 PageInit 이 " << full_page_inits
            << "건 있습니다. 뒤쪽 0 을 자르지 않은 것입니다";
        // 자르기 전에는 건당 정확히 8192 B 였습니다. 평균이 그 절반 아래로
        // 내려오지 않으면 자르기가 거의 듣지 않은 것입니다.
        EXPECT_LT(total_bytes, static_cast<uint64_t>(page_inits) * (kPageSize / 2))
            << "PageInit " << page_inits << "건 평균 " << (total_bytes / page_inits)
            << " B — 자르기가 듣지 않았습니다";
        std::cout << "[PageInit] " << page_inits << "건, 평균 "
                  << (total_bytes / page_inits) << " B, 가장 넓은 것 " << widest
                  << " B (자르기 전에는 모두 8192 B)" << std::endl;

        auto cnt = db->Execute("SELECT COUNT(*) FROM t;");
        ASSERT_TRUE(cnt.IsOk()) << cnt.Error();
        EXPECT_EQ(std::get<int64_t>(cnt.Value().rows[0][0]), kRows);
        db->Close();
    }

    // 2. 가장 위험한 자리 — 재사용된 페이지에 PageInit 을 redo 하는 것.
    //    페이로드가 앞부분뿐이니, 적용기가 8KB 를 0 으로 채우지 않고 덧칠만
    //    하면 그 페이지에 살던 **다른 테이블의 바이트** 가 뒤쪽에 남습니다.
    //    그러면 명세 2.3 의 빈 슬롯 불변식이 깨지고, 외부 파서는 비어 있다고
    //    표시된 슬롯에서 쓰레기를 읽습니다.
    //
    //    그 상황을 일부러 만듭니다. 테이블 a 로 페이지를 채워 두고 그 시점의
    //    .cdb 를 떠 둡니다. 그 다음 a 를 지워 페이지를 프리 리스트로 돌리고,
    //    테이블 b 를 만들어 같은 페이지를 다시 받습니다. 마지막으로 **옛 .cdb**
    //    (= a 의 바이트가 그대로 있는 이미지)에 **새 WAL** 을 물려 복구시킵니다.
    {
        TempDb tmp("page_init_reuse_redo");
        std::filesystem::path snap_db = tmp.Path();
        snap_db += ".snap";
        std::filesystem::path snap_wal = tmp.WalPath();
        snap_wal += ".snap";

        const std::string filler(120, 'A');
        std::vector<uint32_t> reused_pids;
        {
            DbConfig cfg;
            cfg.sync_wal_on_commit = true;
            auto db = Database::Open(tmp.Path(), cfg).Value();
            ASSERT_TRUE(db->Execute(
                "CREATE TABLE a (id INT64 PRIMARY KEY, pad CHAR(120) NOT NULL);").IsOk());
            ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
            for (int64_t i = 0; i < 400; ++i) {
                ASSERT_TRUE(db->Execute("INSERT INTO a VALUES (?, ?);",
                                        {Value{i}, Value{filler}}).IsOk());
            }
            ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

            // a 의 바이트가 디스크에 앉은 이미지를 떠 둡니다.
            ASSERT_TRUE(db->Execute("CHECKPOINT;").IsOk());
            std::filesystem::copy_file(tmp.Path(), snap_db,
                                       std::filesystem::copy_options::overwrite_existing);

            // 페이지를 프리 리스트로 돌리고, 새 테이블이 같은 페이지를 받게 합니다.
            ASSERT_TRUE(db->Execute("DROP TABLE a;").IsOk());
            ASSERT_TRUE(db->Execute(
                "CREATE TABLE b (id INT64 PRIMARY KEY, tag CHAR(16) NOT NULL);").IsOk());
            ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
            for (int64_t i = 0; i < 150; ++i) {
                ASSERT_TRUE(db->Execute("INSERT INTO b VALUES (?, 'b');",
                                        {Value{i}}).IsOk());
            }
            ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

            {
                const auto pg = DatabaseInspector::InspectPages(*db);
                ASSERT_TRUE(pg.IsOk()) << pg.Error();
                for (const auto& ps : pg.Value()) {
                    if (ps.page_type_name != "TupleData") continue;
                    reused_pids.push_back(ps.page_id);
                }
            }
            std::filesystem::copy_file(tmp.WalPath(), snap_wal,
                                       std::filesystem::copy_options::overwrite_existing);
            db->Close();
        }
        ASSERT_FALSE(reused_pids.empty()) << "b 의 힙 페이지를 찾지 못했습니다";

        // 복구 전 이미지의 그 페이지들을 쓰레기로 채웁니다. 프리 경로가 비운
        // 페이지를 0 으로 밀어 주므로 DROP + 재사용만으로는 이 상황이 디스크에
        // 남지 않지만, 그 비우기 쓰기가 디스크에 닿기 전에 죽으면 실제로
        // 이렇게 됩니다. PageInit 은 "페이지를 처음부터 만든다" 는 레코드이니,
        // 밑에 무엇이 깔려 있었든 결과가 같아야 합니다.
        auto splat_garbage = [&]() {
            std::fstream f(tmp.Path(), std::ios::in | std::ios::out | std::ios::binary);
            ASSERT_TRUE(f.good());
            // 0xAB. 문자 리터럴로 쓰면 char 가 signed 인 쪽에서 막힙니다.
            const std::vector<char> junk(kPageSize, static_cast<char>(0xAB));
            for (uint32_t pid : reused_pids) {
                f.seekp(static_cast<std::streamoff>(pid) * kPageSize, std::ios::beg);
                f.write(junk.data(), static_cast<std::streamsize>(junk.size()));
            }
            f.flush();
            ASSERT_TRUE(f.good());
        };

        auto check_recovered = [&](const char* what) {
            auto reopened = Database::Open(tmp.Path());
            ASSERT_TRUE(reopened.IsOk()) << what << ": " << reopened.Error();
            auto db = std::move(reopened).Value();

            auto cnt = db->Execute("SELECT COUNT(*) FROM b;");
            ASSERT_TRUE(cnt.IsOk()) << what << ": " << cnt.Error();
            EXPECT_EQ(std::get<int64_t>(cnt.Value().rows[0][0]), 150) << what;
            auto gone = db->Execute("SELECT COUNT(*) FROM a;");
            EXPECT_TRUE(gone.IsError()) << what << ": 지운 테이블 a 가 살아 있습니다";

            // 재사용된 페이지의 빈 슬롯이 전부 0 이어야 합니다. 0 이 아니면
            // 거기 남은 것은 테이블 a 의 행 바이트입니다.
            const auto pages = DatabaseInspector::InspectPages(*db);
            ASSERT_TRUE(pages.IsOk()) << what << ": " << pages.Error();
            int checked = 0;
            for (const auto& ps : pages.Value()) {
                if (ps.page_type_name != "TupleData") continue;
                auto det = DatabaseInspector::InspectPage(*db, ps.page_id);
                ASSERT_TRUE(det.IsOk()) << what << ": " << det.Error();
                const auto& d = det.Value();
                ASSERT_EQ(d.raw_bytes.size(), static_cast<size_t>(kPageSize));
                for (const auto& slot : d.tuple_slots) {
                    if (slot.occupied) continue;
                    ++checked;
                    for (uint16_t bi = 0; bi < d.summary.row_stride; ++bi) {
                        ASSERT_EQ(d.raw_bytes[slot.offset + bi], 0u)
                            << what << ": 페이지 " << ps.page_id << " 슬롯 "
                            << slot.slot_idx << " 는 비어 있는데 본문 " << bi
                            << "번 바이트가 0 이 아닙니다. PageInit redo 가 "
                               "8KB 를 0 으로 채우지 않아 그 자리에 깔려 "
                               "있던 바이트가 남은 것입니다";
                    }
                }
            }
            EXPECT_GT(checked, 0) << what << ": 검사한 빈 슬롯이 없습니다";
            db->Close();
        };

        std::filesystem::copy_file(snap_db, tmp.Path(),
                                   std::filesystem::copy_options::overwrite_existing);
        std::filesystem::copy_file(snap_wal, tmp.WalPath(),
                                   std::filesystem::copy_options::overwrite_existing);
        splat_garbage();
        check_recovered("쓰레기가 깔린 이미지 + 새 WAL 복구");

        // 3. 같은 WAL 을 이미 복구된 파일에 다시 물려도 같은 결과(멱등).
        //    PageInit 은 덧칠이 아니라 통째 쓰기이므로 몇 번 돌려도 같습니다.
        std::filesystem::copy_file(snap_wal, tmp.WalPath(),
                                   std::filesystem::copy_options::overwrite_existing);
        splat_garbage();
        check_recovered("쓰레기를 다시 깔고 같은 WAL 재적용");

        std::error_code ec;
        std::filesystem::remove(snap_db, ec);
        std::filesystem::remove(snap_wal, ec);
    }
}

TEST(CanonPreparedStatementTest, ReusesOneParseAcrossManyExecutions) {
    // Execute(sql, params) 는 매번 SQL 을 다시 파싱합니다. 같은 INSERT 를 수만
    // 번 돌리는 적재 경로에서 그 파싱이 전체의 20% 쯤을 가져갑니다
    // (docs/PERFORMANCE-TODO.md 5번). Prepare 는 파싱을 한 번만 하고 실행마다
    // 파라미터만 다시 묶습니다.
    //
    // 1. 같은 핸들을 여러 번 실행해도 매번 제대로 묶여야 합니다. 파라미터
    //    묶기가 AST 의 bound_value 자리에만 쓰므로 앞 실행의 값이 덮입니다 —
    //    그게 깨지면 두 번째 실행부터 첫 실행의 값이 다시 들어갑니다.
    {
        TempDb tmp("prepared_rebind");
        auto db = Database::Open(tmp.Path()).Value();
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE t (id INT64 PRIMARY KEY, grp INT64 NOT NULL, "
            "nm CHAR(20) NOT NULL);").IsOk());

        auto ins_res = db->Prepare("INSERT INTO t VALUES (?, ?, ?);");
        ASSERT_TRUE(ins_res.IsOk()) << ins_res.Error();
        auto ins = std::move(ins_res).Value();
        EXPECT_EQ(ins.ParamCount(), 3u);
        EXPECT_TRUE(ins.IsValid());

        ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
        for (int64_t i = 0; i < 500; ++i) {
            auto r = ins.Execute({Value{i}, Value{i % 7}, Value{std::string("n") + std::to_string(i)}});
            ASSERT_TRUE(r.IsOk()) << i << ": " << r.Error();
        }
        ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

        // 행마다 값이 제대로 들어갔는지. 한 번만 묶이고 재사용되었다면
        // 500행이 전부 같은 값일 것입니다.
        auto all = db->Execute("SELECT COUNT(*) FROM t;");
        ASSERT_TRUE(all.IsOk()) << all.Error();
        EXPECT_EQ(std::get<int64_t>(all.Value().rows[0][0]), 500);
        auto distinct_grp = db->Execute("SELECT COUNT(*) FROM t WHERE grp = 3;");
        ASSERT_TRUE(distinct_grp.IsOk()) << distinct_grp.Error();
        int64_t expect_grp3 = 0;
        for (int64_t i = 0; i < 500; ++i) {
            if (i % 7 == 3) ++expect_grp3;
        }
        EXPECT_EQ(std::get<int64_t>(distinct_grp.Value().rows[0][0]), expect_grp3)
            << "grp 이 매 실행에 다시 묶이지 않았습니다";
        auto spot = db->Execute("SELECT nm FROM t WHERE id = 499;");
        ASSERT_TRUE(spot.IsOk()) << spot.Error();
        ASSERT_EQ(spot.Value().rows.size(), 1u);
        EXPECT_EQ(std::get<std::string>(spot.Value().rows[0][0]), "n499");

        // 2. SELECT 핸들도 같은 식으로 다시 쓸 수 있어야 합니다.
        auto sel_res = db->Prepare("SELECT nm FROM t WHERE id = ?;");
        ASSERT_TRUE(sel_res.IsOk()) << sel_res.Error();
        auto sel = std::move(sel_res).Value();
        for (int64_t i : {0, 42, 199, 499, 7}) {
            auto r = sel.Execute({Value{i}});
            ASSERT_TRUE(r.IsOk()) << i << ": " << r.Error();
            ASSERT_EQ(r.Value().rows.size(), 1u) << "id=" << i;
            EXPECT_EQ(std::get<std::string>(r.Value().rows[0][0]),
                      std::string("n") + std::to_string(i))
                << "id=" << i << " 에서 앞 실행의 값이 그대로 쓰였습니다";
        }

        // 3. 파라미터 개수가 다르면 오류여야 합니다.
        auto bad = sel.Execute({Value{int64_t{1}}, Value{int64_t{2}}});
        EXPECT_TRUE(bad.IsError()) << "파라미터 개수가 안 맞는데 통과했습니다";

        db->Close();
    }

    // 4. 명시 트랜잭션 핸들 위에서도 돌아야 합니다.
    {
        TempDb tmp("prepared_txn");
        auto db = Database::Open(tmp.Path()).Value();
        ASSERT_TRUE(db->Execute("CREATE TABLE t (id INT64 PRIMARY KEY, v INT64 NOT NULL);").IsOk());
        auto ins = std::move(db->Prepare("INSERT INTO t VALUES (?, ?);")).Value();

        auto txn_res = db->BeginTransaction();
        ASSERT_TRUE(txn_res.IsOk()) << txn_res.Error();
        auto txn = std::move(txn_res).Value();
        for (int64_t i = 0; i < 20; ++i) {
            auto r = ins.Execute(txn, {Value{i}, Value{i * 2}});
            ASSERT_TRUE(r.IsOk()) << r.Error();
        }
        ASSERT_TRUE(txn.Commit().IsOk());

        auto cnt = db->Execute("SELECT COUNT(*) FROM t;");
        ASSERT_TRUE(cnt.IsOk()) << cnt.Error();
        EXPECT_EQ(std::get<int64_t>(cnt.Value().rows[0][0]), 20);

        // 롤백도 그대로여야 합니다.
        auto txn2 = std::move(db->BeginTransaction()).Value();
        ASSERT_TRUE(ins.Execute(txn2, {Value{int64_t{900}}, Value{int64_t{0}}}).IsOk());
        ASSERT_TRUE(txn2.Rollback().IsOk());
        auto cnt2 = db->Execute("SELECT COUNT(*) FROM t;");
        ASSERT_TRUE(cnt2.IsOk()) << cnt2.Error();
        EXPECT_EQ(std::get<int64_t>(cnt2.Value().rows[0][0]), 20);
        db->Close();
    }

    // 5. 스키마가 바뀌어도 낡은 계획으로 조용히 틀린 답을 내지 않아야 합니다.
    //    이름 해석은 실행할 때마다 카탈로그를 보므로, 테이블이 사라지면 그
    //    실행이 오류로 떨어집니다.
    {
        TempDb tmp("prepared_ddl");
        auto db = Database::Open(tmp.Path()).Value();
        ASSERT_TRUE(db->Execute("CREATE TABLE t (id INT64 PRIMARY KEY, v INT64 NOT NULL);").IsOk());
        auto sel = std::move(db->Prepare("SELECT v FROM t WHERE id = ?;")).Value();
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (1, 11);").IsOk());
        auto ok = sel.Execute({Value{int64_t{1}}});
        ASSERT_TRUE(ok.IsOk()) << ok.Error();
        EXPECT_EQ(std::get<int64_t>(ok.Value().rows[0][0]), 11);

        ASSERT_TRUE(db->Execute("DROP TABLE t;").IsOk());
        auto after = sel.Execute({Value{int64_t{1}}});
        EXPECT_TRUE(after.IsError())
            << "테이블이 사라졌는데 낡은 계획이 답을 냈습니다";
        db->Close();
    }

    // 6. 데이터베이스가 먼저 사라져도 죽은 포인터를 따라가지 않아야 합니다.
    {
        TempDb tmp("prepared_outlives_db");
        PreparedStatement ps;
        {
            auto db = Database::Open(tmp.Path()).Value();
            ASSERT_TRUE(db->Execute("CREATE TABLE t (id INT64 PRIMARY KEY);").IsOk());
            ps = std::move(db->Prepare("SELECT COUNT(*) FROM t;")).Value();
            EXPECT_TRUE(ps.IsValid());
            db->Close();
        } // db 파괴
        EXPECT_FALSE(ps.IsValid());
        auto r = ps.Execute();
        EXPECT_TRUE(r.IsError()) << "파괴된 데이터베이스에 실행이 통과했습니다";
        EXPECT_EQ(r.Code(), ErrorCode::Closed);
    }

    // 7. 같은 문장을 Prepare 로 돌린 결과가 Execute(sql, params) 와 같아야
    //    합니다. 빠른 길이 다른 답을 내면 아무 의미가 없습니다.
    {
        TempDb tmp("prepared_same_answer");
        auto db = Database::Open(tmp.Path()).Value();
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE t (id INT64 PRIMARY KEY, grp INT64 NOT NULL, amt FLOAT64 NOT NULL);").IsOk());
        ASSERT_TRUE(db->Execute("CREATE INDEX idx_t_grp ON t (grp);").IsOk());
        auto ins = std::move(db->Prepare("INSERT INTO t VALUES (?, ?, ?);")).Value();
        ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
        for (int64_t i = 0; i < 300; ++i) {
            ASSERT_TRUE(ins.Execute({Value{i}, Value{(i * 7919) % 13},
                                     Value{static_cast<double>(i) * 1.5}}).IsOk());
        }
        ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

        auto agg = std::move(db->Prepare(
            "SELECT grp, COUNT(*), SUM(amt) FROM t WHERE grp >= ? GROUP BY grp ORDER BY grp;")).Value();
        for (int64_t lo : {0, 5, 11}) {
            auto a = agg.Execute({Value{lo}});
            ASSERT_TRUE(a.IsOk()) << a.Error();
            auto b = db->Execute(
                "SELECT grp, COUNT(*), SUM(amt) FROM t WHERE grp >= ? GROUP BY grp ORDER BY grp;",
                {Value{lo}});
            ASSERT_TRUE(b.IsOk()) << b.Error();
            ASSERT_EQ(a.Value().rows.size(), b.Value().rows.size()) << "lo=" << lo;
            for (size_t r = 0; r < a.Value().rows.size(); ++r) {
                ASSERT_EQ(a.Value().rows[r].size(), b.Value().rows[r].size());
                for (size_t c = 0; c < a.Value().rows[r].size(); ++c) {
                    EXPECT_EQ(a.Value().rows[r][c], b.Value().rows[r][c])
                        << "lo=" << lo << " 행 " << r << " 열 " << c
                        << ": 준비된 문장과 그냥 Execute 의 답이 다릅니다";
                }
            }
        }
        db->Close();
    }
}


namespace {

// 인덱스 키를 숫자로 읽습니다. 이 테스트가 보는 인덱스는 둘 다 INT64
// 한 컬럼이라 key_display 가 10진수 문자열입니다. 문자열끼리 비교하면
// "10" < "9" 가 되므로 숫자로 바꿔서 봅니다.
long long ParseInt64Key(const std::string& disp) {
    return std::stoll(disp);
}

// 리프들의 채움률과 체인 상태. 분할 지점을 건드리면 제일 먼저 깨질 수
// 있는 곳이라 같이 봅니다.
struct LeafShape {
    uint32_t leaves = 0;
    uint32_t max_keys = 0;
    uint64_t entries = 0;
    double fill = 0.0;
    uint32_t chain_len = 0;
    bool chain_ok = false;  // next_leaf 가 리프 전체를 한 줄로 잇는지
    bool ordered = false;   // 체인을 따라가며 (키, RID) 가 단조 증가하는지
};

LeafShape ReadLeafShape(canondb::Database& db, const char* index_name) {
    LeafShape sh;
    auto bt_res = canondb::DatabaseInspector::InspectBTree(db, index_name);
    if (bt_res.IsError()) return sh;
    const auto& bt = bt_res.Value();

    std::unordered_map<uint32_t, const canondb::InspectedBTreeNode*> by_pid;
    std::set<uint32_t> has_predecessor;
    for (const auto& nd : bt.nodes) {
        by_pid[nd.page_id] = &nd;
        if (!nd.is_leaf) continue;
        ++sh.leaves;
        sh.entries += nd.key_count;
        sh.max_keys = (std::max)(sh.max_keys, static_cast<uint32_t>(nd.max_keys));
        if (nd.next_leaf != canondb::kInvalidPageId) {
            has_predecessor.insert(nd.next_leaf);
        }
    }
    if (sh.leaves != 0 && sh.max_keys != 0) {
        sh.fill = static_cast<double>(sh.entries) /
                  (static_cast<double>(sh.leaves) * static_cast<double>(sh.max_keys));
    }

    // 체인의 머리를 찾습니다. 아무도 가리키지 않는 리프가 정확히 하나여야
    // 합니다. 둘 이상이면 체인이 끊어진 것입니다.
    uint32_t head = canondb::kInvalidPageId;
    uint32_t head_count = 0;
    for (const auto& nd : bt.nodes) {
        if (nd.is_leaf && has_predecessor.count(nd.page_id) == 0) {
            ++head_count;
            head = nd.page_id;
        }
    }
    if (head_count != 1) return sh;

    // 체인을 따라가며 길이와 (키, RID) 순서를 봅니다.
    std::vector<std::pair<long long, std::pair<uint32_t, uint16_t>>> seq;
    std::set<uint32_t> seen;
    uint32_t pid = head;
    while (pid != canondb::kInvalidPageId && seen.insert(pid).second) {
        auto it = by_pid.find(pid);
        if (it == by_pid.end() || !it->second->is_leaf) break;
        for (const auto& e : it->second->entries) {
            seq.push_back({ParseInt64Key(e.key_display), {e.rid_page_id, e.rid_slot_idx}});
        }
        ++sh.chain_len;
        pid = it->second->next_leaf;
    }
    sh.chain_ok = (sh.chain_len == sh.leaves) &&
                  (seq.size() == static_cast<size_t>(sh.entries));
    sh.ordered = std::is_sorted(seq.begin(), seq.end());
    return sh;
}

// 인덱스에 실제로 들어 있는 키를 리프 순서대로 모읍니다.
std::vector<long long> ReadLeafKeys(canondb::Database& db, const char* index_name) {
    std::vector<long long> out;
    auto bt_res = canondb::DatabaseInspector::InspectBTree(db, index_name);
    if (bt_res.IsError()) return out;
    for (const auto& nd : bt_res.Value().nodes) {
        if (!nd.is_leaf) continue;
        for (const auto& e : nd.entries) {
            out.push_back(ParseInt64Key(e.key_display));
        }
    }
    std::sort(out.begin(), out.end());
    return out;
}

} // namespace

TEST(CanonBTreeSplitTest, RightEdgeAppendFillsLeavesInsteadOfHalvingThem) {
    // 리프가 꽉 차면 반으로 가릅니다. 그런데 차례로 올라가는 키(자동 증가
    // PK, 타임스탬프)에서는 삽입이 늘 맨 오른쪽 리프로 가므로, 반으로 가르면
    // **모든** 리프가 절반만 찬 트리가 됩니다. 노드 수가 두 배가 되고 그만큼
    // PageInit 과 분할 델타(PageDelta, 전·후를 둘 다 싣는다)가 더 쌓입니다.
    //
    // 그래서 맨 오른쪽 리프의 끝에 붙는 삽입이면 왼쪽을 꽉 채운 채 새 키만
    // 오른쪽으로 보냅니다. 다음 삽입도 그 노드로 가므로 끝까지 채워집니다.

    // 1. 올라가는 키 — 리프가 거의 꽉 차야 합니다. 고치기 전에는 50.7% 입니다.
    {
        TempDb tmp("btree_split_asc");
        DbConfig cfg;
        cfg.sync_wal_on_commit = false;
        auto open = Database::Open(tmp.Path(), cfg);
        ASSERT_TRUE(open.IsOk()) << open.Error();
        auto db = std::move(open).Value();
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE t (id INT64 PRIMARY KEY, grp INT64 NOT NULL);").IsOk());

        const int64_t kRows = 21000;
        ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
        for (int64_t i = 0; i < kRows; ++i) {
            auto ins = db->Execute("INSERT INTO t VALUES (?, ?);", {Value{i}, Value{i}});
            ASSERT_TRUE(ins.IsOk()) << i << ": " << ins.Error();
        }
        ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

        const auto sh = ReadLeafShape(*db, "__pk_t_id");
        ASSERT_GT(sh.leaves, 10u) << "리프가 " << sh.leaves << "개뿐이라 검사 의미가 없습니다";
        std::cout << "[split] 올라가는 키: 리프 " << sh.leaves << "개, 채움 "
                  << (100.0 * sh.fill) << "%" << std::endl;
        EXPECT_GT(sh.fill, 0.85)
            << "올라가는 키인데 리프 채움률이 " << (100.0 * sh.fill)
            << "% 입니다. 맨 오른쪽 끝에 붙는 삽입에서도 반으로 가르고 있습니다";

        EXPECT_TRUE(sh.chain_ok)
            << "리프 체인 길이 " << sh.chain_len << " != 리프 수 " << sh.leaves;
        EXPECT_TRUE(sh.ordered) << "체인을 따라간 (키, RID) 가 정렬되어 있지 않습니다";

        // 인덱스 스캔과 순차 스캔의 답이 같아야 합니다.
        auto seq = db->Execute("SELECT COUNT(*) FROM t;");
        ASSERT_TRUE(seq.IsOk()) << seq.Error();
        EXPECT_EQ(std::get<int64_t>(seq.Value().rows[0][0]), kRows);
        auto idx = db->Execute("SELECT COUNT(*) FROM t WHERE id >= 0 AND id < 21000;");
        ASSERT_TRUE(idx.IsOk()) << idx.Error();
        EXPECT_EQ(std::get<int64_t>(idx.Value().rows[0][0]), kRows)
            << "인덱스 스캔과 순차 스캔이 갈립니다";

        // 분할 지점 바로 옆이 가장 위험하므로 경계값을 하나씩 찾아봅니다.
        for (int64_t probe : {int64_t{0}, int64_t{1}, kRows / 2, kRows - 2, kRows - 1}) {
            auto one = db->Execute("SELECT grp FROM t WHERE id = ?;", {Value{probe}});
            ASSERT_TRUE(one.IsOk()) << probe << ": " << one.Error();
            ASSERT_EQ(one.Value().rows.size(), 1u) << "id=" << probe << " 를 못 찾습니다";
            EXPECT_EQ(std::get<int64_t>(one.Value().rows[0][0]), probe);
        }

        auto ord = db->Execute("SELECT id FROM t ORDER BY id LIMIT 5;");
        ASSERT_TRUE(ord.IsOk()) << ord.Error();
        ASSERT_EQ(ord.Value().rows.size(), 5u);
        for (size_t r = 0; r < 5; ++r) {
            EXPECT_EQ(std::get<int64_t>(ord.Value().rows[r][0]), static_cast<int64_t>(r));
        }
        db->Close();
    }

    // 2. 흩어진 키 — 예전처럼 반으로 갈라야 합니다. 끝 분할이 중간 삽입까지
    //    건드리면 리프가 한 키씩 쪼개지며 트리가 망가지므로 하한을 겁니다.
    {
        TempDb tmp("btree_split_scattered");
        DbConfig cfg;
        cfg.sync_wal_on_commit = false;
        auto open = Database::Open(tmp.Path(), cfg);
        ASSERT_TRUE(open.IsOk()) << open.Error();
        auto db = std::move(open).Value();
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE t (id INT64 PRIMARY KEY, grp INT64 NOT NULL);").IsOk());
        ASSERT_TRUE(db->Execute("CREATE INDEX idx_t_grp ON t (grp);").IsOk());

        const int64_t kRows = 21000;
        ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
        for (int64_t i = 0; i < kRows; ++i) {
            auto ins = db->Execute("INSERT INTO t VALUES (?, ?);",
                                   {Value{i}, Value{(i * 7919) % 1000}});
            ASSERT_TRUE(ins.IsOk()) << i << ": " << ins.Error();
        }
        ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

        const auto sh = ReadLeafShape(*db, "idx_t_grp");
        ASSERT_GT(sh.leaves, 10u);
        std::cout << "[split] 흩어진 키: 리프 " << sh.leaves << "개, 채움 "
                  << (100.0 * sh.fill) << "%" << std::endl;
        EXPECT_GT(sh.fill, 0.45)
            << "흩어진 키의 리프 채움률이 " << (100.0 * sh.fill)
            << "% 로 떨어졌습니다. 끝 분할이 중간 삽입까지 건드린 것 같습니다";
        EXPECT_TRUE(sh.chain_ok);
        EXPECT_TRUE(sh.ordered);

        auto idx = db->Execute("SELECT COUNT(*) FROM t WHERE grp >= 0 AND grp < 1000;");
        ASSERT_TRUE(idx.IsOk()) << idx.Error();
        EXPECT_EQ(std::get<int64_t>(idx.Value().rows[0][0]), kRows);
        db->Close();
    }

    // 3. 끝 분할이 만드는 상태는 "키 하나만 든 오른쪽 노드" 입니다. 삭제
    //    경로의 재균형 기준(max_keys/2)에서 보면 바로 미달인 노드라, 그
    //    상태에서 지우고 다시 넣어도 멀쩡해야 합니다.
    {
        TempDb tmp("btree_split_delete");
        auto open = Database::Open(tmp.Path());
        ASSERT_TRUE(open.IsOk()) << open.Error();
        auto db = std::move(open).Value();
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64 NOT NULL);").IsOk());

        const int64_t kRows = 9000;
        const int64_t kDeleted = 1500;
        ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
        for (int64_t i = 0; i < kRows; ++i) {
            ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                    {Value{i}, Value{i}}).IsOk());
        }
        ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

        // 오른쪽 끝에서부터 지웁니다 — 키 하나짜리 노드를 정면으로 때립니다.
        ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
        for (int64_t i = kRows - 1; i >= kRows - kDeleted; --i) {
            auto del = db->Execute("DELETE FROM t WHERE id = ?;", {Value{i}});
            ASSERT_TRUE(del.IsOk()) << i << ": " << del.Error();
        }
        ASSERT_TRUE(db->Execute("COMMIT;").IsOk());
        auto vac = db->Execute("VACUUM;");
        ASSERT_TRUE(vac.IsOk()) << vac.Error();

        auto after = db->Execute("SELECT COUNT(*) FROM t;");
        ASSERT_TRUE(after.IsOk()) << after.Error();
        EXPECT_EQ(std::get<int64_t>(after.Value().rows[0][0]), kRows - kDeleted);
        auto after_idx = db->Execute("SELECT COUNT(*) FROM t WHERE id >= 0;");
        ASSERT_TRUE(after_idx.IsOk()) << after_idx.Error();
        EXPECT_EQ(std::get<int64_t>(after_idx.Value().rows[0][0]), kRows - kDeleted)
            << "삭제 뒤 인덱스 스캔과 순차 스캔이 갈립니다";

        {
            const auto sh = ReadLeafShape(*db, "__pk_t_id");
            EXPECT_TRUE(sh.chain_ok) << "삭제 뒤 리프 체인이 깨졌습니다";
            EXPECT_TRUE(sh.ordered) << "삭제 뒤 (키, RID) 순서가 깨졌습니다";
        }

        // 지운 자리에 다시 넣을 수 있어야 합니다.
        ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
        for (int64_t i = kRows - kDeleted; i < kRows; ++i) {
            auto ins = db->Execute("INSERT INTO t VALUES (?, ?);",
                                   {Value{i}, Value{i * 2}});
            ASSERT_TRUE(ins.IsOk()) << i << ": " << ins.Error();
        }
        ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

        auto back = db->Execute("SELECT COUNT(*) FROM t;");
        ASSERT_TRUE(back.IsOk()) << back.Error();
        EXPECT_EQ(std::get<int64_t>(back.Value().rows[0][0]), kRows);
        auto spot = db->Execute("SELECT v FROM t WHERE id = ?;", {Value{kRows - 1}});
        ASSERT_TRUE(spot.IsOk()) << spot.Error();
        ASSERT_EQ(spot.Value().rows.size(), 1u);
        EXPECT_EQ(std::get<int64_t>(spot.Value().rows[0][0]), (kRows - 1) * 2);
        {
            const auto sh = ReadLeafShape(*db, "__pk_t_id");
            EXPECT_TRUE(sh.chain_ok) << "재삽입 뒤 리프 체인이 깨졌습니다";
            EXPECT_TRUE(sh.ordered) << "재삽입 뒤 (키, RID) 순서가 깨졌습니다";
        }
        db->Close();
    }

    // 4. 끝 분할을 포함한 적재의 크래시 복구. 분할은 PageInit(새 오른쪽 노드)
    //    + PageDelta(왼쪽 노드) + 내부 노드 수정으로 적히므로, 복구가 그 셋을
    //    제대로 돌려야 체인과 순서와 채움률이 살아남습니다.
    {
        TempDb tmp("btree_split_recovery");
        std::filesystem::path snap_db = tmp.Path();
        snap_db += ".snap";
        std::filesystem::path snap_wal = tmp.WalPath();
        snap_wal += ".snap";

        const int64_t kRows = 9000;
        {
            auto open = Database::Open(tmp.Path());
            ASSERT_TRUE(open.IsOk()) << open.Error();
            auto db = std::move(open).Value();
            ASSERT_TRUE(db->Execute(
                "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64 NOT NULL);").IsOk());
            ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
            for (int64_t i = 0; i < kRows; ++i) {
                ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                        {Value{i}, Value{i}}).IsOk());
            }
            ASSERT_TRUE(db->Execute("COMMIT;").IsOk());
            // 커밋 직후, 체크포인트 전의 모습을 떠 둡니다.
            std::filesystem::copy_file(tmp.Path(), snap_db,
                                       std::filesystem::copy_options::overwrite_existing);
            std::filesystem::copy_file(tmp.WalPath(), snap_wal,
                                       std::filesystem::copy_options::overwrite_existing);
            db->Close();
        }

        auto check = [&](const char* what) {
            auto open = Database::Open(tmp.Path());
            ASSERT_TRUE(open.IsOk()) << what << ": " << open.Error();
            auto db = std::move(open).Value();
            auto seq = db->Execute("SELECT COUNT(*) FROM t;");
            ASSERT_TRUE(seq.IsOk()) << what << ": " << seq.Error();
            EXPECT_EQ(std::get<int64_t>(seq.Value().rows[0][0]), kRows) << what;
            auto idx = db->Execute("SELECT COUNT(*) FROM t WHERE id >= 0;");
            ASSERT_TRUE(idx.IsOk()) << what << ": " << idx.Error();
            EXPECT_EQ(std::get<int64_t>(idx.Value().rows[0][0]), kRows)
                << what << ": 복구 뒤 인덱스 스캔과 순차 스캔이 갈립니다";
            const auto sh = ReadLeafShape(*db, "__pk_t_id");
            EXPECT_TRUE(sh.chain_ok) << what << ": 복구 뒤 리프 체인이 깨졌습니다";
            EXPECT_TRUE(sh.ordered) << what << ": 복구 뒤 (키, RID) 순서가 깨졌습니다";
            EXPECT_GT(sh.fill, 0.85)
                << what << ": 복구 뒤 채움률이 " << (100.0 * sh.fill) << "% 입니다";
            db->Close();
        };

        std::filesystem::copy_file(snap_db, tmp.Path(),
                                   std::filesystem::copy_options::overwrite_existing);
        std::filesystem::copy_file(snap_wal, tmp.WalPath(),
                                   std::filesystem::copy_options::overwrite_existing);
        check("스냅샷 + WAL 복구");

        // 같은 WAL 을 한 번 더 올려도 같은 결과여야 합니다(멱등).
        std::filesystem::copy_file(snap_wal, tmp.WalPath(),
                                   std::filesystem::copy_options::overwrite_existing);
        check("같은 WAL 재적용");

        std::error_code ec;
        std::filesystem::remove(snap_db, ec);
        std::filesystem::remove(snap_wal, ec);
    }
}

namespace {

// WAL 프레임을 테스트에서 직접 뜯어 보고 다시 적기 위한 리틀엔디언 보조
// 함수들. 명세의 바이트 배치를 테스트가 **직접** 알고 있어야 엔진의 헬퍼를
// 같이 쓰다가 둘이 함께 틀리는 일이 없습니다.
uint16_t WalTestGetU16(const uint8_t* p) {
    return static_cast<uint16_t>(static_cast<uint16_t>(p[0]) |
                                 (static_cast<uint16_t>(p[1]) << 8));
}
uint32_t WalTestGetU32(const uint8_t* p) {
    return static_cast<uint32_t>(p[0]) | (static_cast<uint32_t>(p[1]) << 8) |
           (static_cast<uint32_t>(p[2]) << 16) | (static_cast<uint32_t>(p[3]) << 24);
}
uint64_t WalTestGetU64(const uint8_t* p) {
    uint64_t v = 0;
    for (int i = 7; i >= 0; --i) v = (v << 8) | static_cast<uint64_t>(p[i]);
    return v;
}
void WalTestPutU16(std::vector<uint8_t>& out, uint16_t v) {
    out.push_back(static_cast<uint8_t>(v & 0xFFu));
    out.push_back(static_cast<uint8_t>((v >> 8) & 0xFFu));
}
void WalTestPutU32(std::vector<uint8_t>& out, uint32_t v) {
    for (int i = 0; i < 4; ++i) out.push_back(static_cast<uint8_t>((v >> (8 * i)) & 0xFFu));
}
void WalTestPutU64(std::vector<uint8_t>& out, uint64_t v) {
    for (int i = 0; i < 8; ++i) out.push_back(static_cast<uint8_t>((v >> (8 * i)) & 0xFFu));
}

std::vector<uint8_t> WalTestReadWholeFile(const std::filesystem::path& p) {
    std::vector<uint8_t> bytes;
    std::error_code ec;
    const auto size = std::filesystem::file_size(p, ec);
    if (ec) return bytes;
    bytes.resize(static_cast<size_t>(size));
    if (bytes.empty()) return bytes;
    std::ifstream in(p, std::ios::binary);
    if (!in.good()) return {};
    in.read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    if (in.gcount() != static_cast<std::streamsize>(bytes.size())) return {};
    return bytes;
}

} // namespace

TEST(CanonWalMetaCompactionTest, OmitsLsnAndTxnIdWhenThePreviousFrameAlreadyCarriesThem) {
    // WAL 레코드 하나에는 프레임 머리말 8 B 와 페이로드 메타 25 B, 합쳐 33 B 가
    // 붙어 있었습니다. 그 25 B 중 16 B 가 lsn 과 txn_id 인데, lsn 은 프레임마다
    // 하나씩만 쓰이고 txn_id 는 한 트랜잭션이 연달아 쓰는 동안 그대로입니다 —
    // 즉 두 값 모두 **바로 앞 프레임에서 그대로 따라옵니다.**
    //
    // 그래서 따라올 수 있으면 싣지 않고 type 바이트의 비트 6·7 로 알립니다
    // (명세 3.2). BTreeLeafInsert 는 실어야 하는 것이 8바이트 키와 6바이트 RID
    // 뿐인데 레코드 하나가 51 B 였습니다.
    TempDb tmp("wal_meta_compaction");
    DbConfig cfg;
    cfg.sync_wal_on_commit = false;
    cfg.auto_checkpoint_wal_bytes = 0;  // 재는 동안 WAL 이 잘려 나가지 않게
    auto open = Database::Open(tmp.Path(), cfg);
    ASSERT_TRUE(open.IsOk()) << open.Error();
    auto db = std::move(open).Value();
    ASSERT_TRUE(db->Execute(
        "CREATE TABLE t (id INT64 PRIMARY KEY, grp INT64 NOT NULL);").IsOk());
    ASSERT_TRUE(db->Execute("CREATE INDEX idx_t_grp ON t (grp);").IsOk());

    const int64_t kRows = 600;
    ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
    for (int64_t i = 0; i < kRows; ++i) {
        auto ins = db->Execute("INSERT INTO t VALUES (?, ?);",
                               {Value{i}, Value{(i * 7919) % 97}});
        ASSERT_TRUE(ins.IsOk()) << i << ": " << ins.Error();
    }
    ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

    auto wr = DatabaseInspector::InspectWal(*db);
    ASSERT_TRUE(wr.IsOk()) << wr.Error();
    const auto& rep = wr.Value();
    ASSERT_TRUE(rep.header_valid) << "WAL 헤더가 유효하지 않습니다";
    EXPECT_EQ(rep.version, canondb::detail::WalManager::kVersion)
        << "쓰는 쪽은 지금 버전만 적어야 합니다";
    ASSERT_GT(rep.frames.size(), 100u) << "프레임이 " << rep.frames.size() << "개뿐입니다";

    // 파일의 첫 프레임은 이어받을 앞 프레임이 없으므로 둘 다 명시해야 합니다.
    EXPECT_FALSE(rep.frames[0].lsn_implied)
        << "첫 프레임이 lsn 을 생략했습니다 — 이어받을 앞 프레임이 없습니다";
    EXPECT_FALSE(rep.frames[0].txn_implied)
        << "첫 프레임이 txn_id 를 생략했습니다";
    EXPECT_EQ(rep.frames[0].meta_len, 25u);

    // lsn 은 프레임마다 정확히 1 씩 올라야 하고(한 파일 안에서), 그래서 첫
    // 프레임을 뺀 전부가 lsn 을 생략할 수 있어야 합니다.
    size_t meta9 = 0, meta17 = 0, meta25 = 0;
    size_t lsn_spelled_out = 0;
    uint64_t prev_lsn = 0;
    for (size_t i = 0; i < rep.frames.size(); ++i) {
        const auto& f = rep.frames[i];
        if (i > 0) {
            EXPECT_EQ(f.lsn, prev_lsn + 1)
                << "프레임 " << i << " 의 lsn 이 " << f.lsn << " 로 앞 프레임("
                << prev_lsn << ")의 +1 이 아닙니다";
            if (!f.lsn_implied) ++lsn_spelled_out;
        }
        prev_lsn = f.lsn;
        if (f.meta_len == 9) ++meta9;
        else if (f.meta_len == 17) ++meta17;
        else if (f.meta_len == 25) ++meta25;
        else ADD_FAILURE() << "프레임 " << i << " 의 meta_len 이 " << f.meta_len
                           << " 입니다 — 9 / 17 / 25 중 하나여야 합니다";
    }
    EXPECT_EQ(lsn_spelled_out, 0u)
        << lsn_spelled_out << "개 프레임이 앞 프레임의 lsn+1 인데도 lsn 을 적어 냈습니다";

    std::cout << "[wal-meta] 프레임 " << rep.frames.size() << "개 — meta 9B "
              << meta9 << ", 17B " << meta17 << ", 25B " << meta25 << std::endl;
    // 데이터 레코드는 거의 전부 두 비트가 서야 합니다. BeginTxn / CommitTxn 은
    // txn_id 를 명시하므로(진단 경로 때문) 17 B 로 남습니다.
    EXPECT_GT(meta9, rep.frames.size() * 9 / 10)
        << "두 비트가 다 선 프레임이 " << meta9 << "개뿐입니다 — 생략이 거의 안 되고 있습니다";
    EXPECT_LE(meta25, 1u) << "메타를 통째로 싣는 프레임이 " << meta25 << "개입니다";

    // BeginTxn / CommitTxn / AbortTxn / Checkpoint 는 txn_id 를 반드시 싣습니다.
    // 프레임 하나가 깨진 뒤의 멀쩡한 프레임들을 훑어 커밋된 트랜잭션을
    // 보고하는 진단 경로가 이어받을 값을 모르기 때문입니다.
    size_t txn_marker_frames = 0;
    for (const auto& f : rep.frames) {
        if (f.type_name == "BeginTxn" || f.type_name == "CommitTxn" ||
            f.type_name == "AbortTxn" || f.type_name == "Checkpoint") {
            ++txn_marker_frames;
            EXPECT_FALSE(f.txn_implied)
                << f.type_name << " (lsn=" << f.lsn
                << ") 이 txn_id 를 생략했습니다 — 진단 경로가 이어받을 값을 모릅니다";
        }
    }
    EXPECT_GE(txn_marker_frames, 2u) << "트랜잭션 경계 레코드가 보이지 않습니다";

    // 레코드 하나의 크기에 상한을 겁니다. 8바이트 키 단일 인덱스의
    // BTreeLeafInsert 는 8(프레임) + 9(메타) + 18(엔트리) = 35 B 입니다.
    size_t leaf_inserts = 0;
    uint32_t widest_leaf = 0;
    for (const auto& f : rep.frames) {
        if (f.type_name != "BTreeLeafInsert") continue;
        ++leaf_inserts;
        widest_leaf = (std::max)(widest_leaf, f.frame_bytes);
    }
    ASSERT_GT(leaf_inserts, 100u) << "BTreeLeafInsert 가 " << leaf_inserts << "건뿐입니다";
    std::cout << "[wal-meta] BTreeLeafInsert " << leaf_inserts << "건, 가장 큰 것 "
              << widest_leaf << " B" << std::endl;
    EXPECT_LE(widest_leaf, 40u)
        << "BTreeLeafInsert 한 건이 " << widest_leaf
        << " B 입니다 — 8바이트 키라면 35 B 여야 합니다";
    db->Close();
}

TEST(CanonWalMetaCompactionTest, ReplaysAWalWrittenInTheOlderVersionOneLayout) {
    // 버전 1 의 페이로드는 생략 비트가 없는 고정 25바이트 메타이고 필드 순서가
    // lsn(8) | txn_id(8) | type(1) | page_id(4) | offset(2) | data_len(2) 였습니다.
    // 읽는 쪽이 그것을 거절하면, 구버전에서 크래시한 뒤 남은 WAL 을 — 복구할
    // 수 있는 데이터를 — 버리는 것이 됩니다. 그래서 두 배치를 다 받습니다.
    //
    // 엔진이 적은 버전 2 WAL 을 **버전 1 배치로 다시 인코딩해서** 복구에
    // 먹입니다. 읽기 경로를 실제로 통과시켜 보는 것이 요점입니다.
    TempDb tmp("wal_v1_replay");
    const int64_t kRows = 400;
    // 정상 종료는 체크포인트를 돌리고 WAL 을 버립니다. 복구가
    // 해야 하는 WAL 을 얻으려면 커밋 직후의 다섬타율 떠 두어야 합니다.
    std::filesystem::path snap_db = tmp.Path();
    snap_db += ".snap";
    std::filesystem::path snap_wal = tmp.WalPath();
    snap_wal += ".snap";

    {
        DbConfig cfg;
        cfg.sync_wal_on_commit = true;
        cfg.auto_checkpoint_wal_bytes = 0;
        auto open = Database::Open(tmp.Path(), cfg);
        ASSERT_TRUE(open.IsOk()) << open.Error();
        auto db = std::move(open).Value();
        ASSERT_TRUE(db->Execute(
            "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64 NOT NULL);").IsOk());
        ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
        for (int64_t i = 0; i < kRows; ++i) {
            ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                    {Value{i}, Value{i * 3}}).IsOk());
        }
        ASSERT_TRUE(db->Execute("COMMIT;").IsOk());
        std::filesystem::copy_file(tmp.Path(), snap_db,
                                   std::filesystem::copy_options::overwrite_existing);
        std::filesystem::copy_file(tmp.WalPath(), snap_wal,
                                   std::filesystem::copy_options::overwrite_existing);
        db->Close();
    }
    std::filesystem::copy_file(snap_db, tmp.Path(),
                               std::filesystem::copy_options::overwrite_existing);
    std::filesystem::copy_file(snap_wal, tmp.WalPath(),
                               std::filesystem::copy_options::overwrite_existing);

    // 데이터 파일은 커밋 시점 그대로 두고(체크포인트를 끄었으므로 WAL 이
    // 복구를 해야 합니다), WAL 만 버전 1 배치로 바꿔 씁니다.
    const std::vector<uint8_t> v2 = WalTestReadWholeFile(tmp.WalPath());
    ASSERT_GT(v2.size(), 16u) << "WAL 파일을 읽지 못했습니다";
    ASSERT_EQ(WalTestGetU32(v2.data() + 4), canondb::detail::WalManager::kVersion)
        << "엔진이 지금 버전을 적지 않았습니다";

    std::vector<uint8_t> v1;
    v1.insert(v1.end(), v2.begin(), v2.begin() + 4);  // "CNWL"
    WalTestPutU32(v1, 1u);                                // 버전 1
    WalTestPutU64(v1, 0u);                                // reserved

    size_t pos = 16;
    size_t reencoded = 0;
    uint64_t prev_lsn = 0, prev_txn = 0;
    bool has_prev = false;
    while (pos + 8 <= v2.size()) {
        const uint32_t payload_len = WalTestGetU32(v2.data() + pos);
        ASSERT_LE(pos + 8 + payload_len, v2.size()) << "프레임 " << reencoded << " 가 잘렸습니다";
        const uint8_t* p = v2.data() + pos + 8;

        const uint8_t type_flags = p[0];
        const uint8_t rtype = static_cast<uint8_t>(type_flags & 0x3Fu);
        const bool lsn_implied = (type_flags & 0x40u) != 0u;
        const bool txn_implied = (type_flags & 0x80u) != 0u;
        ASSERT_TRUE(has_prev || (!lsn_implied && !txn_implied))
            << "첫 프레임이 생략 비트를 세웠습니다";
        size_t cur = 1;
        uint64_t lsn = 0, txn = 0;
        if (lsn_implied) { lsn = prev_lsn + 1; } else { lsn = WalTestGetU64(p + cur); cur += 8; }
        if (txn_implied) { txn = prev_txn; } else { txn = WalTestGetU64(p + cur); cur += 8; }
        const uint32_t page_id = WalTestGetU32(p + cur);
        const uint16_t offset = WalTestGetU16(p + cur + 4);
        const uint16_t data_len = WalTestGetU16(p + cur + 6);
        const size_t meta_len = cur + 8;
        const size_t body_len = payload_len - meta_len;

        // 버전 1 페이로드를 조립합니다.
        std::vector<uint8_t> pay;
        WalTestPutU64(pay, lsn);
        WalTestPutU64(pay, txn);
        pay.push_back(rtype);
        WalTestPutU32(pay, page_id);
        WalTestPutU16(pay, offset);
        WalTestPutU16(pay, data_len);
        pay.insert(pay.end(), p + meta_len, p + meta_len + body_len);
        ASSERT_EQ(pay.size(), 25u + body_len);

        WalTestPutU32(v1, static_cast<uint32_t>(pay.size()));
        WalTestPutU32(v1, detail::Crc32::Compute(pay.data(), pay.size()));
        v1.insert(v1.end(), pay.begin(), pay.end());

        prev_lsn = lsn;
        prev_txn = txn;
        has_prev = true;
        ++reencoded;
        pos += 8 + payload_len;
    }
    ASSERT_EQ(pos, v2.size()) << "버전 2 WAL 을 끝까지 읽지 못했습니다";
    ASSERT_GT(reencoded, 50u) << "다시 인코딩한 프레임이 " << reencoded << "개뿐입니다";
    std::cout << "[wal-v1] 프레임 " << reencoded << "개를 버전 1 배치로 다시 적었습니다: "
              << v2.size() << " B -> " << v1.size() << " B" << std::endl;
    EXPECT_GT(v1.size(), v2.size())
        << "버전 1 은 메타를 통째로 싣으므로 더 커야 합니다";

    {
        std::ofstream out(tmp.WalPath(), std::ios::binary | std::ios::trunc);
        ASSERT_TRUE(out.good());
        out.write(reinterpret_cast<const char*>(v1.data()),
                  static_cast<std::streamsize>(v1.size()));
        out.flush();
        ASSERT_TRUE(out.good());
    }

    // 버전 1 WAL 로 복구해도 모든 행이 돌아와야 합니다.
    auto reopened = Database::Open(tmp.Path());
    ASSERT_TRUE(reopened.IsOk()) << "버전 1 WAL 복구 실패: " << reopened.Error();
    auto db = std::move(reopened).Value();
    auto seq = db->Execute("SELECT COUNT(*) FROM t;");
    ASSERT_TRUE(seq.IsOk()) << seq.Error();
    EXPECT_EQ(std::get<int64_t>(seq.Value().rows[0][0]), kRows)
        << "버전 1 WAL 에서 복구된 행 수가 다릅니다";
    auto idx = db->Execute("SELECT COUNT(*) FROM t WHERE id >= 0;");
    ASSERT_TRUE(idx.IsOk()) << idx.Error();
    EXPECT_EQ(std::get<int64_t>(idx.Value().rows[0][0]), kRows)
        << "버전 1 WAL 복구 뒤 인덱스 스캔과 순차 스캔이 갈립니다";
    for (int64_t probe : {int64_t{0}, kRows / 2, kRows - 1}) {
        auto one = db->Execute("SELECT v FROM t WHERE id = ?;", {Value{probe}});
        ASSERT_TRUE(one.IsOk()) << probe << ": " << one.Error();
        ASSERT_EQ(one.Value().rows.size(), 1u) << "id=" << probe << " 를 못 찾습니다";
        EXPECT_EQ(std::get<int64_t>(one.Value().rows[0][0]), probe * 3);
    }
    db->Close();

    std::error_code ec;
    std::filesystem::remove(snap_db, ec);
    std::filesystem::remove(snap_wal, ec);
}

TEST(CanonWalMetaCompactionTest, StartsAFreshFrameChainAfterTheWalIsReset) {
    // 체크포인트는 WAL 을 비웁니다. 그러면 이어받을 앞 프레임도 없어지므로
    // 그 뒤의 첫 프레임은 lsn 과 txn_id 를 모두 실어야 합니다. 이 자리를
    // 놓치면 앞 프레임이 파일에 없는데도 "앞 프레임 + 1" 이라고 적힌 WAL 이
    // 생기고, 복구가 엉뚱한 lsn 으로 시작합니다.
    TempDb tmp("wal_meta_after_reset");
    DbConfig cfg;
    cfg.sync_wal_on_commit = false;
    cfg.auto_checkpoint_wal_bytes = 0;
    auto open = Database::Open(tmp.Path(), cfg);
    ASSERT_TRUE(open.IsOk()) << open.Error();
    auto db = std::move(open).Value();
    ASSERT_TRUE(db->Execute(
        "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64 NOT NULL);").IsOk());

    ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
    for (int64_t i = 0; i < 200; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                {Value{i}, Value{i}}).IsOk());
    }
    ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

    auto cp = db->Checkpoint();
    ASSERT_TRUE(cp.IsOk()) << cp.Error();

    ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
    for (int64_t i = 200; i < 400; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                {Value{i}, Value{i}}).IsOk());
    }
    ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

    auto wr = DatabaseInspector::InspectWal(*db);
    ASSERT_TRUE(wr.IsOk()) << wr.Error();
    const auto& rep = wr.Value();
    ASSERT_FALSE(rep.frames.empty())
        << "버린 WAL 에서 프레임을 하나도 읽지 못했습니다 — 첫 프레임이 "
        << "없는 앞 프레임을 이어받게다고 적혀 있으면 파서가 거기서 멈춙니다"
        << " (corrupt_tail=" << rep.corrupt_tail_detected << ")";
    EXPECT_FALSE(rep.frames[0].lsn_implied)
        << "체크포인트로 버린 WAL 의 첫 프레임이 lsn 을 생략했습니다";
    EXPECT_FALSE(rep.frames[0].txn_implied)
        << "체크포인트로 비운 WAL 의 첫 프레임이 txn_id 를 생략했습니다";
    // 이어지는 lsn 은 체크포인트 전 번호를 그대로 이어받습니다 — 1 부터
    // 다시 세지 않습니다.
    EXPECT_GT(rep.frames[0].lsn, 100u)
        << "첫 프레임의 lsn 이 " << rep.frames[0].lsn << " 입니다 — 번호를 되돌렸습니다";
    db->Close();

    // 비운 뒤의 WAL 로도 복구가 됩니다.
    auto reopened = Database::Open(tmp.Path());
    ASSERT_TRUE(reopened.IsOk()) << reopened.Error();
    auto db2 = std::move(reopened).Value();
    auto seq = db2->Execute("SELECT COUNT(*) FROM t;");
    ASSERT_TRUE(seq.IsOk()) << seq.Error();
    EXPECT_EQ(std::get<int64_t>(seq.Value().rows[0][0]), 400);
    db2->Close();
}

namespace {

// 흩어진 키. 반으로 가르는 분할을 일으키려면 오른쪽 끝에 붙지 않아야
// 합니다(그건 7번 항목이 처리하는 다른 경로입니다).
//
// `(i * 소수) % 소수` 같은 식은 **국소적으로는 단조 증가** 합니다 — 한참
// 동안 값이 일정하게 커지다 한 번 되돌아올 뿐이어서, 삽입이 거의 늘 노드의
// 오른쪽 끝에 붙습니다. 그러면 분할 때 새 키가 항상 오른쪽 절반으로 가고,
// 왼쪽 노드의 엔트리가 밀리는 경로를 아무도 지나지 않습니다. 그래서 i 의
// 비트를 뒤집습니다: 이어지는 i 끼리 키 공간에서 가장 멀리 떨어집니다.
// 2배로 두어 **짝수만** 쓰므로, 홀수 키는 반드시 기존 키 사이에 끼어듭니다.
int64_t ScatteredKey(int64_t i) {
    uint32_t v = static_cast<uint32_t>(i) & 0xFFFFu;
    uint32_t r = 0;
    for (int b = 0; b < 16; ++b) {
        r = static_cast<uint32_t>((r << 1) | (v & 1u));
        v >>= 1;
    }
    return static_cast<int64_t>(r) * 2LL;
}

} // namespace

TEST(CanonBTreeSplitWalTest, RollsBackSplitsExactly) {
    // 노드가 갈라질 때 왼쪽 노드는 오른쪽으로 옮겨간 절반을 비웁니다. 그
    // 구간의 **변경 전 이미지가 로그에 있어야** 되돌릴 수 있습니다. 되돌리면
    // key_count 가 다시 늘어나 그 슬롯들이 되살아나는데, 분할 뒤에 들어온
    // 삽입이 memmove 로 그 자리를 덮어썼을 수 있기 때문입니다.
    //
    // 그래서 분할 델타를 좁히면서 그 구간을 로그에서 빼면, 롤백한 트리에
    // 쓰레기 엔트리가 하나 남습니다. 이 테스트가 그걸 봅니다 — 분할을
    // 일으킨 다음, **같은 노드에 몇 건 더 넣고** 되돌립니다.
    TempDb tmp("btree_split_rollback");
    DbConfig cfg;
    cfg.sync_wal_on_commit = false;
    auto open = Database::Open(tmp.Path(), cfg);
    ASSERT_TRUE(open.IsOk()) << open.Error();
    auto db = std::move(open).Value();
    ASSERT_TRUE(db->Execute(
        "CREATE TABLE t (id INT64 PRIMARY KEY, v INT32 NOT NULL);").IsOk());

    // 리프 하나가 꽉 찰 때까지 넣고 커밋합니다. INT64 키는 엔트리 14 B 라
    // 노드당 583개입니다(명세 2.4의 공식).
    int64_t next = 0;
    ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
    for (; next < 583; ++next) {
        auto ins = db->Execute("INSERT INTO t VALUES (?, ?);",
                               {Value{ScatteredKey(next)}, Value{int32_t{1}}});
        ASSERT_TRUE(ins.IsOk()) << next << ": " << ins.Error();
    }
    ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

    const auto before = ReadLeafShape(*db, "__pk_t_id");
    ASSERT_EQ(before.leaves, 1u) << "리프가 아직 하나여야 합니다";
    ASSERT_EQ(before.max_keys, 583u) << "노드당 엔트리 수가 예상과 다릅니다";
    ASSERT_EQ(before.entries, 583u);
    ASSERT_TRUE(before.ordered);

    // 여기서부터 되돌립니다. 먼저 분할을 일으키고, 그 다음 같은 노드에
    // 몇 건 더 넣어 비워 둔 자리를 덮어씁니다.
    //
    // 뒤에 넣는 40건은 **기존 키 사이사이** 로 가야 합니다. (i * 7919) 같은
    // 식은 국소적으로 단조 증가해서, 이어지는 i 를 그냥 쓰면 40건이 전부
    // 오른쪽 노드로 가 버리고 왼쪽 노드의 비워 둔 자리를 아무도 건드리지
    // 않습니다 — 그러면 이 테스트가 잡으려는 것을 못 잡습니다. 그래서
    // 기존 키(짝수) 옆의 홀수 값을 키 범위 전체에 걸쳐 고릅니다.
    ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
    for (int k = 0; k < 40; ++k) {
        const int64_t key = ScatteredKey(static_cast<int64_t>(k) * 14) + 1;
        auto ins = db->Execute("INSERT INTO t VALUES (?, ?);",
                               {Value{key}, Value{int32_t{2}}});
        ASSERT_TRUE(ins.IsOk()) << key << ": " << ins.Error();
    }
    const auto mid = ReadLeafShape(*db, "__pk_t_id");
    ASSERT_GT(mid.leaves, 1u) << "분할이 일어나지 않았습니다 — 테스트가 의미 없습니다";
    ASSERT_TRUE(db->Execute("ROLLBACK;").IsOk());

    const auto after = ReadLeafShape(*db, "__pk_t_id");
    EXPECT_EQ(after.entries, before.entries)
        << "되돌린 트리의 엔트리 수가 " << after.entries << "개입니다 — "
        << "분할로 비워 둔 구간이 복원되지 않았습니다";
    EXPECT_TRUE(after.ordered)
        << "되돌린 리프의 (키, RID) 순서가 깨졌습니다 — 비워 둔 자리에 "
        << "쓰레기 엔트리가 되살아났습니다";
    EXPECT_TRUE(after.chain_ok) << "되돌린 뒤 next_leaf 체인이 끊어졌습니다";

    // 개수와 느슨한 정렬만으로는 모자랍니다. 비워 둔 자리에 되살아나는
    // 쓰레기는 보통 **직전 엔트리의 복사본** 이어서, 개수는 그대로이고
    // is_sorted 도 통과합니다 — 대신 원래 키 하나가 사라집니다. 그래서
    // 키 목록을 그대로 맞춰 봅니다.
    std::vector<long long> expected;
    for (int64_t i = 0; i < 583; ++i) expected.push_back(ScatteredKey(i));
    std::sort(expected.begin(), expected.end());
    const std::vector<long long> actual = ReadLeafKeys(*db, "__pk_t_id");
    EXPECT_EQ(actual, expected)
        << "되돌린 인덱스의 키 목록이 트랜잭션 전과 다릅니다 — 비워 둔 "
        << "자리에 복사본이 되살아나고 원래 키가 사라졌습니다";

    // 읽기 경로로도 봅니다. 인덱스에 쓰레기가 남으면 개수가 어긋납니다.
    auto cnt = db->Execute("SELECT COUNT(*) FROM t;");
    ASSERT_TRUE(cnt.IsOk()) << cnt.Error();
    EXPECT_EQ(std::get<int64_t>(cnt.Value().rows[0][0]), 583);
    for (int64_t i = 0; i < 583; ++i) {
        auto one = db->Execute("SELECT v FROM t WHERE id = ?;", {Value{ScatteredKey(i)}});
        ASSERT_TRUE(one.IsOk()) << i << ": " << one.Error();
        ASSERT_EQ(one.Value().rows.size(), 1u) << "id=" << ScatteredKey(i) << " 를 잃었습니다";
    }
    db->Close();
}

TEST(CanonBTreeSplitWalTest, SplitWritesNoNodeTwiceInOneFrame) {
    // 분할 한 번이 로그에 쌓는 양을 봅니다.
    //
    // 예전에는 왼쪽 노드를 0 에서 다시 만들어 PageDelta 하나로 적었습니다.
    // 오른쪽으로 옮겨간 절반이 0 으로 덮이면서 구간이 페이지 전체로 벌어지고,
    // PageDelta 는 전·후를 둘 다 실으므로 프레임 하나가 16,379 B — 분할 한
    // 번에 노드 하나를 두 번 적는 셈이었습니다. 21,000행·흩어진 키 인덱스
    // 하나에서 이것만 전체 WAL 의 24.2% 였습니다.
    //
    // 지금은 셋으로 나눠 적습니다: 비우는 구간은 PageZeroFill(전 이미지만,
    // 후는 전부 0 이라는 뜻 — 명세 3.2), 머리말과 밀려난 엔트리 구간은 각각
    // 창을 좁힌 PageDelta. 그래서 **인덱스 페이지를 건드리는 어떤 프레임도
    // 노드 하나의 절반보다 많이 싣지 않습니다.**
    TempDb tmp("btree_split_wal");
    DbConfig cfg;
    cfg.sync_wal_on_commit = false;
    cfg.auto_checkpoint_wal_bytes = 0;  // 재는 동안 WAL 이 잘려 나가지 않게
    auto open = Database::Open(tmp.Path(), cfg);
    ASSERT_TRUE(open.IsOk()) << open.Error();
    auto db = std::move(open).Value();
    // 중복이 많은 보조 인덱스를 봅니다. 값이 97가지뿐이라 같은 키가 수십 개씩
    // 모이고, 새 엔트리는 (키, RID) 순서상 **그 묶음 안** 으로 들어갑니다 —
    // 즉 노드 중간입니다. 적재에서 분할 델타가 가장 굵게 쌓이는 모양입니다.
    ASSERT_TRUE(db->Execute(
        "CREATE TABLE t (id INT64 PRIMARY KEY, grp INT64 NOT NULL);").IsOk());
    ASSERT_TRUE(db->Execute("CREATE INDEX idx_t_grp ON t (grp);").IsOk());

    // 21,000행입니다. 더 적게 넣으면 분할이 몇 번 안 일어나고, 그 몇 번이
    // 모두 "새 키가 오른쪽 절반으로 가는" 쪽으로 쏠려서 왼쪽 노드의 엔트리가
    // 밀리는 경로를 지나지 않습니다 — 그러면 아래 "머리말과 엔트리를 묶지
    // 않는다" 검사가 아무것도 보지 못합니다. 벤치마크와 같은 크기이기도
    // 해서 숫자를 그대로 비교할 수 있습니다.
    ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
    for (int64_t i = 0; i < 21000; ++i) {
        auto ins = db->Execute("INSERT INTO t VALUES (?, ?);",
                               {Value{i}, Value{(i * 7919LL) % 97LL}});
        ASSERT_TRUE(ins.IsOk()) << i << ": " << ins.Error();
    }
    ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

    const auto sh = ReadLeafShape(*db, "idx_t_grp");
    ASSERT_GT(sh.leaves, 3u) << "리프 분할이 몇 번은 일어나야 합니다";
    ASSERT_TRUE(sh.ordered);

    // 인덱스 노드 페이지 번호를 모읍니다.
    auto bt_res = DatabaseInspector::InspectBTree(*db, "idx_t_grp");
    ASSERT_TRUE(bt_res.IsOk()) << bt_res.Error();
    std::unordered_map<uint32_t, bool> index_pages;
    for (const auto& nd : bt_res.Value().nodes) {
        index_pages[nd.page_id] = nd.is_leaf;
    }

    auto wr = DatabaseInspector::InspectWal(*db);
    ASSERT_TRUE(wr.IsOk()) << wr.Error();
    const auto& rep = wr.Value();
    ASSERT_TRUE(rep.header_valid);

    size_t zero_fill_frames = 0;
    size_t widest = 0;
    size_t index_bytes = 0;
    size_t structural_bytes = 0;
    std::string widest_what;
    for (const auto& f : rep.frames) {
        if (f.type_name == "PageZeroFill") {
            ++zero_fill_frames;
            EXPECT_EQ(f.payload_len, static_cast<uint32_t>(f.meta_len) + f.data_len)
                << "PageZeroFill 이 구간을 두 번 실었습니다 — 후 이미지는 "
                << "싣지 않는 것이 이 종류의 뜻입니다";
            EXPECT_EQ(f.new_hex_preview, "<zero-fill>");
            EXPECT_GT(static_cast<uint32_t>(f.data_len), 0u) << "아무 일도 하지 않는 PageZeroFill 입니다";
        }
        auto ip = index_pages.find(f.page_id);
        if (ip == index_pages.end()) continue;
        index_bytes += f.frame_bytes;
        // 리프에 적히는 PageDelta 는 분할에서만 나옵니다 — 꽉 차지 않은 리프에
        // 넣는 삽입은 논리 레코드(BTreeLeafInsert)로 갑니다. 그 분할 델타는
        // **머리말과 엔트리 구간을 한 프레임으로 묶지 않아야** 합니다.
        // 묶으면 머리말이 늘 바뀌는 탓에 구간이 0 부터 시작해, 사이에 끼는
        // 안 바뀐 엔트리까지 전·후 두 번 실립니다.
        if (ip->second && f.type_name == "PageDelta") {
            const bool header_only = (f.offset + f.data_len <= 24u);
            const bool entries_only = (f.offset >= 24u);
            EXPECT_TRUE(header_only || entries_only)
                << "리프 " << f.page_id << " 의 분할 PageDelta 가 ["
                << f.offset << ", " << (f.offset + f.data_len)
                << ") 를 한 번에 적습니다 — 머리말(0..24)과 엔트리 구간을 "
                << "묶었습니다";
        }
        // 분할이 쌓는 양만 따로 셉니다 — 엔트리 하나를 넣는 논리 레코드
        // (BTreeLeafInsert)는 분할과 상관없이 행마다 하나씩 붙습니다.
        if (f.type_name == "PageDelta" || f.type_name == "PageZeroFill" ||
            f.type_name == "PageInit") {
            structural_bytes += f.frame_bytes;
        }
        if (f.data_len > widest) {
            widest = f.data_len;
            widest_what = f.type_name;
        }
    }
    std::cout << "[split-wal] 리프 " << sh.leaves << "개, 인덱스 페이지 프레임 "
              << index_bytes << " B, 그중 분할 " << structural_bytes
              << " B, 리프 분할 한 번당 " << (structural_bytes / (sh.leaves - 1))
              << " B, 가장 넓은 구간 " << widest << " B (" << widest_what << ")\n";
    EXPECT_GT(zero_fill_frames, 0u)
        << "분할이 비운 구간을 PageZeroFill 로 적지 않았습니다";
    // 리프 분할 한 번이 쌓는 양. 예전에는 오른쪽 노드 PageInit 4,083 B 와
    // 왼쪽 노드 PageDelta 16,381 B 를 합쳐 20,464 B 였습니다. 지금은 비우는
    // 구간을 한 번만 싣고 PageDelta 창을 좁혀 8,400 B 쯤입니다.
    ASSERT_GT(sh.leaves, 1u);
    EXPECT_LE(structural_bytes / (sh.leaves - 1), 12000u)
        << "리프 분할 한 번이 " << (structural_bytes / (sh.leaves - 1))
        << " B 를 쌓습니다";
    // 프레임 하나가 가리키는 구간은 노드 하나의 **절반** 을 넘지 않습니다.
    // 분할은 엔트리를 반으로 가르고 홀수면 한쪽이 하나 더 받으므로, 한쪽이
    // 가질 수 있는 최대가 머리말 24 B + ceil((max_keys + 1) / 2) 개입니다.
    // 예전 분할 델타는 구간이 페이지 전체(8,182 B)로 벌어졌고, PageDelta 는
    // 전·후를 둘 다 실으므로 프레임 하나가 16,364 B 였습니다.
    const size_t esz = (kPageSize - 24u) / sh.max_keys;
    const size_t half_node = 24u + ((sh.max_keys + 2u) / 2u) * esz;
    EXPECT_LE(widest, half_node)
        << widest_what << " 가 " << widest << " B 구간을 가리킵니다 — "
        << "노드 하나의 절반(" << half_node << " B)을 넘습니다. 분할이 "
        << "노드를 통째로 적고 있습니다";
    db->Close();
}

// ---------------------------------------------------------------------------
// 찢긴 데이터 페이지 (torn write)
//
// 디스크는 512B·4KB 섹터 단위로만 원자적으로 쓰는데 CanonDB 의 페이지는 8KB
// 입니다. 그래서 페이지를 내려쓰는 중에 전원이 나가면 **앞 4KB 는 새 이미지,
// 뒤 4KB 는 옛 이미지** 인 페이지가 디스크에 남습니다. 체크포인트가 그 페이지를
// 내려쓰고 WAL 을 잘라낸 뒤라면 되돌릴 기록조차 없습니다.
//
// 기존 크래시 주입 하네스는 이 상황을 **만들 수 없습니다.**
// `WalManager::MaybeInjectFaultLocked` 이 `FlushLocked` 를 먼저 하고 `_Exit`
// 하므로 디스크의 WAL 은 언제나 프레임 경계에서 끝나는 깨끗한 접두사이고 데이터
// 페이지는 멀쩡합니다. 시나리오 5개 × 지점 15개가 모두 "얌전하게 죽은 경우"
// 한 가지를 돌고 있습니다. 그래서 이 테스트는 크래시를 쓰지 않고 바이트를
// 직접 되돌려 그 상황을 만듭니다.
//
// 전에는 이 자리에서 엔진이 **아무 말도 하지 않았습니다** — 파일이 열리고,
// `COUNT(*)` 도 맞고, 커밋된 `UPDATE` 가 300행 중 41행에서 되돌아간 채 조회됐습니다.
// 조용한 데이터 손상입니다. WAL 프레임 CRC 는 "내가 적어 둔 기록이 온전한가" 를
// 보증하지 "그 기록을 적용받는 페이지가 온전한가" 는 말해 주지 않으니, 그것만으로는
// 잡을 수가 없었습니다.
//
// 지금은 페이지 체크섬이 잡습니다(포맷 버전 3). `DiskManager::WritePage` 가
// 내려쓸 때 8KB 전체의 CRC-32 를 전에 쓰이지 않던 예약 4바이트에 찍고,
// `ReadPage` 가 읽을 때 검사합니다. 그래서 **조용한 오답이 분명한 실패로**
// 바뀝니다.
//
// 체크섬은 **고쳐 주지는 않습니다** — 알려 줄 뿐입니다. 찢긴 페이지에서 살아
// 남으려면 체크포인트 후 첫 수정 때 그 페이지의 전 이미지를 WAL 에 한 번 싣는
// 것(`PageImage`)이 필요하고, 그건 다음 단계입니다. 이 테스트가 보는 것은
// 딱 **탐지까지** 입니다.
namespace {

std::vector<uint8_t> TornReadPage(const std::filesystem::path& p, uint32_t page_id) {
    std::ifstream f(p, std::ios::binary);
    f.seekg(static_cast<std::streamoff>(page_id) * 8192);
    std::vector<uint8_t> buf(8192, 0);
    f.read(reinterpret_cast<char*>(buf.data()), 8192);
    return buf;
}

// 뒤 4KB 만 옛 이미지로 되돌립니다 = 앞 섹터만 새로 쓰이고 전원이 나간 꼴.
void TornWriteBackHalf(const std::filesystem::path& p, uint32_t page_id,
                       const std::vector<uint8_t>& old_image) {
    std::ofstream f(p, std::ios::binary | std::ios::in);
    f.seekp(static_cast<std::streamoff>(page_id) * 8192 + 4096);
    f.write(reinterpret_cast<const char*>(old_image.data() + 4096), 4096);
}

uint32_t TornFindFirstTupleDataPage(const std::filesystem::path& p) {
    const auto sz = std::filesystem::file_size(p);
    const uint32_t npages = static_cast<uint32_t>(sz / 8192);
    for (uint32_t i = 1; i < npages; ++i) {
        auto pg = TornReadPage(p, i);
        if (pg[0] == static_cast<uint8_t>(detail::PageType::TupleData)) return i;
    }
    return kInvalidPageId;
}

} // namespace

TEST(CanonTornPageTest, HalfWrittenDataPageFailsItsChecksum) {
    TempDb tmp("torn_page");
    constexpr int kRows = 300;

    // 1. 넣고 체크포인트 — 페이지가 .cdb 로 내려가고 WAL 이 잘립니다. 이제 이
    //    페이지를 고쳐 줄 기록은 로그에 남아 있지 않습니다.
    {
        auto opened = Database::Open(tmp.Path().string());
        ASSERT_TRUE(opened.IsOk()) << opened.Error();
        auto db = std::move(opened).Value();
        ASSERT_TRUE(db->Execute("CREATE TABLE t (id INT64 PRIMARY KEY, pad CHAR(64) NOT NULL)").IsOk());
        auto begun = db->BeginTransaction();
        ASSERT_TRUE(begun.IsOk());
        auto txn = std::move(begun).Value();
        for (int i = 1; i <= kRows; ++i) {
            const std::vector<Value> ps{int64_t{i}, std::string("AAAA-") + std::to_string(i)};
            ASSERT_TRUE(db->Execute(txn, "INSERT INTO t VALUES (?, ?)", ps).IsOk());
        }
        ASSERT_TRUE(txn.Commit().IsOk());
        ASSERT_TRUE(db->Checkpoint().IsOk());
        db->Close();
    }

    const uint32_t pid = TornFindFirstTupleDataPage(tmp.Path());
    ASSERT_NE(pid, kInvalidPageId) << "TupleData 페이지를 못 찾았습니다";
    const std::vector<uint8_t> old_image = TornReadPage(tmp.Path(), pid);

    // 2. 같은 페이지를 고치고 다시 체크포인트 — 디스크에는 새 이미지만 남습니다.
    {
        auto opened = Database::Open(tmp.Path().string());
        ASSERT_TRUE(opened.IsOk()) << opened.Error();
        auto db = std::move(opened).Value();
        const std::vector<Value> ps{std::string("BBBBBBBB")};
        ASSERT_TRUE(db->Execute("UPDATE t SET pad = ?", ps).IsOk());
        ASSERT_TRUE(db->Checkpoint().IsOk());
        db->Close();
    }

    // 실험이 성립하려면 뒤 4KB 가 실제로 달라져 있어야 합니다. 같으면 찢어도
    // 바뀌는 것이 없어 아무것도 재지 못합니다 — 상한만 걸어 둔 테스트가 장식이
    // 되는 것과 같은 자리입니다.
    const std::vector<uint8_t> new_image = TornReadPage(tmp.Path(), pid);
    ASSERT_FALSE(std::equal(old_image.begin() + 4096, old_image.end(), new_image.begin() + 4096))
        << "페이지 " << pid << " 의 뒤 4KB 가 그대로입니다";

    // 3. 찢습니다: 앞 4KB 는 새 이미지, 뒤 4KB 는 옛 이미지.
    TornWriteBackHalf(tmp.Path(), pid, old_image);

    // 4. 이제는 걸려야 합니다. 페이지를 읽는 순간 체크섬이 어긋나므로,
    //    Open 에서 걸리거나(복구·카탈로그 적재가 그 페이지를 읽으면) 늦어도
    //    그 페이지를 건드리는 첫 조회에서 걸립니다. 둘 중 어디서 걸리든
    //    **조용히 틀린 값을 돌려주지 않는다** 는 것이 요점입니다.
    std::string where, message;
    auto reopened = Database::Open(tmp.Path().string());
    if (reopened.IsError()) {
        where = "Open";
        message = reopened.Error();
    } else {
        auto db = std::move(reopened).Value();
        auto all = db->Execute("SELECT id, pad FROM t ORDER BY id");
        if (all.IsError()) {
            where = "조회";
            message = all.Error();
        } else {
            // 여기까지 왔다면 손상을 못 잡은 것입니다. 무엇이 보였는지 남겨야
            // 다음 사람이 재지 않고 짚을 수 있습니다.
            size_t stale = 0;
            for (const auto& r : all.Value().rows) {
                if (FormatValue(r[1]).rfind("AAAA", 0) == 0) ++stale;
            }
            ADD_FAILURE() << "찢긴 페이지 " << pid << " 를 아무것도 잡지 못했습니다. 행 "
                          << all.Value().rows.size() << "개 중 커밋 전 값으로 되살아난 것 "
                          << stale << "개 — 조용한 데이터 손상입니다";
            db->Close();
            return;
        }
    }

    std::cout << "[torn-page] 페이지 " << pid << " 를 반만 되돌리니 " << where
              << " 에서 걸렸습니다: " << message << "\n";
    EXPECT_NE(message.find("checksum"), std::string::npos)
        << "손상을 잡기는 했는데 체크섬 때문이 아닙니다. 다른 이유로 우연히 걸린 것이면 "
           "이 테스트는 체크섬을 지켜 주지 못합니다: "
        << message;
    EXPECT_NE(message.find(std::to_string(pid)), std::string::npos)
        << "어느 페이지가 깨졌는지 말해 주지 않습니다: " << message;
}

// 포맷 버전 2 로 만들어진 파일에는 체크섬이 없습니다. 거부하지 말고 그대로
// 열려야 합니다 — 예약 필드가 `0` 인 것을 "체크섬 불일치" 로 읽으면 멀쩡한
// 파일을 못 엽니다.
//
// 이 테스트가 있는 이유는 **실제로 그렇게 깨졌기 때문** 입니다. 처음에는
// `DiskManager` 에 `has_page_checksums_` 플래그를 뒀는데, 이동 생성자와 이동
// 대입이 멤버를 손으로 하나하나 옮기도록 쓰여 있어서 거기에 빠뜨렸습니다.
// `Open` 이 값으로 돌려주며 이동하는 순간 플래그가 기본값 `true` 로 돌아가
// 버전 2 파일을 전부 거부했습니다. 지금은 `header_.version` 에서 바로
// 구하므로 어긋날 자리가 없지만, 그걸 지켜 주는 것은 이 테스트입니다.
TEST(CanonPageChecksumTest, FormatVersionTwoFileOpensWithoutChecksums) {
    TempDb tmp("v2_compat");

    {
        auto opened = Database::Open(tmp.Path().string());
        ASSERT_TRUE(opened.IsOk()) << opened.Error();
        auto db = std::move(opened).Value();
        ASSERT_TRUE(db->Execute("CREATE TABLE t (id INT64 PRIMARY KEY, pad CHAR(32) NOT NULL)").IsOk());
        for (int i = 1; i <= 200; ++i) {
            const std::vector<Value> ps{int64_t{i}, std::string("row-") + std::to_string(i)};
            ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?)", ps).IsOk());
        }
        ASSERT_TRUE(db->Checkpoint().IsOk());
        db->Close();
    }

    // 체크섬이 없던 시절의 파일로 되돌립니다: 덮는 종류의 예약 자리를 `0` 으로
    // 지우고, 헤더 버전을 2 로 내린 뒤 헤더 CRC 를 다시 계산합니다.
    {
        std::vector<uint8_t> file;
        {
            std::ifstream f(tmp.Path(), std::ios::binary);
            file.assign(std::istreambuf_iterator<char>(f), std::istreambuf_iterator<char>());
        }
        ASSERT_EQ(file.size() % kPageSize, 0u);
        const size_t npages = file.size() / kPageSize;
        size_t cleared = 0;
        for (size_t pid = 1; pid < npages; ++pid) {
            uint8_t* page = file.data() + pid * kPageSize;
            const size_t off = detail::PageChecksumOffset(page[0], detail::FileHeaderPage::kFormatVersion);
            if (off == detail::kNoPageChecksum) continue;
            detail::PagePutU32LE(page + off, 0u);
            ++cleared;
        }
        ASSERT_GT(cleared, 0u) << "덮는 페이지가 없어서 실험이 성립하지 않습니다";

        detail::FileHeaderPage hdr{};
        detail::DeserializeFileHeader(file.data(), hdr);
        ASSERT_EQ(hdr.version, detail::FileHeaderPage::kFormatVersion)
            << "새로 만든 파일은 지금 포맷 버전이어야 합니다";
        hdr.version = 2;
        hdr.crc32 = detail::ComputeFileHeaderCrc(hdr);
        detail::SerializeFileHeader(hdr, file.data());

        std::ofstream f(tmp.Path(), std::ios::binary | std::ios::trunc);
        f.write(reinterpret_cast<const char*>(file.data()), static_cast<std::streamsize>(file.size()));
    }

    auto reopened = Database::Open(tmp.Path().string());
    ASSERT_TRUE(reopened.IsOk())
        << "버전 2 파일을 거부했습니다. 체크섬이 없는 파일은 그대로 열려야 합니다: "
        << reopened.Error();
    auto db = std::move(reopened).Value();
    auto cnt = db->Execute("SELECT COUNT(*) FROM t");
    ASSERT_TRUE(cnt.IsOk()) << cnt.Error();
    EXPECT_EQ(FormatValue(cnt.Value().rows[0][0]), "200");
    db->Close();
}

// ---------------------------------------------------------------------------
// 찢긴 페이지에서 **살아남기** (PageImage, WAL 버전 4)
//
// 위의 `CanonTornPageTest` 는 탐지까지만 봅니다 — 체크포인트가 끝나고 WAL 이
// 잘린 뒤의 손상이라, 그 페이지를 되돌릴 기록이 로그에 없습니다.
//
// 진짜 torn write 는 그 자리에서 나지 않습니다. **체크포인트가 더티 페이지를
// 내려쓰는 중** 에 나고, 그때 WAL 은 아직 그 구간을 들고 있습니다. 그래서
// 체크포인트 구간 안에서 그 페이지를 처음 고치기 직전에 8KB 전체 이미지를
// 한 장 싣어 두면(`PageImage`), redo 가 그 이미지를 통째로 덮어쓴 뒤 뒤따르는
// 좁은 레코드들을 그 위에 올려 **페이지를 고칩니다.**
//
// 이 테스트가 만드는 상태는 그 크래시의 디스크 모습 그대로입니다 —
// 데이터 파일은 체크포인트가 거의 다 내려쓴 뒤이고(한 페이지만 반쯤 쓰임),
// WAL 은 아직 잘리지 않았습니다. 크래시 주입 하네스로는 만들 수 없는
// 상태라(그쪽은 데이터 페이지가 늘 멀쩡합니다) 바이트를 직접 짭니다.
TEST(CanonPageImageTest, RecoveryRepairsATornPageFromItsLoggedImage) {
    TempDb tmp("torn_repair");
    constexpr int kRows = 300;

    // 1. 넣고 체크포인트. 여기까지가 "지난 구간" 입니다 — 페이지가 .cdb 에
    //    내려가고 WAL 이 잘립니다.
    {
        auto opened = Database::Open(tmp.Path().string());
        ASSERT_TRUE(opened.IsOk()) << opened.Error();
        auto db = std::move(opened).Value();
        ASSERT_TRUE(db->Execute("CREATE TABLE t (id INT64 PRIMARY KEY, pad CHAR(64) NOT NULL)").IsOk());
        auto begun = db->BeginTransaction();
        ASSERT_TRUE(begun.IsOk());
        auto txn = std::move(begun).Value();
        for (int i = 1; i <= kRows; ++i) {
            const std::vector<Value> ps{int64_t{i}, std::string("AAAA-") + std::to_string(i)};
            ASSERT_TRUE(db->Execute(txn, "INSERT INTO t VALUES (?, ?)", ps).IsOk());
        }
        ASSERT_TRUE(txn.Commit().IsOk());
        ASSERT_TRUE(db->Checkpoint().IsOk());
        db->Close();
    }

    const uint32_t pid = TornFindFirstTupleDataPage(tmp.Path());
    ASSERT_NE(pid, kInvalidPageId) << "TupleData 페이지를 못 찾았습니다";
    const std::vector<uint8_t> gen1 = TornReadPage(tmp.Path(), pid);

    // 2. 새 구간에서 커밋된 UPDATE 를 돌립니다. 이 구간의 WAL 바이트를
    //    **Close 전에** 떠 둡니다 — Close 가 더티 페이지를 내려쓴 뒤 WAL 을
    //    잘라 버리므로, 크래시 시점의 로그는 그 전에 받아 두어야 합니다.
    //    `sync_wal_on_commit` 이 기본값이라 커밋 시점에 이미 디스크까지
    //    내려가 있습니다.
    std::vector<uint8_t> wal_at_crash;
    {
        auto opened = Database::Open(tmp.Path().string());
        ASSERT_TRUE(opened.IsOk()) << opened.Error();
        auto db = std::move(opened).Value();
        const std::vector<Value> ps{std::string("BBBBBBBB")};
        ASSERT_TRUE(db->Execute("UPDATE t SET pad = ?", ps).IsOk());

        std::ifstream wf(tmp.WalPath(), std::ios::binary);
        ASSERT_TRUE(wf.good()) << "WAL 파일을 열 수 없습니다";
        wal_at_crash.assign(std::istreambuf_iterator<char>(wf), std::istreambuf_iterator<char>());

        db->Close();
    }

    // 이 구간의 WAL 에 그 페이지의 통째 이미지가 실려 있어야 합니다. 없으면
    // 복구가 고칠 바탕이 없고, 이 테스트는 아무것도 재지 못합니다.
    // 뜬 바이트를 따로 읽혀 봅니다. 지금 WAL 파일 자체는 Close 가 비웠으므로
    // 그걸 보면 안 됩니다.
    {
        const std::filesystem::path probe =
            tmp.WalPath().string() + ".probe";
        {
            std::ofstream pf(probe, std::ios::binary | std::ios::trunc);
            pf.write(reinterpret_cast<const char*>(wal_at_crash.data()),
                     static_cast<std::streamsize>(wal_at_crash.size()));
        }
        auto replay = detail::WalManager::ReadAndRecover(probe);
        ASSERT_TRUE(replay.IsOk()) << replay.Error();
        size_t images = 0;
        bool image_for_pid = false;
        for (const auto& r : replay.Value().records) {
            if (r.type != detail::WalRecordType::PageImage) continue;
            ++images;
            if (r.page_id == pid) image_for_pid = true;
        }
        std::cout << "[page-image] 이 구간 WAL 의 PageImage 레코드 " << images
                  << "개, 페이지 " << pid << " 의 이미지 "
                  << (image_for_pid ? "있음" : "없음") << "\n";
        ASSERT_TRUE(image_for_pid)
            << "페이지 " << pid << " 의 통째 이미지가 이 구간 WAL 에 없습니다. "
               "복구가 고칠 바탕이 없으니 이 테스트는 아무것도 재지 못합니다";
        std::error_code ec;
        std::filesystem::remove(probe, ec);
    }

    const std::vector<uint8_t> gen2 = TornReadPage(tmp.Path(), pid);
    ASSERT_FALSE(std::equal(gen1.begin() + 4096, gen1.end(), gen2.begin() + 4096))
        << "페이지 " << pid << " 의 뒤 4KB 가 그대로입니다 — 찢어도 바뀌는 것이 없습니다";

    // 3. 크래시 시점의 디스크를 짭니다: 체크포인트가 페이지들을 내려쓰다가
    //    이 페이지의 앞 섹터만 쓰고 전원이 나간 꼴(앞 4KB 는 새 이미지, 뒤
    //    4KB 는 옛 이미지), 그리고 아직 잘리지 않은 WAL.
    TornWriteBackHalf(tmp.Path(), pid, gen1);
    {
        std::ofstream wf(tmp.WalPath(), std::ios::binary | std::ios::trunc);
        wf.write(reinterpret_cast<const char*>(wal_at_crash.data()),
                 static_cast<std::streamsize>(wal_at_crash.size()));
    }

    // 짠 것이 정말 찢겨 있는지 확인합니다 — 체크섬에서 걸리는 상태여야
    // "복구가 고쳤다" 가 뜻을 가집니다.
    {
        const std::vector<uint8_t> torn = TornReadPage(tmp.Path(), pid);
        const size_t coff = detail::PageChecksumOffset(torn[0], detail::FileHeaderPage::kFormatVersion);
        ASSERT_NE(coff, detail::kNoPageChecksum);
        std::vector<uint8_t> probe(torn);
        detail::PagePutU32LE(probe.data() + coff, 0u);
        ASSERT_NE(detail::PageGetU32LE(torn.data() + coff),
                  detail::ComputePageChecksum(probe.data(), coff))
            << "짜 놓은 페이지가 체크섬을 통과합니다 — 찢긴 상태가 아닙니다";
    }

    // 4. 열면 복구가 돌고, 그 안에서 PageImage 가 이 페이지를 통째로 되돌린
    //    뒤 좁은 레코드들이 그 위에 올라갑니다. 커밋된 UPDATE 가 전부
    //    살아 있어야 합니다.
    auto reopened = Database::Open(tmp.Path().string());
    ASSERT_TRUE(reopened.IsOk())
        << "찢긴 페이지를 복구가 고치지 못했습니다: " << reopened.Error();
    auto db = std::move(reopened).Value();

    auto all = db->Execute("SELECT id, pad FROM t ORDER BY id");
    ASSERT_TRUE(all.IsOk()) << all.Error();
    EXPECT_EQ(all.Value().rows.size(), static_cast<size_t>(kRows));
    size_t stale = 0;
    for (const auto& r : all.Value().rows) {
        if (FormatValue(r[1]).rfind("AAAA", 0) == 0) ++stale;
    }
    EXPECT_EQ(stale, 0u)
        << "커밋된 UPDATE 가 " << stale << "행에서 되돌아갔습니다 — 복구가 이미지를 "
           "올린 뒤 좁은 레코드를 다시 적용하지 않은 것입니다";

    // 인덱스 쪽도 같이 봅니다. 힙만 고치고 인덱스가 어긋나면 순차 스캔과
    // 인덱스 스캔의 행 수가 갈립니다 — 전에 독립 검증기가 잡아낸 모양입니다.
    auto one = db->Execute("SELECT pad FROM t WHERE id = 7");
    ASSERT_TRUE(one.IsOk()) << one.Error();
    ASSERT_EQ(one.Value().rows.size(), 1u);
    EXPECT_EQ(FormatValue(one.Value().rows[0][0]), "BBBBBBBB");

    // 고친 뒤의 페이지는 체크섬도 다시 맞아야 합니다. 복구가 WritePage 로
    // 내려쓰므로 거기서 다시 찍힙니다.
    ASSERT_TRUE(db->Checkpoint().IsOk());
    db->Close();
    {
        const std::vector<uint8_t> fixed = TornReadPage(tmp.Path(), pid);
        const size_t coff = detail::PageChecksumOffset(fixed[0], detail::FileHeaderPage::kFormatVersion);
        ASSERT_NE(coff, detail::kNoPageChecksum);
        std::vector<uint8_t> probe(fixed);
        detail::PagePutU32LE(probe.data() + coff, 0u);
        EXPECT_EQ(detail::PageGetU32LE(fixed.data() + coff),
                  detail::ComputePageChecksum(probe.data(), coff))
            << "고쳐 놓은 페이지의 체크섬이 안 맞습니다";
    }
}

// ---------------------------------------------------------------------------
// 행수 어림값 — 쓰지도 않을 값을 위해 힙을 훑지 않는다
//
// `EstimateCandidateRows` 는 맨 윗줄에서 `EstimateTableRows()` 를 무조건 불렀고,
// 그 함수는 `stats.valid`(`VACUUM` 만 켭니다)가 꺼져 있으면 힙 페이지 체인을
// 끝까지 훑습니다. 유일 인덱스 포인트 조회는 답이 늘 1 이라 그 값을 쓰지도
// 않습니다 — 가장 흔한 질의 모양이 표 크기에 비례하는 일을 하고 버린 셈입니다.
// 버퍼 고정 횟수(hits + misses)는 흔들리지 않는 숫자라 이걸로 잽니다.
// ---------------------------------------------------------------------------

TEST(CanonRowEstimateTest, UniquePointLookupDoesNotWalkTheHeapChain) {
    TempDb tmp("estwalk");
    auto res = Database::Open(tmp.Path());
    ASSERT_TRUE(res.IsOk()) << res.Error();
    auto db = std::move(res).Value();

    ASSERT_TRUE(db->Execute(
        "CREATE TABLE t (id INT64 NOT NULL PRIMARY KEY, pad CHAR(120) NOT NULL);").IsOk());

    // 힙 체인이 확실히 여러 페이지에 걸치도록 넉넉히 넣습니다.
    const std::string pad(120, 'x');
    for (int i = 0; i < 2000; ++i) {
        auto ins = db->Execute("INSERT INTO t VALUES (?, ?);",
                               {Value{static_cast<int64_t>(i)}, Value{pad}});
        ASSERT_TRUE(ins.IsOk()) << ins.Error();
    }
    // `VACUUM` 은 부르지 않습니다 — 불러 버리면 `stats.valid` 가 켜져서 애초에
    // 훑지 않게 되고, 이 테스트가 재려는 자리가 사라집니다.

    // 체인 길이를 세 둡니다. 어림값이 헛돌면 포인트 조회의 고정 횟수가 이 수에
    // 비례해 늘어납니다.
    auto pages = DatabaseInspector::InspectPages(*db);
    ASSERT_TRUE(pages.IsOk()) << pages.Error();
    size_t tuple_pages = 0;
    for (const auto& p : pages.Value()) {
        if (p.page_type_name == "TupleData") ++tuple_pages;
    }
    ASSERT_GE(tuple_pages, 20u) << "힙이 한 페이지에 다 들어가면 이 테스트는 아무것도 재지 않습니다";

    // 첫 조회로 B+Tree 경로를 버퍼에 올려 둡니다(그 비용은 재려는 대상이 아닙니다).
    ASSERT_TRUE(db->Execute("SELECT pad FROM t WHERE id = 1234;").IsOk());

    const uint64_t before = db->Stats().buffer_hits + db->Stats().buffer_misses;
    auto one = db->Execute("SELECT pad FROM t WHERE id = 1234;");
    ASSERT_TRUE(one.IsOk()) << one.Error();
    ASSERT_EQ(one.Value().rows.size(), 1u);
    const uint64_t after = db->Stats().buffer_hits + db->Stats().buffer_misses;
    const uint64_t fetched = after - before;

    // 유일 포인트 조회가 만져야 하는 페이지는 트리 높이 + 힙 한 장 정도입니다.
    // 체인을 훑던 코드에서는 여기에 tuple_pages 가 그대로 더해집니다.
    EXPECT_LT(fetched, 12u)
        << "포인트 조회가 페이지를 " << fetched << "번 고정했습니다 (힙 페이지 "
        << tuple_pages << "장) — 쓰지 않는 행수 어림값 때문에 체인을 훑고 있습니다";
    EXPECT_LT(fetched, tuple_pages)
        << "고정 횟수가 힙 페이지 수만큼 됩니다 — 체인 훑기가 살아 있습니다";

    // 어림값 자체는 여전히 1 로 나와야 합니다(지연 계산이 값을 바꾸면 안 됩니다).
    auto ex = db->Execute("EXPLAIN SELECT pad FROM t WHERE id = 1234;");
    ASSERT_TRUE(ex.IsOk()) << ex.Error();
    std::string plan;
    for (const auto& r : ex.Value().rows) plan += FormatValue(r[0]) + "\n";
    EXPECT_NE(plan.find("est_rows=1)"), std::string::npos) << plan;
}

// 모양 점수가 같을 때 예전에는 카탈로그 등록 순서가 인덱스를 골랐습니다.
// 어림값은 고른 **뒤에** 계산했으므로 선택에 끼어들 수 없었습니다.
TEST(CanonRowEstimateTest, TieBetweenSameShapeIndexesGoesToTheSelectiveOne) {
    TempDb tmp("esttie");
    auto res = Database::Open(tmp.Path());
    ASSERT_TRUE(res.IsOk()) << res.Error();
    auto db = std::move(res).Value();

    ASSERT_TRUE(db->Execute(
        "CREATE TABLE t (id INT64 NOT NULL PRIMARY KEY, x INT64 NOT NULL);").IsOk());
    for (int i = 0; i < 400; ++i) {
        auto ins = db->Execute("INSERT INTO t VALUES (?, ?);",
                               {Value{static_cast<int64_t>(i)}, Value{static_cast<int64_t>(i)}});
        ASSERT_TRUE(ins.IsOk()) << ins.Error();
    }

    // 같은 열에 비유일 인덱스를 **먼저**, 유일 인덱스를 나중에 만듭니다.
    // `x = ?` 에 대해 두 후보의 모양 점수는 똑같이 10100 입니다.
    ASSERT_TRUE(db->Execute("CREATE INDEX idx_x_dup ON t (x);").IsOk());
    auto uq = db->Execute("CREATE UNIQUE INDEX uq_x ON t (x);");
    ASSERT_TRUE(uq.IsOk()) << uq.Error();

    auto ex = db->Execute("EXPLAIN SELECT id FROM t WHERE x = ?;",
                          {Value{static_cast<int64_t>(17)}});
    ASSERT_TRUE(ex.IsOk()) << ex.Error();
    std::string plan;
    for (const auto& r : ex.Value().rows) plan += FormatValue(r[0]) + "\n";

    EXPECT_NE(plan.find("index=uq_x"), std::string::npos)
        << "동점을 등록 순서로 끊어 비유일 인덱스를 골랐습니다:\n" << plan;
    EXPECT_NE(plan.find("est_rows=1)"), std::string::npos) << plan;

    // 고른 인덱스로도 답은 같아야 합니다.
    auto one = db->Execute("SELECT id FROM t WHERE x = ?;", {Value{static_cast<int64_t>(17)}});
    ASSERT_TRUE(one.IsOk()) << one.Error();
    ASSERT_EQ(one.Value().rows.size(), 1u);
    EXPECT_EQ(FormatValue(one.Value().rows[0][0]), "17");
}


// 범위·비유일 후보는 표의 행수를 **진짜로 물어야** 하므로 훑기를 없앨 수 없고,
// 대신 같은 값을 두 번 세지 않게 캐시했습니다. 200행 범위 스캔 한 번이 페이지를
// 242회 고정했고 그중 39회(힙 페이지 수만큼)가 이 훑기였습니다 -> 203회.
//
// 절대 횟수로 걸면 무관한 변경에 깨지므로, **캐시가 살아 있는지와 무효화가
// 되는지** 를 함께 봅니다: 연달아 같은 질의를 돌리면 훑지 않고, 행 수를 바꾸는
// 문장이 지나간 직후 한 번만 다시 훑습니다. 캐시가 없으면 매번 훑으므로 그
// "다시 훑은 만큼" 의 차이가 0 이 되어 아래 검사가 실패합니다.
TEST(CanonRowEstimateTest, RangeScanCountsTheHeapChainOnceUntilRowsChange) {
    TempDb tmp("estcache");
    auto res = Database::Open(tmp.Path());
    ASSERT_TRUE(res.IsOk()) << res.Error();
    auto db = std::move(res).Value();

    ASSERT_TRUE(db->Execute(
        "CREATE TABLE t (id INT64 NOT NULL PRIMARY KEY, pad CHAR(120) NOT NULL);").IsOk());
    const std::string pad(120, 'x');
    for (int i = 0; i < 2000; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                {Value{static_cast<int64_t>(i)}, Value{pad}}).IsOk());
    }

    auto pages = DatabaseInspector::InspectPages(*db);
    ASSERT_TRUE(pages.IsOk()) << pages.Error();
    uint64_t tuple_pages = 0;
    for (const auto& pg : pages.Value()) {
        if (pg.page_type_name == "TupleData") ++tuple_pages;
    }
    ASSERT_GE(tuple_pages, 20u) << "힙이 한 페이지에 다 들어가면 이 테스트는 아무것도 재지 않습니다";

    const char* kRange = "SELECT pad FROM t WHERE id BETWEEN 100 AND 299;";
    auto pins_of = [&](const char* sql) -> uint64_t {
        const uint64_t before = db->Stats().buffer_hits + db->Stats().buffer_misses;
        auto r = db->Execute(sql);
        EXPECT_TRUE(r.IsOk()) << r.Error();
        return db->Stats().buffer_hits + db->Stats().buffer_misses - before;
    };

    (void)pins_of(kRange);                 // 트리 경로를 버퍼에 올려 둡니다
    const uint64_t p2 = pins_of(kRange);
    const uint64_t p3 = pins_of(kRange);
    EXPECT_LE(p3, p2 + 2) << "연달아 돈 같은 질의가 " << p3 << " vs " << p2
                          << " 회 고정했습니다 — 어림값을 매번 다시 세고 있습니다";

    // 행 수를 바꾸는 문장. 결과 구간(100..299) 밖이라 스캔 자체의 일은 그대로입니다.
    ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                            {Value{int64_t{900000}}, Value{pad}}).IsOk());

    const uint64_t p4 = pins_of(kRange);
    EXPECT_GE(p4, p2 + tuple_pages - 2)
        << "무효화 직후 질의가 " << p4 << "회 고정했습니다 (캐시 적중 때 " << p2
        << "회, 힙 페이지 " << tuple_pages << "장) — 둘 중 하나입니다: 캐시가 "
           "아예 안 걸려 매번 훑고 있거나, 걸렸는데 무효화가 안 되고 있습니다";

    const uint64_t p5 = pins_of(kRange);
    EXPECT_LE(p5, p2 + 2) << "무효화 뒤 한 번 센 다음 다시 캐시에 걸려야 합니다 (" << p5
                          << " vs " << p2 << ")";
}

// ---------------------------------------------------------------------------
// ANALYZE — 통계를 켜는 길이 VACUUM 하나뿐이던 것
//
// `stats.valid` 는 `VACUUM` 만 켰습니다. 그래서 통계를 얻으려면 죽은 버전을
// 걷어내고 WAL 을 자르고 파일을 줄이는 **쓰기 작업** 을 같이 해야 했고,
// 트랜잭션 안에서는 아예 쓸 수 없었습니다.
//
// 재는 자리는 어림값이 **무엇을 세는가** 입니다. 통계가 없으면 힙 체인을 훑어
// `alive_count` 를 더하는데 그것은 살아 있는 **버전** 수입니다 — MVCC `UPDATE`
// 가 옛 버전을 남기므로, 100행을 두 번 갱신하면 300 이 나옵니다. `ANALYZE` 는
// `ScanVisible` 로 **보이는 행** 을 세므로 100 이 나옵니다.
// ---------------------------------------------------------------------------

namespace {

std::string PlanTextOf(Database& db, const std::string& sql) {
    auto ex = db.Execute("EXPLAIN " + sql);
    if (ex.IsError()) return "<EXPLAIN ERROR: " + ex.Error() + ">";
    std::string out;
    for (const auto& r : ex.Value().rows) {
        for (const auto& v : r) out += FormatValue(v);
        out += "\n";
    }
    return out;
}

} // namespace

TEST(CanonAnalyzeTest, TurnsTheRowEstimateFromVersionCountIntoRowCount) {
    TempDb tmp("analyze");
    auto res = Database::Open(tmp.Path());
    ASSERT_TRUE(res.IsOk()) << res.Error();
    auto db = std::move(res).Value();

    ASSERT_TRUE(db->Execute(
        "CREATE TABLE t (id INT64 NOT NULL PRIMARY KEY, grp INT64 NOT NULL, pad CHAR(32) NOT NULL);").IsOk());
    for (int i = 0; i < 100; ++i) {
        auto ins = db->Execute("INSERT INTO t VALUES (?, ?, ?);",
                               {Value{static_cast<int64_t>(i)},
                                Value{static_cast<int64_t>(i % 5)},
                                Value{std::string("aaaa")}});
        ASSERT_TRUE(ins.IsOk()) << ins.Error();
    }
    // 전체 UPDATE 두 번 — 옛 버전이 힙에 남습니다. VACUUM 은 부르지 않습니다.
    ASSERT_TRUE(db->Execute("UPDATE t SET pad = 'bbbb';").IsOk());
    ASSERT_TRUE(db->Execute("UPDATE t SET pad = 'cccc';").IsOk());

    // 통계가 없을 때: 어림값은 **버전** 수입니다.
    const std::string before = PlanTextOf(*db, "SELECT pad FROM t");
    EXPECT_NE(before.find("est_rows=300"), std::string::npos)
        << "통계 없이 훑은 값이 버전 수(300)여야 합니다:\n" << before;

    auto an = db->Execute("ANALYZE;");
    ASSERT_TRUE(an.IsOk()) << an.Error();
    EXPECT_NE(an.Value().message.find("Analyzed"), std::string::npos) << an.Value().message;

    // ANALYZE 뒤: 보이는 행 수입니다.
    const std::string after = PlanTextOf(*db, "SELECT pad FROM t");
    EXPECT_NE(after.find("est_rows=100"), std::string::npos)
        << "ANALYZE 뒤에는 보이는 행 수(100)여야 합니다:\n" << after;

    // 그리고 실제 행 수와도 맞아야 합니다.
    auto cnt = db->Execute("SELECT COUNT(*) FROM t;");
    ASSERT_TRUE(cnt.IsOk()) << cnt.Error();
    EXPECT_EQ(FormatValue(cnt.Value().rows[0][0]), "100");
}

// 비유일 인덱스 포인트 조회의 어림값은 통계가 있으면 `entry_count / ndv` 로,
// 없으면 `표크기 / 10` 이라는 고정 추측으로 떨어집니다. grp 는 100행에 5값이라
// 참값이 20 이고, 통계 없이는 300/10 = 30 이 나옵니다.
TEST(CanonAnalyzeTest, GivesNonUniquePointLookupsRealNdvInsteadOfAGuess) {
    TempDb tmp("analyzendv");
    auto res = Database::Open(tmp.Path());
    ASSERT_TRUE(res.IsOk()) << res.Error();
    auto db = std::move(res).Value();

    ASSERT_TRUE(db->Execute(
        "CREATE TABLE t (id INT64 NOT NULL PRIMARY KEY, grp INT64 NOT NULL);").IsOk());
    for (int i = 0; i < 100; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?);",
                                {Value{static_cast<int64_t>(i)},
                                 Value{static_cast<int64_t>(i % 5)}}).IsOk());
    }
    ASSERT_TRUE(db->Execute("CREATE INDEX idx_grp ON t (grp);").IsOk());

    const std::string before = PlanTextOf(*db, "SELECT id FROM t WHERE grp = 3");
    EXPECT_NE(before.find("est_rows=10"), std::string::npos)
        << "통계 없이는 표크기/10 이라는 고정 추측이어야 합니다:\n" << before;

    ASSERT_TRUE(db->Execute("ANALYZE t;").IsOk());

    const std::string after = PlanTextOf(*db, "SELECT id FROM t WHERE grp = 3");
    EXPECT_NE(after.find("est_rows=20"), std::string::npos)
        << "ANALYZE 뒤에는 entry_count/ndv = 100/5 = 20 이어야 합니다:\n" << after;

    // 참값과 맞는지도 봅니다.
    auto r = db->Execute("SELECT COUNT(*) FROM t WHERE grp = 3;");
    ASSERT_TRUE(r.IsOk()) << r.Error();
    EXPECT_EQ(FormatValue(r.Value().rows[0][0]), "20");
}

// `VACUUM` 과 달리 트랜잭션 안에서도 돌아야 합니다. 데이타 페이지는
// 전혀 쓰지 않고, 쓰는 것은 카탈로그 한 군데뿐이며 그리조차 받은 문장의
// 트랜잭션에서 나가기 때문에 다른 DDL 과 같은 규칙을 따릅니다.
TEST(CanonAnalyzeTest, RunsInsideATransactionUnlikeVacuum) {
    TempDb tmp("analyzetxn");
    auto res = Database::Open(tmp.Path());
    ASSERT_TRUE(res.IsOk()) << res.Error();
    auto db = std::move(res).Value();

    ASSERT_TRUE(db->Execute("CREATE TABLE t (id INT64 NOT NULL PRIMARY KEY);").IsOk());
    for (int i = 0; i < 10; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?);",
                                {Value{static_cast<int64_t>(i)}}).IsOk());
    }

    ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
    auto vac = db->Execute("VACUUM;");
    EXPECT_TRUE(vac.IsError()) << "VACUUM 은 트랜잭션 안에서 거부되어야 합니다";
    auto an = db->Execute("ANALYZE;");
    EXPECT_TRUE(an.IsOk()) << "ANALYZE 는 트랜잭션 안에서도 돌아야 합니다: "
                           << an.Error();
    ASSERT_TRUE(db->Execute("COMMIT;").IsOk());

    // 없는 표를 지목하면 분명히 거부해야 합니다.
    auto bad = db->Execute("ANALYZE nosuchtable;");
    EXPECT_TRUE(bad.IsError());
    EXPECT_EQ(bad.Code(), ErrorCode::NotFound);
}

// 통계는 파일에 남아야 합니다. 메모리에만 두면 닫는 순간 사라져서, 다시 연
// 뒤의 첫 질의는 매번 통계 없는 계획으로 되돌아갑니다. 명세 2.2 의 `TSTA` ·
// `ISTA` 구역이 그것을 막습니다.
TEST(CanonAnalyzeTest, StatsSurviveCloseAndReopen) {
    TempDb tmp("analyzepersist");

    {
        auto res = Database::Open(tmp.Path());
        ASSERT_TRUE(res.IsOk()) << res.Error();
        auto db = std::move(res).Value();

        ASSERT_TRUE(db->Execute(
            "CREATE TABLE t (id INT64 NOT NULL PRIMARY KEY, grp INT64 NOT NULL, pad CHAR(32) NOT NULL);")
                        .IsOk());
        for (int i = 0; i < 100; ++i) {
            ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?, ?, ?);",
                                    {Value{static_cast<int64_t>(i)},
                                     Value{static_cast<int64_t>(i % 5)},
                                     Value{std::string("aaaa")}})
                            .IsOk());
        }
        ASSERT_TRUE(db->Execute("CREATE INDEX idx_grp ON t (grp);").IsOk());
        // 옛 버전을 힙에 남겨 둡니다 — 통계가 사라지면 어림값이 300 으로
        // 되돌아가므로, 사라졌는지 안 사라졌는지가 눈에 보입니다.
        ASSERT_TRUE(db->Execute("UPDATE t SET pad = 'bbbb';").IsOk());
        ASSERT_TRUE(db->Execute("UPDATE t SET pad = 'cccc';").IsOk());

        ASSERT_TRUE(db->Execute("ANALYZE;").IsOk());
        const std::string before = PlanTextOf(*db, "SELECT pad FROM t");
        ASSERT_NE(before.find("est_rows=100"), std::string::npos) << before;
        db->Close();
    }

    // 다시 엽니다. ANALYZE 를 **또 부르지 않습니다**.
    auto res2 = Database::Open(tmp.Path());
    ASSERT_TRUE(res2.IsOk()) << res2.Error();
    auto db2 = std::move(res2).Value();

    const std::string after = PlanTextOf(*db2, "SELECT pad FROM t");
    EXPECT_NE(after.find("est_rows=100"), std::string::npos)
        << "다시 연 뒤에도 표 통계가 살아 있어야 합니다 (없으면 버전 수 300 으로 돌아갑니다):\n"
        << after;

    const std::string idx_plan = PlanTextOf(*db2, "SELECT id FROM t WHERE grp = 3");
    EXPECT_NE(idx_plan.find("est_rows=20"), std::string::npos)
        << "다시 연 뒤에도 인덱스 통계(entry_count/ndv = 100/5)가 살아 있어야 합니다:\n"
        << idx_plan;
}


// 통계를 켜 둔 뒤 행이 들고 나면 `row_count` 가 따라 움직입니다. 그런데
// `ROLLBACK` 은 미커밋 DDL 을 되돌리려고 카탈로그를 디스크에서 다시 읽고,
// 그때 **마지막 저장 이후의 증감이 통째로 날아갔습니다.** 15행인 표가
// est_rows=10 으로 내려앉습니다 — 되돌린 트랜잭션이 건드리지도 않은 값입니다.
TEST(CanonStatsDriftTest, RollbackKeepsTheRowCountItDidNotTouch) {
    TempDb tmp("statsrollback");
    auto res = Database::Open(tmp.Path());
    ASSERT_TRUE(res.IsOk()) << res.Error();
    auto db = std::move(res).Value();

    ASSERT_TRUE(db->Execute("CREATE TABLE t (id INT64 NOT NULL PRIMARY KEY);").IsOk());
    for (int i = 1; i <= 10; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?);", {Value{static_cast<int64_t>(i)}}).IsOk());
    }
    // ANALYZE 가 통계를 켜고 그 값을 파일에 적습니다 (row_count = 10).
    ASSERT_TRUE(db->Execute("ANALYZE;").IsOk());

    // 커밋된 INSERT 다섯 건은 `row_count` 를 따라 올립니다. 아직 파일에는
    // 안 나갔습니다 — 카탈로그를 저장할 이유가 없었으니까요.
    for (int i = 11; i <= 15; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?);", {Value{static_cast<int64_t>(i)}}).IsOk());
    }
    ASSERT_NE(PlanTextOf(*db, "SELECT id FROM t").find("est_rows=15"), std::string::npos)
        << PlanTextOf(*db, "SELECT id FROM t");

    // 상관없는 트랜잭션 하나를 되돌립니다.
    ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
    ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (99);").IsOk());
    ASSERT_TRUE(db->Execute("ROLLBACK;").IsOk());

    auto cnt = db->Execute("SELECT COUNT(*) FROM t;");
    ASSERT_TRUE(cnt.IsOk()) << cnt.Error();
    ASSERT_EQ(FormatValue(cnt.Value().rows[0][0]), "15");

    const std::string plan = PlanTextOf(*db, "SELECT id FROM t");
    EXPECT_NE(plan.find("est_rows=15"), std::string::npos)
        << "ROLLBACK 이 되돌리지도 않은 다섯 행의 통계를 버렸습니다:\n" << plan;
}

// 위의 반대 방향 보험입니다. 되돌린 트랜잭션이 올린 몫은 **남으면 안 됩니다.**
// 이 줄이 없으면 "되돌릴 때 카탈로그를 다시 읽지 않는다" 로 위를 통과시킬 수
// 있는데, 그러면 미커밋 삽입이 통계에 영원히 남습니다.
TEST(CanonStatsDriftTest, ARolledBackInsertDoesNotInflateTheRowCount) {
    TempDb tmp("statsrollbackup");
    auto res = Database::Open(tmp.Path());
    ASSERT_TRUE(res.IsOk()) << res.Error();
    auto db = std::move(res).Value();

    ASSERT_TRUE(db->Execute("CREATE TABLE t (id INT64 NOT NULL PRIMARY KEY);").IsOk());
    for (int i = 1; i <= 10; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?);", {Value{static_cast<int64_t>(i)}}).IsOk());
    }
    ASSERT_TRUE(db->Execute("ANALYZE;").IsOk());

    ASSERT_TRUE(db->Execute("BEGIN;").IsOk());
    for (int i = 11; i <= 40; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?);", {Value{static_cast<int64_t>(i)}}).IsOk());
    }
    ASSERT_TRUE(db->Execute("ROLLBACK;").IsOk());

    auto cnt = db->Execute("SELECT COUNT(*) FROM t;");
    ASSERT_TRUE(cnt.IsOk()) << cnt.Error();
    ASSERT_EQ(FormatValue(cnt.Value().rows[0][0]), "10");

    const std::string plan = PlanTextOf(*db, "SELECT id FROM t");
    EXPECT_NE(plan.find("est_rows=10"), std::string::npos)
        << "되돌린 삽입 30건이 통계에 남았습니다:\n" << plan;
}

// 같은 자리를 **실패한 문장** 도 지납니다 — 실패하면 그 문장의 트랜잭션을
// 되돌리고 카탈로그를 다시 읽기 때문입니다. 제약 위반 한 번으로 통계가
// 마지막 저장 시점으로 끌려가면 안 됩니다.
TEST(CanonStatsDriftTest, AFailedStatementKeepsTheRowCount) {
    TempDb tmp("statsfailstmt");
    auto res = Database::Open(tmp.Path());
    ASSERT_TRUE(res.IsOk()) << res.Error();
    auto db = std::move(res).Value();

    ASSERT_TRUE(db->Execute("CREATE TABLE t (id INT64 NOT NULL PRIMARY KEY);").IsOk());
    for (int i = 1; i <= 10; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?);", {Value{static_cast<int64_t>(i)}}).IsOk());
    }
    ASSERT_TRUE(db->Execute("ANALYZE;").IsOk());
    for (int i = 11; i <= 15; ++i) {
        ASSERT_TRUE(db->Execute("INSERT INTO t VALUES (?);", {Value{static_cast<int64_t>(i)}}).IsOk());
    }

    // 이미 있는 키 — 거부되어야 합니다.
    auto dup = db->Execute("INSERT INTO t VALUES (3);");
    ASSERT_TRUE(dup.IsError());

    auto cnt = db->Execute("SELECT COUNT(*) FROM t;");
    ASSERT_TRUE(cnt.IsOk()) << cnt.Error();
    ASSERT_EQ(FormatValue(cnt.Value().rows[0][0]), "15");

    const std::string plan = PlanTextOf(*db, "SELECT id FROM t");
    EXPECT_NE(plan.find("est_rows=15"), std::string::npos)
        << "실패한 문장 하나가 통계를 마지막 저장 시점으로 끌어내렸습니다:\n" << plan;
}


// 프리페치 묶기를 다시 쓴 자리를 거는 테스트입니다. 그 경로는 묶음(64행) 안의
// 행을 **페이지 순서로** 읽고, 돌려줄 때는 **키 순서로** 되돌립니다. 그 되돌리기
// 가 틀리면 범위 스캔이 뒤섞인 순서로 답하는데, 그건 `ORDER BY` 없는 질의라
// 눈에 잘 안 띄는 종류의 틀림입니다.
//
// 세 가지를 같이 겁니다 — 키 오름차순, 보이지 않는 버전을 빼먹지도 넣지도
// 않는 것, 그리고 `enable_prefetch` 를 끈 쪽과 **글자까지 같은 답** 인 것.
// 마지막 줄이 중요합니다: 묶기 경로만 틀려도 끈 쪽과 갈라집니다.
TEST(CanonRangeScanPrefetchTest, GroupingByPageStillAnswersInKeyOrder) {
    TempDb tmp("rangeprefetch");

    // CHAR(200) 이라 한 페이지에 서른 몇 행입니다. 400행이면 열 장이 넘고,
    // 묶음 하나가 여러 페이지에 걸칩니다 — 묶기 경로가 실제로 돕니다.
    const auto build = [&](Database& db) {
        ASSERT_TRUE(db.Execute(
            "CREATE TABLE t (id INT64 NOT NULL PRIMARY KEY, pad CHAR(200) NOT NULL);").IsOk());
        ASSERT_TRUE(db.Execute("BEGIN;").IsOk());
        // **순서를 섞어서** 넣습니다. 오름차순으로 넣으면 힙의 페이지 순서가
        // 키 순서와 같아져서, 묶기가 아무것도 다시 세우지 않아도 답이 맞게
        // 나옵니다 — 그러면 이 테스트는 장식입니다. 실제로 그렇게 두고
        // 되돌리기를 빼 보니 통과했습니다. 181 과 400 은 서로 소라 아래
        // 식은 1..400 을 한 번씩 지나가고, 키 1 이 뒤쪽 페이지에 앉습니다.
        for (int i = 0; i < 400; ++i) {
            const int64_t id = static_cast<int64_t>((i * 181) % 400 + 1);
            ASSERT_TRUE(db.Execute("INSERT INTO t VALUES (?, ?);",
                                   {Value{id}, Value{std::string("pad-payload")}}).IsOk());
        }
        ASSERT_TRUE(db.Execute("COMMIT;").IsOk());
        // 세 행마다 하나를 지웁니다. 지운 버전은 힙에 남아 있으므로, 묶기
        // 경로가 "보이지 않는 것" 을 제대로 걸러야 합니다.
        ASSERT_TRUE(db.Execute("DELETE FROM t WHERE id % 3 = 0;").IsOk());
    };

    std::vector<int64_t> expected;
    for (int i = 50; i <= 349; ++i) {
        if (i % 3 != 0) expected.push_back(static_cast<int64_t>(i));
    }

    const auto run = [&](bool prefetch) {
        std::vector<int64_t> got;
        DbConfig cfg;
        cfg.enable_prefetch = prefetch;
        auto res = Database::Open(tmp.Path(), cfg);
        EXPECT_TRUE(res.IsOk()) << res.Error();
        auto db = std::move(res).Value();
        auto q = db->Execute("SELECT id FROM t WHERE id BETWEEN 50 AND 349;");
        EXPECT_TRUE(q.IsOk()) << q.Error();
        for (const auto& row : q.Value().rows) {
            got.push_back(std::get<int64_t>(row[0]));
        }
        db->Close();
        return got;
    };

    {
        auto res = Database::Open(tmp.Path());
        ASSERT_TRUE(res.IsOk()) << res.Error();
        auto db = std::move(res).Value();
        build(*db);
        db->Close();
    }

    const std::vector<int64_t> with_prefetch = run(true);
    const std::vector<int64_t> without = run(false);

    ASSERT_EQ(with_prefetch.size(), expected.size())
        << "묶기 경로가 행을 빼먹거나 더했습니다";
    EXPECT_TRUE(std::is_sorted(with_prefetch.begin(), with_prefetch.end()))
        << "범위 스캔이 키 순서로 답하지 않았습니다 — 페이지 순서가 밖으로 샜습니다";
    EXPECT_EQ(with_prefetch, expected);
    EXPECT_EQ(with_prefetch, without)
        << "프리페치를 켠 답과 끈 답이 다릅니다 — 묶기 경로만의 틀림입니다";
}
