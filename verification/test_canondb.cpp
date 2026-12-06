#include <gtest/gtest.h>
#include "canondb/database.hpp"
#include "canondb/inspector.hpp"
#include "canondb/detail/disk_manager.hpp"
#include "canondb/detail/wal.hpp"

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>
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
        std::vector<uint8_t> page_buf(kPageSize, 0);
        const uint32_t target_pid = dm.PageCount() - 1;
        ASSERT_TRUE(dm.ReadPage(target_pid, page_buf.data()).IsOk());
        const uint8_t old_b0 = page_buf[36];
        const uint8_t new_b0_committed = 0x5Au;
        const uint8_t old_b1 = page_buf[37];
        const uint8_t loser_b1 = 0xAAu;

        ASSERT_TRUE(wal.LogBegin(tx_committed).IsOk());
        ASSERT_TRUE(wal.LogPageDelta(tx_committed, target_pid, 36, &old_b0, &new_b0_committed, 1).IsOk());
        ASSERT_TRUE(wal.LogCommit(tx_committed, true).IsOk());

        ASSERT_TRUE(wal.LogBegin(tx_loser).IsOk());
        ASSERT_TRUE(wal.LogPageDelta(tx_loser, target_pid, 37, &old_b1, &loser_b1, 1).IsOk());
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
        EXPECT_EQ(after_buf[36], new_b0_committed);
        EXPECT_EQ(after_buf[37], old_b1);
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

    // 1) Flip 1 payload byte inside middle LobData page on disk -> chunk CRC mismatch
    {
        std::fstream fs(tmp.Path(), std::ios::in | std::ios::out | std::ios::binary);
        ASSERT_TRUE(fs.is_open());
        const std::streamoff off = static_cast<std::streamoff>(lob_pid2) * kPageSize + 25;
        char b = 0;
        fs.seekg(off);
        fs.read(&b, 1);
        b ^= 0x01;
        fs.seekp(off);
        fs.write(&b, 1);
        fs.flush();
    }
    {
        auto db = Database::Open(tmp.Path()).Value();
        auto r = db->Execute("SELECT bin FROM t WHERE id = 1;");
        EXPECT_TRUE(r.IsError());
        EXPECT_EQ(r.Code(), ErrorCode::CorruptedData);
        EXPECT_NE(r.Error().find("chunk CRC"), std::string::npos);
    }

    // 2) Corrupt LobPageHeader::next_page_id of lob_pid1 to point to itself -> cycle detection
    {
        std::fstream fs(tmp.Path(), std::ios::in | std::ios::out | std::ios::binary);
        ASSERT_TRUE(fs.is_open());
        const std::streamoff off = static_cast<std::streamoff>(lob_pid1) * kPageSize + 4;
        uint8_t self_le[4]{
            static_cast<uint8_t>(lob_pid1 & 0xFFu),
            static_cast<uint8_t>((lob_pid1 >> 8) & 0xFFu),
            static_cast<uint8_t>((lob_pid1 >> 16) & 0xFFu),
            static_cast<uint8_t>((lob_pid1 >> 24) & 0xFFu),
        };
        fs.seekp(off);
        fs.write(reinterpret_cast<const char*>(self_le), 4);
        fs.flush();
    }
    {
        auto db = Database::Open(tmp.Path()).Value();
        auto r = db->Execute("SELECT bin FROM t WHERE id = 1;");
        EXPECT_TRUE(r.IsError());
        EXPECT_EQ(r.Code(), ErrorCode::CorruptedData);
        EXPECT_NE(r.Error().find("Cycle"), std::string::npos);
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
    ASSERT_TRUE(db->Execute("VACUUM;").IsOk());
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

TEST(CanonOuterJoinRejectionTest, RejectsUnsupportedJoinTypesInsteadOfSilentlyTreatingThemAsInner) {
    TempDb tmp("outer_join_reject");
    auto db = Database::Open(tmp.Path()).Value();

    ASSERT_TRUE(db->Execute("CREATE TABLE oj_a (id INT32 PRIMARY KEY, nm CHAR(8) NOT NULL);").IsOk());
    ASSERT_TRUE(db->Execute("CREATE TABLE oj_b (id INT32 PRIMARY KEY, aid INT32 NOT NULL);").IsOk());
    // oj_a.id = 3 은 oj_b 에 짝이 없습니다. LEFT JOIN 이 INNER 로 처리되면
    // 이 행이 조용히 사라지고 호출부는 알 수 없습니다.
    ASSERT_TRUE(db->Execute("INSERT INTO oj_a VALUES (1,'x'),(2,'y'),(3,'z');").IsOk());
    ASSERT_TRUE(db->Execute("INSERT INTO oj_b VALUES (10,1),(11,1),(12,2);").IsOk());

    for (const char* sql : {
             "SELECT oj_a.nm FROM oj_a LEFT JOIN oj_b ON oj_a.id = oj_b.aid;",
             "SELECT oj_a.nm FROM oj_a LEFT OUTER JOIN oj_b ON oj_a.id = oj_b.aid;",
             "SELECT oj_a.nm FROM oj_a RIGHT JOIN oj_b ON oj_a.id = oj_b.aid;",
             "SELECT oj_a.nm FROM oj_a FULL OUTER JOIN oj_b ON oj_a.id = oj_b.aid;",
             "SELECT oj_a.nm FROM oj_a CROSS JOIN oj_b ON oj_a.id = oj_b.aid;",
             "SELECT oj_a.nm FROM oj_a NATURAL JOIN oj_b ON oj_a.id = oj_b.aid;",
             // 조인된 테이블의 별칭 자리에서도 삼켜지지 않아야 합니다.
             "SELECT oj_a.nm FROM oj_a INNER JOIN oj_b LEFT ON oj_a.id = oj_b.aid;",
         }) {
        auto res = db->Execute(sql);
        ASSERT_TRUE(res.IsError()) << "조용히 통과했습니다: " << sql;
        EXPECT_EQ(res.Code(), ErrorCode::SyntaxError) << sql;
        EXPECT_NE(res.Error().find("only INNER JOIN is supported"), std::string::npos)
            << "메시지가 미지원 사유를 설명하지 않습니다: " << res.Error();
    }

    // 지원하는 INNER JOIN 은 그대로 동작해야 합니다 (짝이 맞는 3행).
    auto ok = db->Execute("SELECT oj_a.nm, oj_b.aid FROM oj_a INNER JOIN oj_b ON oj_a.id = oj_b.aid;");
    ASSERT_TRUE(ok.IsOk()) << ok.Error();
    EXPECT_EQ(ok.Value().rows.size(), 3u);

    // LEFT 를 진짜 별칭으로 쓰려는 의도는 없더라도, 평범한 별칭은 계속 동작해야 합니다.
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
