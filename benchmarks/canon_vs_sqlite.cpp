// CanonDB vs SQLite 동일 기계 · 동일 워크로드 비교 벤치마크.
//
// 숫자 하나만 적어두면 읽는 사람이 빠른지 느린지 알 수 없습니다. 같은 기계에서
// 같은 일을 시킨 기준선이 있어야 의미가 생깁니다. SQLite 를 고른 이유는 같은
// 임베디드 단일 파일 RDBMS 이고, 누구나 받아서 그대로 돌려볼 수 있기 때문입니다.
//
// 공정성을 위해 맞춘 것:
//   - 버퍼/캐시 크기를 양쪽 4 MB 로 맞춥니다 (CanonDB 512 페이지 x 8KB,
//     SQLite PRAGMA cache_size=-4096).
//   - CanonDB 는 기본값이 sync_wal_on_commit=true 이므로, 비교 기준은 같은
//     내구성인 SQLite 기본값(journal=DELETE, synchronous=FULL)입니다.
//     참고용으로 WAL+NORMAL 도 함께 잽니다.
//   - 같은 수의 행, 같은 인덱스 구성, 같은 트랜잭션 경계를 씁니다.
//   - 문장을 **양쪽 다 한 번만 준비** 해서 재사용합니다 (CanonDB
//     `Database::Prepare`, SQLite `sqlite3_prepare_v2`). 전에는 CanonDB 에
//     준비된 문장 핸들이 없어 `Execute` 마다 SQL 을 다시 파싱했고, 그래서
//     적재 비교에 파서 비용이 섞여 있었습니다. 파싱 비용 자체를 따로 보고
//     싶을 때를 위해 **양쪽 다** "매번 다시 준비" 하는 적재를 한 줄 더
//     잽니다 — 전처럼 한쪽만 재면 그 차이가 저장 비용으로 읽힙니다.
//
// 공정하게 맞출 수 없어 그대로 두고 밝히는 것:
//   - CanonDB 는 고정 폭, SQLite 는 가변 길이로 저장하므로 파일 크기는
//     같은 잣대로 비교할 수 없습니다. 참고 수치로만 봐 주세요.

#include "canondb/database.hpp"

extern "C" {
#include "sqlite3.h"
}

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <random>
#include <string>
#include <vector>

using namespace canondb;
namespace fs = std::filesystem;

namespace {

using Clock = std::chrono::steady_clock;

double Ms(Clock::time_point a, Clock::time_point b) {
    return std::chrono::duration<double, std::milli>(b - a).count();
}

double Pct(std::vector<double> v, double p) {
    if (v.empty()) return 0.0;
    std::sort(v.begin(), v.end());
    const auto n = static_cast<double>(v.size());
    auto i = static_cast<size_t>(std::ceil(p * n));
    if (i == 0) i = 1;
    return v[(i - 1) < v.size() ? (i - 1) : v.size() - 1];
}

constexpr int kUsers = 1000;
constexpr int kOrders = 20000;
constexpr int kPointRuns = 2000;
constexpr int kRangeRuns = 200;
constexpr int kJoinRuns = 20;

struct Numbers {
    double insert_ms = 0;          // 전체 적재 (users + orders, 단일 트랜잭션)
    double insert_noprep_ms = 0;   // 같은 적재를 매번 다시 준비하며
    double point_p50 = 0, point_p95 = 0;
    double range_p50 = 0, range_p95 = 0;
    double join_p50 = 0, join_p95 = 0;
    uintmax_t size_after_load = 0;    // 데이터 파일만
    uintmax_t size_after_churn = 0;   // 전체 UPDATE 20회 후
    uintmax_t size_after_vacuum = 0;
    uintmax_t log_after_load = 0;     // WAL / 저널 사이드카만
    uintmax_t log_after_churn = 0;
    uintmax_t log_after_vacuum = 0;
};

std::string Tag(int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "user-%06d", i);
    return buf;
}

// SQLite 는 파일 경로를 UTF-8 로 받습니다. Windows 에서 path.string() 은
// 현재 ANSI 코드 페이지로 변환되므로, 사용자 이름에 한글이 들어간 임시 경로를
// 그대로 넘기면 "unable to open database file" 로 실패합니다.
std::string Utf8(const fs::path& p) {
    const std::u8string u = p.u8string();
    return std::string(reinterpret_cast<const char*>(u.c_str()), u.size());
}

void Remove(const fs::path& p) {
    std::error_code ec;
    fs::remove(p, ec);
    fs::path w = p; w += ".wal";
    fs::remove(w, ec);
    fs::path j = p; j += "-journal";
    fs::remove(j, ec);
    fs::path s = p; s += "-shm";
    fs::remove(s, ec);
}

uintmax_t SizeOf(const fs::path& p) {
    std::error_code ec;
    auto n = fs::file_size(p, ec);
    return ec ? 0 : n;
}

// 커밋된 데이터는 체크포인트 전까지 WAL / 저널 사이드카에 남아 있습니다.
// 데이터 파일과 로그는 성질이 다르므로 섞지 않고 따로 재서 각각 보고합니다.
uintmax_t SizeOfSidecars(const fs::path& p) {
    uintmax_t n = 0;
    for (const char* suffix : {".wal", "-wal", "-journal", "-shm"}) {
        fs::path q = p;
        q += suffix;
        n += SizeOf(q);
    }
    return n;
}

// ---------------------------------------------------------------- CanonDB --

bool RunCanon(const fs::path& path, Numbers& out) {
    Remove(path);
    auto opened = Database::Open(path.string());
    if (opened.IsError()) {
        std::cerr << "CanonDB open 실패: " << opened.Error() << "\n";
        return false;
    }
    auto db = std::move(opened).Value();

    const char* ddl[] = {
        "CREATE TABLE users (id INT64 PRIMARY KEY, nm CHAR(32) NOT NULL, score FLOAT64 NOT NULL)",
        "CREATE TABLE orders (oid INT64 PRIMARY KEY, uid INT64 NOT NULL, amount FLOAT64 NOT NULL)",
        "CREATE INDEX idx_orders_uid ON orders (uid)",
    };
    for (const char* s : ddl) {
        if (db->Execute(s).IsError()) { std::cerr << "CanonDB DDL 실패\n"; return false; }
    }

    auto t0 = Clock::now();
    {
        auto begun = db->BeginTransaction();
        if (begun.IsError()) { std::cerr << "CanonDB BEGIN: " << begun.Error() << "\n"; return false; }
        auto txn = std::move(begun).Value();
        // SQLite 쪽과 같게, 문장을 한 번만 준비해서 재사용합니다.
        auto pu = db->Prepare("INSERT INTO users VALUES (?, ?, ?)");
        if (pu.IsError()) { std::cerr << "CanonDB Prepare: " << pu.Error() << "\n"; return false; }
        auto po = db->Prepare("INSERT INTO orders VALUES (?, ?, ?)");
        if (po.IsError()) { std::cerr << "CanonDB Prepare: " << po.Error() << "\n"; return false; }
        auto st_u = std::move(pu).Value();
        auto st_o = std::move(po).Value();
        for (int i = 1; i <= kUsers; ++i) {
            const std::vector<Value> p{int64_t{i}, Tag(i), static_cast<double>(i) * 1.5};
            auto r = st_u.Execute(txn, p);
            if (r.IsError()) { std::cerr << "CanonDB users INSERT: " << r.Error() << "\n"; return false; }
        }
        for (int i = 1; i <= kOrders; ++i) {
            const std::vector<Value> p{int64_t{i}, int64_t{(i % kUsers) + 1},
                                       static_cast<double>(i % 997) + 0.25};
            auto r = st_o.Execute(txn, p);
            if (r.IsError()) { std::cerr << "CanonDB orders INSERT: " << r.Error() << "\n"; return false; }
        }
        auto c = txn.Commit();
        if (c.IsError()) { std::cerr << "CanonDB COMMIT: " << c.Error() << "\n"; return false; }
    }
    out.insert_ms = Ms(t0, Clock::now());
    out.size_after_load = SizeOf(path);
    out.log_after_load = SizeOfSidecars(path);

    std::mt19937 rng(42);
    std::uniform_int_distribution<int> pick(1, kOrders);

    std::vector<double> pt;
    pt.reserve(kPointRuns);
    for (int r = 0; r < kPointRuns; ++r) {
        const std::vector<Value> p{int64_t{pick(rng)}};
        auto a = Clock::now();
        auto res = db->Execute("SELECT oid, uid, amount FROM orders WHERE oid = ?", p);
        auto b = Clock::now();
        if (res.IsError()) { std::cerr << "CanonDB point: " << res.Error() << "\n"; return false; }
        pt.push_back(Ms(a, b));
    }
    out.point_p50 = Pct(pt, 0.50);
    out.point_p95 = Pct(pt, 0.95);

    std::vector<double> rg;
    rg.reserve(kRangeRuns);
    for (int r = 0; r < kRangeRuns; ++r) {
        const int lo = 1 + (r * 37) % (kOrders - 1000);
        const std::vector<Value> p{int64_t{lo}, int64_t{lo + 999}};
        auto a = Clock::now();
        auto res = db->Execute("SELECT oid, amount FROM orders WHERE oid BETWEEN ? AND ?", p);
        auto b = Clock::now();
        if (res.IsError()) { std::cerr << "CanonDB range: " << res.Error() << "\n"; return false; }
        rg.push_back(Ms(a, b));
    }
    out.range_p50 = Pct(rg, 0.50);
    out.range_p95 = Pct(rg, 0.95);

    std::vector<double> jn;
    jn.reserve(kJoinRuns);
    for (int r = 0; r < kJoinRuns; ++r) {
        auto a = Clock::now();
        auto res = db->Execute(
            "SELECT u.nm, COUNT(*), SUM(o.amount) FROM users u "
            "INNER JOIN orders o ON u.id = o.uid GROUP BY u.nm");
        auto b = Clock::now();
        if (res.IsError()) { std::cerr << "CanonDB join: " << res.Error() << "\n"; return false; }
        jn.push_back(Ms(a, b));
    }
    out.join_p50 = Pct(jn, 0.50);
    out.join_p95 = Pct(jn, 0.95);

    for (int r = 0; r < 20; ++r) {
        const std::vector<Value> p{static_cast<double>(r) + 0.5};
        auto u = db->Execute("UPDATE users SET score = ?", p);
        if (u.IsError()) { std::cerr << "CanonDB UPDATE: " << u.Error() << "\n"; return false; }
    }
    out.size_after_churn = SizeOf(path);
    out.log_after_churn = SizeOfSidecars(path);
    auto vac = db->Execute("VACUUM");
    if (vac.IsError()) { std::cerr << "CanonDB VACUUM: " << vac.Error() << "\n"; return false; }
    out.size_after_vacuum = SizeOf(path);
    out.log_after_vacuum = SizeOfSidecars(path);
    db->Close();
    return true;
}

// 위 적재와 같은 일을 **문장을 매번 다시 준비하며** 합니다. SQLite 쪽의
// RunSqliteNoPrepare 와 짝입니다 — 둘을 같이 봐야 파서 비용과 저장 비용이
// 갈립니다.
bool RunCanonNoPrepare(const fs::path& path, double& ms) {
    Remove(path);
    auto opened = Database::Open(path.string());
    if (opened.IsError()) {
        std::cerr << "CanonDB open 실패: " << opened.Error() << "\n";
        return false;
    }
    auto db = std::move(opened).Value();
    const char* ddl[] = {
        "CREATE TABLE users (id INT64 PRIMARY KEY, nm CHAR(32) NOT NULL, score FLOAT64 NOT NULL)",
        "CREATE TABLE orders (oid INT64 PRIMARY KEY, uid INT64 NOT NULL, amount FLOAT64 NOT NULL)",
        "CREATE INDEX idx_orders_uid ON orders (uid)",
    };
    for (const char* s : ddl) {
        if (db->Execute(s).IsError()) { std::cerr << "CanonDB DDL 실패\n"; return false; }
    }

    auto t0 = Clock::now();
    {
        auto begun = db->BeginTransaction();
        if (begun.IsError()) { std::cerr << "CanonDB BEGIN: " << begun.Error() << "\n"; return false; }
        auto txn = std::move(begun).Value();
        for (int i = 1; i <= kUsers; ++i) {
            const std::vector<Value> p{int64_t{i}, Tag(i), static_cast<double>(i) * 1.5};
            auto r = db->Execute(txn, "INSERT INTO users VALUES (?, ?, ?)", p);
            if (r.IsError()) { std::cerr << "CanonDB users INSERT: " << r.Error() << "\n"; return false; }
        }
        for (int i = 1; i <= kOrders; ++i) {
            const std::vector<Value> p{int64_t{i}, int64_t{(i % kUsers) + 1},
                                       static_cast<double>(i % 997) + 0.25};
            auto r = db->Execute(txn, "INSERT INTO orders VALUES (?, ?, ?)", p);
            if (r.IsError()) { std::cerr << "CanonDB orders INSERT: " << r.Error() << "\n"; return false; }
        }
        auto c = txn.Commit();
        if (c.IsError()) { std::cerr << "CanonDB COMMIT: " << c.Error() << "\n"; return false; }
    }
    ms = Ms(t0, Clock::now());
    db->Close();
    return true;
}

// ------------------------------------------------------------------ SQLite --

sqlite3_stmt* Prep(sqlite3* db, const char* sql) {
    sqlite3_stmt* st = nullptr;
    const int rc = sqlite3_prepare_v2(db, sql, -1, &st, nullptr);
    if (rc != SQLITE_OK || st == nullptr) {
        std::cerr << "SQLite prepare 실패(" << rc << "): " << sqlite3_errmsg(db)
                  << " / " << sql << std::endl;
        return nullptr;
    }
    return st;
}

bool Step(sqlite3* db, const char* sql) {
    char* err = nullptr;
    if (sqlite3_exec(db, sql, nullptr, nullptr, &err) != SQLITE_OK) {
        std::cerr << "SQLite 실패: " << (err ? err : "?") << " (" << sql << ")\n";
        sqlite3_free(err);
        return false;
    }
    return true;
}

bool RunSqlite(const fs::path& path, bool wal_mode, Numbers& out) {
    Remove(path);
    sqlite3* db = nullptr;
    if (sqlite3_open(Utf8(path).c_str(), &db) != SQLITE_OK) {
        std::cerr << "SQLite open 실패: " << (db ? sqlite3_errmsg(db) : "?") << std::endl;
        return false;
    }

    // 버퍼를 CanonDB 와 같은 4 MB 로 맞춥니다 (-4096 = 4096 KiB).
    if (!Step(db, "PRAGMA cache_size=-4096;")) return false;
    if (wal_mode) {
        if (!Step(db, "PRAGMA journal_mode=WAL;")) return false;
        if (!Step(db, "PRAGMA synchronous=NORMAL;")) return false;
    } else {
        if (!Step(db, "PRAGMA journal_mode=DELETE;")) return false;
        if (!Step(db, "PRAGMA synchronous=FULL;")) return false;
    }
    if (!Step(db, "CREATE TABLE users (id INTEGER PRIMARY KEY, nm TEXT NOT NULL, "
                  "score REAL NOT NULL);")) return false;
    if (!Step(db, "CREATE TABLE orders (oid INTEGER PRIMARY KEY, uid INTEGER NOT NULL, "
                  "amount REAL NOT NULL);")) return false;
    if (!Step(db, "CREATE INDEX idx_orders_uid ON orders (uid);")) return false;

    auto t0 = Clock::now();
    if (!Step(db, "BEGIN;")) return false;
    {
        sqlite3_stmt* su = Prep(db, "INSERT INTO users VALUES (?,?,?)");
        if (su == nullptr) return false;
        for (int i = 1; i <= kUsers; ++i) {
            const std::string nm = Tag(i);
            sqlite3_bind_int64(su, 1, i);
            sqlite3_bind_text(su, 2, nm.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_double(su, 3, i * 1.5);
            const int rc = sqlite3_step(su);
            if (rc != SQLITE_DONE) {
                std::cerr << "SQLite users step(" << rc << "): " << sqlite3_errmsg(db) << std::endl;
                return false;
            }
            sqlite3_reset(su);
        }
        sqlite3_finalize(su);

        sqlite3_stmt* so = Prep(db, "INSERT INTO orders VALUES (?,?,?)");
        if (so == nullptr) return false;
        for (int i = 1; i <= kOrders; ++i) {
            sqlite3_bind_int64(so, 1, i);
            sqlite3_bind_int64(so, 2, (i % kUsers) + 1);
            sqlite3_bind_double(so, 3, (i % 997) + 0.25);
            const int rc = sqlite3_step(so);
            if (rc != SQLITE_DONE) {
                std::cerr << "SQLite orders step(" << rc << "): " << sqlite3_errmsg(db) << std::endl;
                return false;
            }
            sqlite3_reset(so);
        }
        sqlite3_finalize(so);
    }
    if (!Step(db, "COMMIT;")) return false;
    out.insert_ms = Ms(t0, Clock::now());
    out.size_after_load = SizeOf(path);
    out.log_after_load = SizeOfSidecars(path);

    std::mt19937 rng(42);
    std::uniform_int_distribution<int> pick(1, kOrders);

    std::vector<double> pt;
    pt.reserve(kPointRuns);
    for (int r = 0; r < kPointRuns; ++r) {
        const int key = pick(rng);
        auto a = Clock::now();
        sqlite3_stmt* st = nullptr;
        sqlite3_prepare_v2(db, "SELECT oid, uid, amount FROM orders WHERE oid = ?", -1, &st, nullptr);
        sqlite3_bind_int64(st, 1, key);
        while (sqlite3_step(st) == SQLITE_ROW) { /* 결과 소비 */ }
        sqlite3_finalize(st);
        pt.push_back(Ms(a, Clock::now()));
    }
    out.point_p50 = Pct(pt, 0.50);
    out.point_p95 = Pct(pt, 0.95);

    std::vector<double> rg;
    rg.reserve(kRangeRuns);
    for (int r = 0; r < kRangeRuns; ++r) {
        const int lo = 1 + (r * 37) % (kOrders - 1000);
        auto a = Clock::now();
        sqlite3_stmt* st = nullptr;
        sqlite3_prepare_v2(db, "SELECT oid, amount FROM orders WHERE oid BETWEEN ? AND ?",
                           -1, &st, nullptr);
        sqlite3_bind_int64(st, 1, lo);
        sqlite3_bind_int64(st, 2, lo + 999);
        while (sqlite3_step(st) == SQLITE_ROW) { /* 결과 소비 */ }
        sqlite3_finalize(st);
        rg.push_back(Ms(a, Clock::now()));
    }
    out.range_p50 = Pct(rg, 0.50);
    out.range_p95 = Pct(rg, 0.95);

    std::vector<double> jn;
    jn.reserve(kJoinRuns);
    for (int r = 0; r < kJoinRuns; ++r) {
        auto a = Clock::now();
        sqlite3_stmt* st = nullptr;
        sqlite3_prepare_v2(db,
            "SELECT u.nm, COUNT(*), SUM(o.amount) FROM users u "
            "INNER JOIN orders o ON u.id = o.uid GROUP BY u.nm", -1, &st, nullptr);
        while (sqlite3_step(st) == SQLITE_ROW) { /* 결과 소비 */ }
        sqlite3_finalize(st);
        jn.push_back(Ms(a, Clock::now()));
    }
    out.join_p50 = Pct(jn, 0.50);
    out.join_p95 = Pct(jn, 0.95);

    for (int r = 0; r < 20; ++r) {
        const std::string s = "UPDATE users SET score = " + std::to_string(r + 0.5) + ";";
        if (!Step(db, s.c_str())) return false;
    }
    out.size_after_churn = SizeOf(path);
    out.log_after_churn = SizeOfSidecars(path);
    if (!Step(db, "VACUUM;")) return false;
    out.size_after_vacuum = SizeOf(path);
    out.log_after_vacuum = SizeOfSidecars(path);
    sqlite3_close(db);
    return true;
}

// SQLite 를 CanonDB 와 같은 조건(매번 파싱)으로 적재해 파싱 비용을 분리합니다.
bool RunSqliteNoPrepare(const fs::path& path, double& ms) {
    Remove(path);
    sqlite3* db = nullptr;
    if (sqlite3_open(Utf8(path).c_str(), &db) != SQLITE_OK) {
        std::cerr << "SQLite open 실패: " << (db ? sqlite3_errmsg(db) : "?") << std::endl;
        return false;
    }
    if (!Step(db, "PRAGMA cache_size=-4096;")) return false;
    if (!Step(db, "PRAGMA journal_mode=DELETE;")) return false;
    if (!Step(db, "PRAGMA synchronous=FULL;")) return false;
    if (!Step(db, "CREATE TABLE users (id INTEGER PRIMARY KEY, nm TEXT NOT NULL, "
                  "score REAL NOT NULL);")) return false;
    if (!Step(db, "CREATE TABLE orders (oid INTEGER PRIMARY KEY, uid INTEGER NOT NULL, "
                  "amount REAL NOT NULL);")) return false;
    if (!Step(db, "CREATE INDEX idx_orders_uid ON orders (uid);")) return false;

    auto t0 = Clock::now();
    if (!Step(db, "BEGIN;")) return false;
    for (int i = 1; i <= kUsers; ++i) {
        sqlite3_stmt* st = nullptr;
        sqlite3_prepare_v2(db, "INSERT INTO users VALUES (?,?,?)", -1, &st, nullptr);
        const std::string nm = Tag(i);
        sqlite3_bind_int64(st, 1, i);
        sqlite3_bind_text(st, 2, nm.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_double(st, 3, i * 1.5);
        if (sqlite3_step(st) != SQLITE_DONE) return false;
        sqlite3_finalize(st);
    }
    for (int i = 1; i <= kOrders; ++i) {
        sqlite3_stmt* st = nullptr;
        sqlite3_prepare_v2(db, "INSERT INTO orders VALUES (?,?,?)", -1, &st, nullptr);
        sqlite3_bind_int64(st, 1, i);
        sqlite3_bind_int64(st, 2, (i % kUsers) + 1);
        sqlite3_bind_double(st, 3, (i % 997) + 0.25);
        if (sqlite3_step(st) != SQLITE_DONE) return false;
        sqlite3_finalize(st);
    }
    if (!Step(db, "COMMIT;")) return false;
    ms = Ms(t0, Clock::now());
    sqlite3_close(db);
    return true;
}

void Row3(const char* label, double a, double b, double c, const char* unit) {
    std::cout << "  " << std::left << std::setw(34) << label << std::right
              << std::setw(12) << std::fixed << std::setprecision(3) << a
              << std::setw(12) << b
              << std::setw(12) << c << "  " << unit << "\n";
}

void RowKB(const char* label, uintmax_t a, uintmax_t b, uintmax_t c) {
    std::cout << "  " << std::left << std::setw(34) << label << std::right
              << std::setw(12) << (a / 1024) << std::setw(12) << (b / 1024)
              << std::setw(12) << (c / 1024) << "  KB\n";
}

} // namespace

int main() {
    const fs::path dir = fs::temp_directory_path();
    Numbers canon, sq_full, sq_wal;
    double canon_noprep_ms = 0, sq_noprep_ms = 0;

    std::cout << "=========================================================================\n";
    std::cout << " CanonDB vs SQLite " << sqlite3_libversion()
              << " — 동일 기계 · 동일 워크로드\n";
    std::cout << " users " << kUsers << "행 + orders " << kOrders
              << "행 단일 트랜잭션 적재, 보조 인덱스 1개, 버퍼 4 MB 동일\n";
    std::cout << "=========================================================================\n\n";

    if (!RunCanon(dir / "cmp_canon.cdb", canon)) return 1;
    if (!RunSqlite(dir / "cmp_sqlite_full.db", false, sq_full)) return 1;
    if (!RunSqlite(dir / "cmp_sqlite_wal.db", true, sq_wal)) return 1;
    if (!RunCanonNoPrepare(dir / "cmp_canon_np.cdb", canon_noprep_ms)) return 1;
    if (!RunSqliteNoPrepare(dir / "cmp_sqlite_np.db", sq_noprep_ms)) return 1;

    std::cout << "  " << std::left << std::setw(34) << "항목" << std::right
              << std::setw(12) << "CanonDB" << std::setw(12) << "SQLite"
              << std::setw(12) << "SQLite" << "\n";
    std::cout << "  " << std::left << std::setw(34) << "" << std::right
              << std::setw(12) << "" << std::setw(12) << "FULL"
              << std::setw(12) << "WAL" << "\n";
    std::cout << "  " << std::string(70, '-') << "\n";

    Row3("적재 21,000행 (1 트랜잭션)", canon.insert_ms, sq_full.insert_ms,
         sq_wal.insert_ms, "ms");
    const double crate = 21000.0 / (canon.insert_ms / 1000.0);
    const double frate = 21000.0 / (sq_full.insert_ms / 1000.0);
    const double wrate = 21000.0 / (sq_wal.insert_ms / 1000.0);
    Row3("  초당 행", crate, frate, wrate, "rows/sec");
    std::cout << "  " << std::left << std::setw(34) << "  (문장을 매번 다시 준비하면)"
              << std::right << std::setw(12) << std::fixed << std::setprecision(3)
              << canon_noprep_ms << std::setw(12) << sq_noprep_ms
              << std::setw(12) << "" << "  ms\n";
    Row3("PK 포인트 조회 p50", canon.point_p50, sq_full.point_p50, sq_wal.point_p50, "ms");
    Row3("PK 포인트 조회 p95", canon.point_p95, sq_full.point_p95, sq_wal.point_p95, "ms");
    Row3("범위 스캔 1,000행 p50", canon.range_p50, sq_full.range_p50, sq_wal.range_p50, "ms");
    Row3("범위 스캔 1,000행 p95", canon.range_p95, sq_full.range_p95, sq_wal.range_p95, "ms");
    Row3("조인+집계 20k x 1k p50", canon.join_p50, sq_full.join_p50, sq_wal.join_p50, "ms");
    Row3("조인+집계 20k x 1k p95", canon.join_p95, sq_full.join_p95, sq_wal.join_p95, "ms");
    std::cout << "  " << std::string(70, '-') << "\n";
    RowKB("적재 직후 데이터 파일", canon.size_after_load, sq_full.size_after_load,
          sq_wal.size_after_load);
    RowKB("  전체 UPDATE 20회 후", canon.size_after_churn, sq_full.size_after_churn,
          sq_wal.size_after_churn);
    RowKB("  VACUUM 후", canon.size_after_vacuum, sq_full.size_after_vacuum,
          sq_wal.size_after_vacuum);
    RowKB("적재 직후 로그 (WAL/저널)", canon.log_after_load, sq_full.log_after_load,
          sq_wal.log_after_load);
    RowKB("  전체 UPDATE 20회 후", canon.log_after_churn, sq_full.log_after_churn,
          sq_wal.log_after_churn);
    RowKB("  VACUUM 후", canon.log_after_vacuum, sq_full.log_after_vacuum,
          sq_wal.log_after_vacuum);

    std::cout << "\n  적재는 양쪽 다 문장을 한 번만 준비해 재사용합니다";
    std::cout << " (CanonDB Database::Prepare,\n";
    std::cout << "  SQLite sqlite3_prepare_v2). 괄호 줄은 둘 다 매번 다시 준비한 값입니다.\n";
    std::cout << "\n  내구성 설정: CanonDB sync_wal_on_commit=true (기본값),\n";
    std::cout << "               SQLite FULL = journal_mode=DELETE + synchronous=FULL,\n";
    std::cout << "               SQLite WAL  = journal_mode=WAL    + synchronous=NORMAL\n";
    std::cout << "  CanonDB 는 고정 폭, SQLite 는 가변 길이로 저장하므로 파일 크기는\n";
    std::cout << "  같은 잣대로 비교할 수 없습니다. 참고 수치입니다.\n";
    return 0;
}
