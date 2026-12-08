// 찢긴 페이지를 되돌리는 두 방법의 값을 나란히 잽니다.
//
//   `PageImage`   — 온전한 이미지를 WAL 에 싣습니다 (기본값).
//   `DoubleWrite` — `<db>.cdb.dwb` 사이드카에 묶음으로 적고 제자리 쓰기를
//                   뒤에 둡니다. WAL 은 늘지 않는 대신 페이지 쓰기가 2배이고
//                   묶음마다 `fsync` 가 두 번입니다.
//
// 재는 작업은 명세 §3.2 에 이미 `PageImage` 값이 적혀 있는 셋과 같게 맞췄습니다.
//   1. 21,000행 적재            — `PageImage` 가 공짜인 자리 (전부 새 페이지)
//   2. 2,000행 전체 UPDATE 한 번 — `PageImage` 의 최악 (한 구간에 모든 페이지를
//                                  정확히 한 번씩, 나눠 받을 상대가 없음)
//   3. 2,000행 전체 UPDATE 20회  — 재수정과 자동 체크포인트가 값을 나눠 받는 자리
//
// WAL 바이트는 실행마다 한 바이트까지 같지만 시간은 그렇지 않습니다. 그래서
// 시간은 세 번 돌려 중간값을 적고, 어디가 비싼지는 바이트로 판단합니다.

#include "canondb/database.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <string>
#include <vector>

using namespace canondb;
using Clock = std::chrono::steady_clock;

namespace {

struct Measurement {
    double ms = 0.0;
    uint64_t wal_bytes = 0;
    uint64_t db_bytes = 0;
};

[[nodiscard]] double MsSince(Clock::time_point t0) {
    return std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}

[[nodiscard]] uint64_t FileBytes(const std::filesystem::path& p) {
    std::error_code ec;
    const auto n = std::filesystem::file_size(p, ec);
    return ec ? 0ull : static_cast<uint64_t>(n);
}

void RemoveDb(const std::filesystem::path& p) {
    std::error_code ec;
    std::filesystem::remove(p, ec);
    std::filesystem::remove(p.string() + ".wal", ec);
    std::filesystem::remove(p.string() + ".dwb", ec);
}

[[nodiscard]] DbConfig ConfigFor(TornPageProtection prot, bool auto_checkpoint = true) {
    DbConfig cfg;
    cfg.torn_page_protection = prot;
    // 자동 체크포인트가 구간을 끊으면 `imaged_pages_` 가 비워지고, 다음
    // 구간에서 모든 페이지의 이미지가 **다시** 실립니다. 그래서 같은
    // UPDATE 를 여러 번 돌리는 작업의 `PageImage` 값은 "자동 체크포인트가
    // 몇 번 끼었는가" 에 거의 전부 달려 있습니다. 그것을 따로 재려고
    // 끌 수 있게 해 둡니다.
    if (!auto_checkpoint) cfg.auto_checkpoint_wal_bytes = ~uint64_t{0};
    return cfg;
}

/// 작업 1 — 적재. 계측 구간은 `INSERT` 들과 그것을 내리는 체크포인트입니다.
[[nodiscard]] Measurement BenchLoad(const std::filesystem::path& path, TornPageProtection prot,
                                    int rows) {
    RemoveDb(path);
    auto db = Database::Open(path, ConfigFor(prot)).Value();
    (void)db->Execute("CREATE TABLE t (id INT32 PRIMARY KEY, pad CHAR(120) NOT NULL);");

    const std::string pad(120, 'A');
    const auto t0 = Clock::now();
    (void)db->Execute("BEGIN;");
    for (int i = 1; i <= rows; ++i) {
        (void)db->Execute("INSERT INTO t VALUES (?, ?);", {Value{int32_t{i}}, Value{pad}});
    }
    (void)db->Execute("COMMIT;");
    // WAL 바이트는 체크포인트 **전에** 읽습니다 — 체크포인트가 WAL 을
    // 잘라서(`Reset()`) 뒤에 읽으면 0 이 나옵니다. 재려는 것은 "이 작업이
    // 로그에 적은 양" 이므로 자르기 전 값이 맞습니다.
    const uint64_t wal_after_work = db->Stats().wal_bytes;
    (void)db->Checkpoint();
    Measurement m;
    m.ms = MsSince(t0);
    m.wal_bytes = wal_after_work;
    db->Close();
    m.db_bytes = FileBytes(path);
    return m;
}

/// 작업 2·3 — 전체 `UPDATE`. 적재와 체크포인트는 계측 밖입니다. `rounds` 번
/// 돌린 뒤 체크포인트까지가 계측 구간입니다.
[[nodiscard]] Measurement BenchUpdate(const std::filesystem::path& path, TornPageProtection prot,
                                      int rows, int rounds, bool auto_checkpoint = true) {
    RemoveDb(path);
    auto db = Database::Open(path, ConfigFor(prot, auto_checkpoint)).Value();
    (void)db->Execute("CREATE TABLE t (id INT32 PRIMARY KEY, pad CHAR(120) NOT NULL);");
    (void)db->Execute("BEGIN;");
    for (int i = 1; i <= rows; ++i) {
        (void)db->Execute("INSERT INTO t VALUES (?, ?);",
                          {Value{int32_t{i}}, Value{std::string(120, 'A')}});
    }
    (void)db->Execute("COMMIT;");
    (void)db->Checkpoint();

    // 체크포인트 **직후** 부터 셉니다 — 모든 페이지가 "이 구간에서 아직 안
    // 건드린" 상태라, `PageImage` 가 전부 실리는 자리입니다.
    const uint64_t wal_before = db->Stats().wal_bytes;
    const auto t0 = Clock::now();
    for (int r = 0; r < rounds; ++r) {
        (void)db->Execute("UPDATE t SET pad = ?;",
                          {Value{std::string(120, static_cast<char>('B' + (r % 20)))}});
    }
    const uint64_t wal_after_work = db->Stats().wal_bytes;
    (void)db->Checkpoint();
    Measurement m;
    m.ms = MsSince(t0);
    m.wal_bytes = wal_after_work >= wal_before ? wal_after_work - wal_before : wal_after_work;
    db->Close();
    m.db_bytes = FileBytes(path);
    return m;
}

template <typename Fn>
[[nodiscard]] Measurement Median3(Fn fn) {
    std::vector<Measurement> runs{fn(), fn(), fn()};
    std::sort(runs.begin(), runs.end(),
              [](const Measurement& a, const Measurement& b) { return a.ms < b.ms; });
    return runs[1];
}

void PrintRow(const std::string& label, const Measurement& img, const Measurement& dwb) {
    const double wal_pct = img.wal_bytes == 0
                               ? 0.0
                               : (static_cast<double>(dwb.wal_bytes) /
                                      static_cast<double>(img.wal_bytes) - 1.0) * 100.0;
    const double ms_pct = img.ms == 0.0 ? 0.0 : (dwb.ms / img.ms - 1.0) * 100.0;
    std::cout << std::left << std::setw(30) << label << std::right << std::fixed
              << std::setprecision(1) << std::setw(10) << img.ms << std::setw(10) << dwb.ms
              << std::setw(9) << ms_pct << "%" << std::setw(12) << (img.wal_bytes / 1024)
              << std::setw(12) << (dwb.wal_bytes / 1024) << std::setw(9) << wal_pct << "%"
              << "\n";
}

} // namespace

int main() {
    const auto dir = std::filesystem::temp_directory_path() / "canon_torn_bench";
    std::error_code ec;
    std::filesystem::create_directories(dir, ec);
    const auto path = dir / "t.cdb";

    std::cout << "찢긴 페이지 보호 두 방법 — 값 비교 (시간 3회 중간값, WAL 은 결정적)\n\n";
    std::cout << std::left << std::setw(30) << "작업" << std::right << std::setw(10) << "img ms"
              << std::setw(10) << "dwb ms" << std::setw(10) << "차이" << std::setw(12) << "img KB"
              << std::setw(12) << "dwb KB" << std::setw(10) << "차이" << "\n";
    std::cout << std::string(94, '-') << "\n";

    PrintRow("21,000행 적재",
             Median3([&] { return BenchLoad(path, TornPageProtection::PageImage, 21000); }),
             Median3([&] { return BenchLoad(path, TornPageProtection::DoubleWrite, 21000); }));

    PrintRow("2,000행 전체 UPDATE 1회",
             Median3([&] { return BenchUpdate(path, TornPageProtection::PageImage, 2000, 1); }),
             Median3([&] { return BenchUpdate(path, TornPageProtection::DoubleWrite, 2000, 1); }));

    PrintRow("2,000행 전체 UPDATE 20회",
             Median3([&] { return BenchUpdate(path, TornPageProtection::PageImage, 2000, 20); }),
             Median3([&] { return BenchUpdate(path, TornPageProtection::DoubleWrite, 2000, 20); }));

    // 같은 작업에서 자동 체크포인트만 끕니다. `PageImage` 값이 구간 수에
    // 달려 있다는 것을 확인하는 자리입니다 — 구간이 하나면 페이지당 이미지
    // 한 장이 전부입니다.
    PrintRow("  같은 것, 자동 체크포인트 끔",
             Median3([&] { return BenchUpdate(path, TornPageProtection::PageImage, 2000, 20, false); }),
             Median3([&] { return BenchUpdate(path, TornPageProtection::DoubleWrite, 2000, 20, false); }));

    std::cout << "\n`dwb KB` 는 WAL 바이트입니다 — 이중 쓰기 버퍼가 적는 바이트는\n"
                 "여기에 들어가지 않습니다. 그쪽은 `<db>.cdb.dwb` 로 따로 나가고,\n"
                 "묶음마다 fsync 가 두 번 붙습니다. 그 값은 `dwb ms` 안에 있습니다.\n";

    std::filesystem::remove_all(dir, ec);
    return 0;
}
