// 범위 스캔이 200행에 왜 0.07 ms 를 쓰는지 가르는 자리.
//
// `canon_bench` [3] 이 `0.064 → 0.072 ms` 로 느려진 커밋(`3e8580b`)은
// 9,513줄 머지라, 커밋 이분 탐색으로는 행당 45 ns 를 더 못 쪼갭니다. 그래서
// 방향을 바꿔 **지금 코드에서** 그 시간을 조각으로 나눠 봅니다.
//
// 재는 조각은 `IndexScanExec::Next` 의 **프리페치 묶기** 입니다. 그 경로는
// 64행 묶음마다
//   - `std::map<uint32_t, std::vector<size_t>>` 로 행을 페이지별로 묶고,
//   - `std::vector<std::optional<Row>>` 를 하나 더 만들어 키 순서를 되돌립니다.
// 버퍼 풀에 페이지가 이미 다 올라와 있으면 그 묶기는 **얻는 것이 없는 일** 입니다.
// 미리 읽어 올 것이 없으니까요.
//
// 그래서 같은 질의를 `enable_prefetch` 만 바꿔 양쪽에서 잽니다. 시간은
// 흔들리므로 다섯 번 중 중간값을 쓰고, **버퍼 고정 횟수** 도 같이 적습니다 —
// 그 수는 실행마다 한 번까지 같아서, 시간 차이가 "일을 덜 해서" 인지
// "같은 일을 더 싸게 해서" 인지 가릅니다.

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

constexpr int kRows = 10000;

struct Sample {
    double ms = 0.0;
    uint64_t pins = 0; // buffer_hits + buffer_misses 증가분
};

[[nodiscard]] double MsSince(Clock::time_point t0) {
    return std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}

void RemoveDb(const std::filesystem::path& p) {
    std::error_code ec;
    std::filesystem::remove(p, ec);
    std::filesystem::remove(p.string() + ".wal", ec);
}

/// 표를 한 번만 만들어 둡니다. 이 파일을 두 설정이 번갈아 엽니다.
void BuildFixture(const std::filesystem::path& path) {
    RemoveDb(path);
    auto db = Database::Open(path).Value();
    (void)db->Execute(
        "CREATE TABLE orders (order_id INT32 PRIMARY KEY, user_id INT32 NOT NULL, "
        "amount FLOAT64 NOT NULL, note CHAR(48) NOT NULL);");
    (void)db->Execute("BEGIN;");
    for (int i = 1; i <= kRows; ++i) {
        (void)db->Execute("INSERT INTO orders VALUES (?, ?, ?, ?);",
                          {Value{int32_t{i}}, Value{int32_t{i % 997}},
                           Value{double(i) * 1.5}, Value{std::string("note-payload")}});
    }
    (void)db->Execute("COMMIT;");
    (void)db->Checkpoint();
    db->Close();
}

/// `span` 행 범위를 `runs` 번 돌립니다. 앞선 `warmup` 번은 버리고, 그 덕에
/// 모든 측정은 **버퍼 풀이 따뜻한** 상태에서 일어납니다 — 재려는 것이
/// 디스크가 아니라 묶기의 CPU 비용이기 때문입니다.
[[nodiscard]] Sample MeasureOnce(const std::filesystem::path& path, bool prefetch, int span,
                                 int runs, int warmup) {
    DbConfig cfg;
    cfg.enable_prefetch = prefetch;
    auto db = Database::Open(path, cfg).Value();

    const auto query_at = [&](int i) {
        const int lo = (i * 73) % (kRows - span) + 1;
        return "SELECT * FROM orders WHERE order_id BETWEEN " + std::to_string(lo) + " AND " +
               std::to_string(lo + span - 1) + ";";
    };

    for (int i = 0; i < warmup; ++i) {
        auto r = db->Execute(query_at(i));
        if (r.IsError() || r.Value().rows.size() != static_cast<size_t>(span)) {
            std::cerr << "fixture mismatch\n";
            std::exit(1);
        }
    }

    std::vector<double> lat;
    lat.reserve(static_cast<size_t>(runs));
    const auto s0 = db->Stats();
    const uint64_t pins_before = s0.buffer_hits + s0.buffer_misses;
    for (int i = 0; i < runs; ++i) {
        const std::string q = query_at(i);
        const auto t0 = Clock::now();
        auto r = db->Execute(q);
        const double ms = MsSince(t0);
        if (r.IsError()) {
            std::cerr << "query failed: " << r.Error() << "\n";
            std::exit(1);
        }
        lat.push_back(ms);
    }
    const auto s1 = db->Stats();
    Sample out;
    out.pins = (s1.buffer_hits + s1.buffer_misses) - pins_before;
    std::sort(lat.begin(), lat.end());
    out.ms = lat[lat.size() / 2]; // p50
    db->Close();
    return out;
}

/// 열고 닫기까지 통째로 다섯 번 되풀이하고 중간값을 적습니다. 한 번의 p50 은
/// 세션 사이에 흔들리므로, 그 흔들림보다 큰 차이만 차이로 봅니다.
[[nodiscard]] Sample Measure(const std::filesystem::path& path, bool prefetch, int span) {
    std::vector<Sample> reps;
    for (int r = 0; r < 5; ++r) reps.push_back(MeasureOnce(path, prefetch, span, 100, 20));
    std::sort(reps.begin(), reps.end(),
              [](const Sample& a, const Sample& b) { return a.ms < b.ms; });
    return reps[reps.size() / 2];
}

void PrintRow(const std::string& label, const Sample& on, const Sample& off) {
    const double pct = off.ms == 0.0 ? 0.0 : (on.ms / off.ms - 1.0) * 100.0;
    std::cout << std::left << std::setw(26) << label << std::right << std::fixed
              << std::setprecision(4) << std::setw(12) << on.ms << std::setw(12) << off.ms
              << std::setprecision(1) << std::setw(9) << pct << "%" << std::setw(12) << on.pins
              << std::setw(12) << off.pins << "\n";
}

} // namespace

int main() {
    const auto dir = std::filesystem::temp_directory_path() / "canon_range_bench";
    std::error_code ec;
    std::filesystem::create_directories(dir, ec);
    const auto path = dir / "r.cdb";

    BuildFixture(path);

    std::cout << "범위 스캔 — 프리페치 묶기의 값 (p50 of 100, 열고 닫기 5회 중 중간값)\n"
                 "버퍼 풀은 따뜻합니다. 고정 횟수가 같으면 일의 양은 같고 값만 다른 것입니다.\n\n";
    std::cout << std::left << std::setw(26) << "범위" << std::right << std::setw(12) << "ON ms"
              << std::setw(12) << "OFF ms" << std::setw(10) << "차이" << std::setw(12) << "ON 고정"
              << std::setw(12) << "OFF 고정" << "\n";
    std::cout << std::string(84, '-') << "\n";

    for (int span : {200, 1000, 2000}) {
        PrintRow(std::to_string(span) + "행", Measure(path, true, span),
                 Measure(path, false, span));
    }

    std::cout << "\n`차이` 가 양수면 프리페치를 켠 쪽이 느립니다. 따뜻한 풀에서는\n"
                 "미리 읽어 올 페이지가 없으므로, 그 값은 묶기 자체의 비용입니다.\n";

    std::filesystem::remove_all(dir, ec);
    return 0;
}
