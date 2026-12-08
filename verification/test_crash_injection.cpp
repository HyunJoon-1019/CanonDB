#include "canondb/database.hpp"

#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

#ifdef _WIN32
#include <process.h>
#else
#include <sys/wait.h>
#endif

using namespace canondb;

namespace {

int RunCommand(const std::vector<std::string>& args) {
    std::ostringstream cmd;
#ifdef _WIN32
    cmd << "\"";
    for (size_t i = 0; i < args.size(); ++i) {
        if (i > 0) cmd << " ";
        cmd << "\"" << args[i] << "\"";
    }
    cmd << "\"";
    return std::system(cmd.str().c_str());
#else
    for (size_t i = 0; i < args.size(); ++i) {
        if (i > 0) cmd << " ";
        cmd << "'" << args[i] << "'";
    }
    int st = std::system(cmd.str().c_str());
    if (WIFEXITED(st)) return WEXITSTATUS(st);
    return st;
#endif
}

struct CrashSpec {
    std::string scenario;
    std::vector<int> fault_ats;
};

} // namespace

int main(int argc, char** argv) {
    if (argc < 4) {
        std::cerr << "Usage: canondb_crash_test <worker_exe> <python_exe> <verify_format.py>\n";
        return 2;
    }
    const std::string worker_exe = argv[1];
    const std::string python_exe = argv[2];
    const std::string verifier_py = argv[3];

    const std::vector<CrashSpec> specs = {
        {"btree_split", {3, 8, 25}},
        {"vacuum_reclaim", {2, 6, 15}},
        {"lob_chain", {2, 4, 6}},
        {"page_free", {2, 5, 10}},
        {"checkpoint", {2, 4}},
        // `torn_page` 에서 fault_at 은 WAL 레코드 순번이 아니라 **디스크에 닿을
        // 바이트 수** 입니다. 섹터 한 장 · 4분의 1 · 반 — 세 자리에서 찢어 봅니다.
        {"torn_page", {512, 2048, 4096}},
        // 같은 찢김을 `PageImage` 가 아니라 **이중 쓰기 버퍼** 가 되돌리는
        // 쪽. 이 설정에서는 `PageImage` 가 아예 실리지 않으므로, 되돌릴
        // 근거는 `<db>.cdb.dwb` 뿐입니다.
        {"torn_page_dwb", {512, 2048, 4096}},
    };

    const auto base_dir = std::filesystem::temp_directory_path() / "canon_crash_suite";
    std::error_code ec;
    std::filesystem::remove_all(base_dir, ec);
    std::filesystem::create_directories(base_dir, ec);

    int total_crashes_verified = 0;
    for (const auto& sp : specs) {
        for (int fat : sp.fault_ats) {
            const auto db_path = (base_dir / (sp.scenario + "_" + std::to_string(fat) + ".cdb")).string();
            std::filesystem::remove(db_path, ec);
            std::filesystem::remove(db_path + ".wal", ec);
            std::filesystem::remove(db_path + ".dwb", ec);

            const int wrc = RunCommand({worker_exe, db_path, sp.scenario, std::to_string(fat)});
            if (wrc == 0) {
                std::cerr << "FAIL: Worker did NOT fault for scenario=" << sp.scenario
                          << " CANON_FAULT_AT=" << fat << "\n";
                return 1;
            }

            // Reopen DB (triggers ARIES WAL recovery) and cleanly close before byte-level invariant audit
            {
                DbConfig cfg;
                if (sp.scenario == "torn_page_dwb") {
                    cfg.torn_page_protection = TornPageProtection::DoubleWrite;
                }
                auto db_res = Database::Open(db_path, cfg);
                if (db_res.IsError()) {
                    std::cerr << "FAIL: Reopen after crash failed (" << sp.scenario
                              << "@" << fat << "): " << db_res.Error() << "\n";
                    return 1;
                }
                auto db = std::move(db_res).Value();
                if (sp.scenario == "torn_page_dwb") {
                    // 되돌린 장수를 셉니다. 0 이면 "찢기지 않았다" 거나
                    // "되돌리기가 안 돌았다" 인데, 둘 다 이 시나리오가
                    // 재려던 것을 재지 못한 것입니다.
                    const auto st = db->Stats();
                    if (st.torn_pages_repaired == 0) {
                        std::cerr << "FAIL: torn_page_dwb repaired 0 pages (tear=" << fat
                                  << ") - 이중 쓰기 되돌리기가 돌지 않았습니다" << std::endl;
                        return 1;
                    }
                }
                if (sp.scenario == "torn_page" || sp.scenario == "torn_page_dwb") {
                    // COUNT(*) 만으로는 모자랍니다. 찢긴 페이지를 복구가
                    // `PageImage` 로 되돌리고 그 위에 커밋된 UPDATE 를 다시
                    // 올렸는지 봐야 합니다 — 되돌리기만 하고 멈추면 여기서
                    // 'A' 가 남습니다.
                    auto all = db->Execute("SELECT id, pad FROM tp;");
                    if (all.IsError()) {
                        std::cerr << "FAIL: torn_page SELECT after recovery: " << all.Error() << std::endl;
                        return 1;
                    }
                    if (all.Value().rows.size() != 300u) {
                        std::cerr << "FAIL: torn_page row count " << all.Value().rows.size()
                                  << " != 300 (tear=" << fat << ")" << std::endl;
                        return 1;
                    }
                    for (const auto& row : all.Value().rows) {
                        const std::string pad = FormatValue(row[1]);
                        if (pad.empty() || pad[0] != 'B') {
                            std::cerr << "FAIL: torn_page row id=" << FormatValue(row[0])
                                      << " still holds pre-UPDATE bytes (tear=" << fat << ")" << std::endl;
                            return 1;
                        }
                    }
                }
                for (const auto& tname : db->TableNames()) {
                    auto q = db->Execute("SELECT COUNT(*) FROM " + tname + ";");
                    if (q.IsError()) {
                        std::cerr << "FAIL: Query after recovery failed on " << tname
                                  << ": " << q.Error() << "\n";
                        return 1;
                    }
                }
                db->Close();
            }

            // Independent byte verifier + all 5 invariants
            const int vrc = RunCommand({python_exe, verifier_py, db_path});
            if (vrc != 0) {
                std::cerr << "FAIL: 5-invariant verification failed for scenario=" << sp.scenario
                          << " CANON_FAULT_AT=" << fat << "\n";
                return 1;
            }
            ++total_crashes_verified;
        }
    }

    std::filesystem::remove_all(base_dir, ec);
    std::cout << "CRASH INJECTION SUITE PASSED (" << total_crashes_verified
              << " crash points verified across 7 scenarios & 5 invariants)\n";
    return 0;
}
