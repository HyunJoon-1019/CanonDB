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

            const int wrc = RunCommand({worker_exe, db_path, sp.scenario, std::to_string(fat)});
            if (wrc == 0) {
                std::cerr << "FAIL: Worker did NOT fault for scenario=" << sp.scenario
                          << " CANON_FAULT_AT=" << fat << "\n";
                return 1;
            }

            // Reopen DB (triggers ARIES WAL recovery) and cleanly close before byte-level invariant audit
            {
                auto db_res = Database::Open(db_path);
                if (db_res.IsError()) {
                    std::cerr << "FAIL: Reopen after crash failed (" << sp.scenario
                              << "@" << fat << "): " << db_res.Error() << "\n";
                    return 1;
                }
                auto db = std::move(db_res).Value();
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
              << " crash points verified across 5 scenarios & 5 invariants)\n";
    return 0;
}
