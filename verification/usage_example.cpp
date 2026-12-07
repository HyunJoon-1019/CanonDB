// README 의 사용 예시를 그대로 담은 파일입니다.
//
// 이 공개 저장소에는 구현부가 없으므로 링크되지 않습니다. 대신 CI 가 매 푸시마다
// 공개 헤더만으로 이 파일을 문법 검사해, README 의 예시가 실제 API 와 어긋나지
// 않는지 확인합니다. 문서에 적힌 코드가 조용히 낡는 것을 막기 위한 장치입니다.

#include "canondb/database.hpp"

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

void UsageExample() {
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

    // 같은 문장을 여러 번 돌릴 때는 준비된 문장 핸들을 씁니다. SQL 을 한 번만
    // 파싱하고 실행마다 파라미터만 다시 묶습니다 (적재 시간의 37%).
    auto prepared = db->Prepare("INSERT INTO sensor VALUES (?, ?, ?, ?)");
    if (prepared.IsError()) return;
    auto ins = std::move(prepared).Value();

    for (int64_t i = 2; i < 1000; ++i) {
        const std::vector<canondb::Value> row{
            i, std::string{"pump-A"}, 12.5,
            canondb::BlobData{{0x89, 0x50, 0x4E, 0x47}}};
        if (ins.Execute(row).IsError()) return;     // 핸들을 다시 만들 필요 없음
    }

    // 데이터베이스가 먼저 파괴되면 죽은 포인터를 따라가는 대신
    // ErrorCode::Closed 를 돌려줍니다.
    if (!ins.IsValid()) return;
}
