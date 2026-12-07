#pragma once

#include "canondb/types.hpp"

#include <filesystem>
#include <memory>
#include <string_view>

namespace canondb {

namespace detail {
struct TxnContext;
struct SqlStatement;
}

class Database;
class Transaction;

/// 한 번 파싱한 문장을 쥐고 파라미터만 바꿔 다시 실행하는 핸들.
///
/// `Database::Execute(sql, params)` 는 매번 SQL 을 다시 파싱합니다. 같은
/// `INSERT` 를 수만 번 돌리는 적재 경로에서는 그 파싱 비용이 전체의 20% 쯤
/// 됩니다(docs/PERFORMANCE-TODO.md 5번). 이 핸들은 파싱 결과를 한 번만
/// 만들어 두고, 실행할 때마다 파라미터만 다시 묶습니다.
///
/// 수명: 핸들을 만든 `Database` 보다 오래 살아서는 안 됩니다. 먼저 닫히거나
/// 파괴되면 실행이 `ErrorCode::Closed` 로 떨어집니다(죽은 포인터를 따라가지
/// 않습니다).
///
/// 스키마가 바뀌어도(`ALTER TABLE`, `DROP TABLE`) 핸들을 다시 만들 필요는
/// 없습니다. 이름 해석은 실행할 때마다 카탈로그를 보고 하므로, 사라진 컬럼을
/// 가리키게 되면 그 실행이 오류를 돌려줍니다.
class PreparedStatement {
public:
    // 기본 생성자와 소멸자 모두 본문을 .cpp 에 둡니다. Impl 이 여기서
    // 불완전 타입이라, 인라인으로 두면 unique_ptr 의 삭제자가 이 헤더를
    // 포함한 쪽에서 실체화되며 "불완전 타입은 지울 수 없다" 로 막힙니다.
    PreparedStatement();
    ~PreparedStatement();

    PreparedStatement(const PreparedStatement&) = delete;
    PreparedStatement& operator=(const PreparedStatement&) = delete;
    PreparedStatement(PreparedStatement&&) noexcept;
    PreparedStatement& operator=(PreparedStatement&&) noexcept;

    /// SQL 안의 `?` 개수. 넘기는 파라미터 수가 이것과 다르면 오류입니다.
    [[nodiscard]] size_t ParamCount() const noexcept;
    [[nodiscard]] std::string_view Sql() const noexcept;
    [[nodiscard]] bool IsValid() const noexcept;

    [[nodiscard]] Result<QueryOutput> Execute();
    [[nodiscard]] Result<QueryOutput> Execute(const std::vector<Value>& params);
    [[nodiscard]] Result<QueryOutput> Execute(Transaction& txn);
    [[nodiscard]] Result<QueryOutput> Execute(Transaction& txn, const std::vector<Value>& params);

private:
    friend class Database;
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

/// Explicit MVCC Snapshot Isolation transaction handle.
/// Uncommitted transactions automatically roll back on destruction if not committed.
class Transaction {
public:
    Transaction() = default;
    ~Transaction();

    Transaction(const Transaction&) = delete;
    Transaction& operator=(const Transaction&) = delete;
    Transaction(Transaction&& other) noexcept;
    Transaction& operator=(Transaction&& other) noexcept;

    [[nodiscard]] Result<QueryOutput> Execute(std::string_view sql);
    [[nodiscard]] Result<QueryOutput> Execute(std::string_view sql, const std::vector<Value>& params);
    [[nodiscard]] Result<void> Commit();
    [[nodiscard]] Result<void> Rollback();

    [[nodiscard]] uint64_t Id() const noexcept;
    [[nodiscard]] bool IsActive() const noexcept;

private:
    friend class Database;
    Transaction(Database* db, std::shared_ptr<detail::TxnContext> ctx) noexcept;

    Database* db_ = nullptr;
    std::shared_ptr<detail::TxnContext> ctx_;
};

/// Embedded strict-schema fixed-width File RDBMS engine with 8KB Buffer Pool,
/// fixed-key B+Tree indexes, Snapshot Isolation MVCC, and ARIES-style WAL recovery.
class Database {
public:
    Database();
    ~Database();

    Database(const Database&) = delete;
    Database& operator=(const Database&) = delete;
    Database(Database&&) noexcept;
    Database& operator=(Database&&) noexcept;

    [[nodiscard]] static Result<std::unique_ptr<Database>> Open(
        const std::filesystem::path& db_path,
        const DbConfig& config = {});

    /// Executes a SQL statement. Supports explicit BEGIN/COMMIT/ROLLBACK session
    /// transactions or implicit auto-commit per standalone statement.
    [[nodiscard]] Result<QueryOutput> Execute(std::string_view sql);
    [[nodiscard]] Result<QueryOutput> Execute(std::string_view sql, const std::vector<Value>& params);

    /// Executes SQL within an explicit Transaction handle (allows concurrent snapshots).
    [[nodiscard]] Result<QueryOutput> Execute(Transaction& txn, std::string_view sql);
    [[nodiscard]] Result<QueryOutput> Execute(Transaction& txn,
                                              std::string_view sql,
                                              const std::vector<Value>& params);

    /// SQL 을 한 번만 파싱해 두고 파라미터만 바꿔 다시 실행할 핸들을 만듭니다.
    /// 같은 문장을 여러 번 돌릴 때 `Execute(sql, params)` 보다 빠릅니다.
    [[nodiscard]] Result<PreparedStatement> Prepare(std::string_view sql);

    [[nodiscard]] static Result<size_t> ValidateSql(std::string_view sql);

    [[nodiscard]] Result<Transaction> BeginTransaction();
    [[nodiscard]] Result<void> Checkpoint();

    [[nodiscard]] DbStats Stats() const;
    [[nodiscard]] std::vector<std::string> TableNames() const;
    [[nodiscard]] std::optional<TableSchema> GetTableSchema(std::string_view name) const;

    [[nodiscard]] bool IsOpen() const noexcept;
    void Close();

private:
    friend class Transaction;
    friend class DatabaseInspector;
    friend class PreparedStatement;
    struct Impl;
    std::unique_ptr<Impl> impl_;

    /// 이미 파싱되고 파라미터가 묶인 문장을 실행합니다. 문자열을 받는
    /// Execute 와 PreparedStatement 가 같은 길을 쓰도록 떼어낸 것입니다.
    [[nodiscard]] Result<QueryOutput> ExecuteBound(detail::SqlStatement& st);
    [[nodiscard]] Result<QueryOutput> ExecuteBound(Transaction& txn, detail::SqlStatement& st);
    [[nodiscard]] std::weak_ptr<void> LifeToken() const;

    [[nodiscard]] Result<void> CommitTxn(const std::shared_ptr<detail::TxnContext>& ctx);
    [[nodiscard]] Result<void> RollbackTxn(const std::shared_ptr<detail::TxnContext>& ctx);
};

} // namespace canondb
