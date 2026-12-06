#pragma once

#include "canondb/types.hpp"

#include <filesystem>
#include <memory>
#include <string_view>

namespace canondb {

namespace detail {
struct TxnContext;
}

class Database;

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
    struct Impl;
    std::unique_ptr<Impl> impl_;

    [[nodiscard]] Result<void> CommitTxn(const std::shared_ptr<detail::TxnContext>& ctx);
    [[nodiscard]] Result<void> RollbackTxn(const std::shared_ptr<detail::TxnContext>& ctx);
};

} // namespace canondb
