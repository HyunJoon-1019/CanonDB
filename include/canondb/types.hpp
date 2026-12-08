#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace canondb {

inline constexpr uint32_t kVersionMajor = 0;
inline constexpr uint32_t kVersionMinor = 1;
inline constexpr uint32_t kVersionPatch = 0;

inline constexpr uint32_t kPageSize = 8192;
inline constexpr uint32_t kInvalidPageId = 0xFFFFFFFFu;
inline constexpr uint64_t kInvalidTxnId = 0ULL;

enum class ErrorCode : int32_t {
    Ok = 0,
    InvalidArgument = 1,
    IoError = 2,
    CorruptedData = 3,
    NotFound = 4,
    AlreadyExists = 5,
    TypeMismatch = 6,
    ValueTooLong = 7,
    ConstraintViolation = 8,
    UniqueViolation = 9,
    WriteConflict = 10,
    SyntaxError = 11,
    TransactionError = 12,
    Closed = 13,
    InternalError = 14
};

template <typename T>
class Result {
public:
    static Result Ok(T value) { return Result(std::move(value)); }
    static Result Err(ErrorCode code, std::string message) {
        return Result(code, std::move(message));
    }

    [[nodiscard]] bool IsOk() const noexcept { return code_ == ErrorCode::Ok; }
    [[nodiscard]] bool IsError() const noexcept { return code_ != ErrorCode::Ok; }
    [[nodiscard]] ErrorCode Code() const noexcept { return code_; }
    [[nodiscard]] const std::string& Error() const noexcept { return error_; }

    [[nodiscard]] const T& Value() const& { return *value_; }
    [[nodiscard]] T& Value() & { return *value_; }
    [[nodiscard]] T&& Value() && { return std::move(*value_); }

    [[nodiscard]] T ValueOr(T fallback) const {
        return IsOk() ? *value_ : std::move(fallback);
    }

private:
    explicit Result(T value) : code_(ErrorCode::Ok), value_(std::move(value)) {}
    Result(ErrorCode code, std::string message) : code_(code), error_(std::move(message)) {}

    ErrorCode code_ = ErrorCode::InternalError;
    std::optional<T> value_;
    std::string error_;
};

template <>
class Result<void> {
public:
    static Result Ok() { return Result(); }
    static Result Err(ErrorCode code, std::string message) {
        return Result(code, std::move(message));
    }

    [[nodiscard]] bool IsOk() const noexcept { return code_ == ErrorCode::Ok; }
    [[nodiscard]] bool IsError() const noexcept { return code_ != ErrorCode::Ok; }
    [[nodiscard]] ErrorCode Code() const noexcept { return code_; }
    [[nodiscard]] const std::string& Error() const noexcept { return error_; }

private:
    Result() = default;
    Result(ErrorCode code, std::string message) : code_(code), error_(std::move(message)) {}

    ErrorCode code_ = ErrorCode::Ok;
    std::string error_;
};

/// Strict fixed-width column types (no variable-length blobs, no dynamic type affinity).
enum class ColumnType : uint8_t {
    Int32 = 1,
    Int64 = 2,
    UInt64 = 3,
    Float64 = 4,
    Bool = 5,
    Timestamp = 6,
    Uuid = 7,
    Char = 8,
    Clob = 9,
    Blob = 10
};

struct ClobData {
    std::string text;
    auto operator<=>(const ClobData&) const = default;
};

struct BlobData {
    std::vector<uint8_t> bytes;
    auto operator<=>(const BlobData&) const = default;
};

struct LobRef {
    uint32_t first_page_id = kInvalidPageId;
    uint64_t byte_length = 0;
    uint32_t crc32 = 0;
    uint32_t flags = 0;
};
inline constexpr uint16_t kLobRefBytes = 20;
inline constexpr uint32_t kLobFlagReclaimed = 1u;
inline constexpr uint16_t kMaxCharLen = 4000;
inline constexpr uint16_t kMaxIndexableKeyBytes = 256; // Guarantees >= 30-way branching in 8KB B+Tree pages

struct Timestamp {
    int64_t epoch_us = 0;

    auto operator<=>(const Timestamp&) const = default;
    [[nodiscard]] std::string ToIsoString() const;
    [[nodiscard]] static bool ParseIso(std::string_view sv, Timestamp& out) noexcept;
};

struct Uuid {
    std::array<uint8_t, 16> bytes{};

    auto operator<=>(const Uuid&) const = default;
    [[nodiscard]] std::string ToString() const;
    [[nodiscard]] static bool Parse(std::string_view sv, Uuid& out) noexcept;
};

using Value = std::variant<
    std::monostate,
    int32_t,
    int64_t,
    uint64_t,
    double,
    bool,
    Timestamp,
    Uuid,
    std::string,
    ClobData,
    BlobData>;

[[nodiscard]] inline bool IsNull(const Value& v) noexcept {
    return std::holds_alternative<std::monostate>(v);
}

[[nodiscard]] inline uint16_t FixedStorageBytes(ColumnType type, uint16_t char_len) noexcept {
    switch (type) {
        case ColumnType::Int32: return 4;
        case ColumnType::Int64: return 8;
        case ColumnType::UInt64: return 8;
        case ColumnType::Float64: return 8;
        case ColumnType::Bool: return 1;
        case ColumnType::Timestamp: return 8;
        case ColumnType::Uuid: return 16;
        case ColumnType::Char: return static_cast<uint16_t>(2u + char_len);
        case ColumnType::Clob: return kLobRefBytes;
        case ColumnType::Blob: return kLobRefBytes;
    }
    return 0;
}

void ReadLobRef(const uint8_t* p, LobRef& out) noexcept;
void WriteLobRef(uint8_t* p, const LobRef& ref) noexcept;

[[nodiscard]] const char* ColumnTypeName(ColumnType type) noexcept;
[[nodiscard]] std::string FormatValue(const Value& v);
[[nodiscard]] int CompareValues(const Value& a, const Value& b) noexcept;

struct ColumnDef {
    std::string name;
    ColumnType type = ColumnType::Int64;
    uint16_t char_len = 0;      // For ColumnType::Char: 1..255
    uint16_t storage_bytes = 8; // Exact fixed bytes in row payload
    uint16_t byte_offset = 0;   // Byte offset inside row payload (after MVCC header + NULL bitmap)
    bool not_null = false;
    bool primary_key = false;
    bool unique = false;
    std::string default_expr_sql;
};

enum class FkOnDelete : uint8_t {
    Restrict = 0,
    Cascade = 1,
    SetNull = 2
};

struct ForeignKeyDef {
    std::string name;
    uint16_t col_idx = 0;
    uint32_t ref_table_id = 0;
    uint16_t ref_col_idx = 0;
    std::string ref_table_name;
    std::string ref_col_name;
    FkOnDelete on_delete = FkOnDelete::Restrict;
};

struct CheckConstraintDef {
    std::string name;
    std::string expr_sql;
};

struct ViewDef {
    std::string name;
    std::string select_sql;
};

struct TableSchema {
    uint32_t table_id = 0;
    std::string name;
    std::vector<ColumnDef> columns;
    std::vector<ForeignKeyDef> foreign_keys;
    std::vector<CheckConstraintDef> checks;
    uint16_t null_bitmap_bytes = 0;
    uint16_t payload_bytes = 0;
    uint16_t row_stride = 0; // 24 (MVCC header) + null_bitmap_bytes + payload_bytes
    int32_t pk_col_idx = -1;

    void FinalizeLayout();
    [[nodiscard]] int32_t FindColumn(std::string_view col_name) const noexcept;
};

struct RID {
    uint32_t page_id = kInvalidPageId;
    uint16_t slot_idx = 0;

    auto operator<=>(const RID&) const = default;
    [[nodiscard]] bool IsValid() const noexcept { return page_id != kInvalidPageId; }
};

struct MvccHeader {
    uint64_t xmin = 0;
    uint64_t xmax = 0;
    uint32_t prev_page_id = kInvalidPageId;
    uint16_t prev_slot_idx = 0;
    uint16_t flags = 0;
};
static_assert(sizeof(MvccHeader) == 24, "MvccHeader must be exactly 24 bytes");

using Row = std::vector<Value>;

struct QueryOutput {
    std::vector<std::string> column_names;
    std::vector<ColumnType> column_types;
    std::vector<Row> rows;
    uint64_t affected_rows = 0;
    std::string message;
};

/// 찢긴 페이지(torn write)를 **되돌리는** 방법. 둘은 같은 일을 하는 **대안**
/// 이지 보완이 아닙니다 — 둘 다 켜면 비용만 두 배이고 얻는 것이 없습니다.
/// 체크섬(포맷 버전 3·4)은 둘과 무관하게 늘 켜져 있고, 찢긴 페이지를
/// **지목만** 합니다. 되돌리는 것이 아래 둘입니다.
enum class TornPageProtection : uint8_t {
    /// 기본값. 체크포인트 구간 안에서 그 페이지를 처음 수정하기 직전에 8KB
    /// 전체 이미지를 **WAL 에** 한 장 싣습니다 (`WalRecordType::PageImage`,
    /// PostgreSQL 의 `full_page_writes`). 적재처럼 새 페이지만 만드는 작업에서는
    /// 값이 `0` 이고, 이미 있는 페이지를 다시 더럽히는 쪽에서 WAL 이 늘어납니다.
    PageImage = 0,
    /// 페이지 이미지를 WAL 이 아니라 `<db>.cdb.dwb` 사이드카 파일에 묶음으로
    /// 적고 제자리 쓰기를 뒤에 둡니다 (InnoDB 의 doublewrite). WAL 은 늘지
    /// 않는 대신 페이지 쓰기가 2배이고 묶음마다 `fsync` 가 두 번입니다.
    DoubleWrite = 1,
};

struct DbConfig {
    size_t buffer_pool_pages = 512; // 512 * 8KB = 4 MB buffer pool
    TornPageProtection torn_page_protection = TornPageProtection::PageImage;
    bool sync_wal_on_commit = true;
    bool enable_prefetch = true;
    bool allow_corrupt_wal_truncation = false;
    bool read_only = false;
    uint64_t auto_checkpoint_wal_bytes = 4ull * 1024ull * 1024ull;
};

struct DbStats {
    uint32_t total_pages = 0;
    uint32_t table_count = 0;
    uint32_t index_count = 0;
    uint64_t buffer_hits = 0;
    uint64_t buffer_misses = 0;
    uint64_t buffer_evictions = 0;
    uint64_t wal_bytes = 0;
    uint64_t committed_txns = 0;
    uint64_t aborted_txns = 0;
    /// 이번에 열 때 이중 쓰기 버퍼가 되돌린 찢긴 페이지 장수
    /// (`TornPageProtection::DoubleWrite` 일 때만 `0` 이 아닐 수 있습니다).
    uint32_t torn_pages_repaired = 0;

    [[nodiscard]] double BufferHitRatio() const noexcept {
        const uint64_t total = buffer_hits + buffer_misses;
        return total == 0 ? 0.0 : static_cast<double>(buffer_hits) / static_cast<double>(total);
    }
};

/// Validates values strictly against `schema` (zero implicit coercion) and serializes
/// into a fixed `schema.row_stride`-byte tuple buffer.
[[nodiscard]] Result<void> EncodeRow(const TableSchema& schema,
                                     const Row& values,
                                     const MvccHeader& mvcc,
                                     uint8_t* dst_slot);

[[nodiscard]] Result<Row> DecodeRow(const TableSchema& schema,
                                    const uint8_t* src_slot);

void ReadMvccHeader(const uint8_t* slot, MvccHeader& out) noexcept;
void WriteMvccHeader(uint8_t* slot, const MvccHeader& hdr) noexcept;

/// Encodes a single typed value into a fixed-size key buffer for B+Tree indexing.
[[nodiscard]] Result<void> EncodeKey(const ColumnDef& col,
                                     const Value& v,
                                     uint8_t* dst_key);

[[nodiscard]] int CompareEncodedKeys(ColumnType type,
                                     uint16_t key_bytes,
                                     const uint8_t* a,
                                     const uint8_t* b) noexcept;

} // namespace canondb
