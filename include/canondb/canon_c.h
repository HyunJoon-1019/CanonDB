#ifndef CANONDB_CANON_C_H
#define CANONDB_CANON_C_H

#include <stddef.h>
#include <stdint.h>

#if defined(_WIN32) || defined(__CYGWIN__)
  #if defined(CANONDB_SHARED_BUILD)
    #define CANON_API __declspec(dllexport)
  #elif defined(CANONDB_SHARED)
    #define CANON_API __declspec(dllimport)
  #else
    #define CANON_API
  #endif
#else
  #if defined(CANONDB_SHARED_BUILD) || defined(CANONDB_SHARED)
    #define CANON_API __attribute__((visibility("default")))
  #else
    #define CANON_API
  #endif
#endif

#ifdef __cplusplus
extern "C" {
#endif

typedef struct canon_db_t canon_db_t;
typedef struct canon_txn_t canon_txn_t;
typedef struct canon_stmt_t canon_stmt_t;
typedef struct canon_schema_t canon_schema_t;

typedef enum canon_status_t {
    CANON_OK = 0,
    CANON_ERR_INVALID_ARGUMENT = 1,
    CANON_ERR_IO = 2,
    CANON_ERR_CORRUPTED = 3,
    CANON_ERR_NOT_FOUND = 4,
    CANON_ERR_ALREADY_EXISTS = 5,
    CANON_ERR_TYPE_MISMATCH = 6,
    CANON_ERR_VALUE_TOO_LONG = 7,
    CANON_ERR_CONSTRAINT = 8,
    CANON_ERR_UNIQUE = 9,
    CANON_ERR_WRITE_CONFLICT = 10,
    CANON_ERR_SYNTAX = 11,
    CANON_ERR_TRANSACTION = 12,
    CANON_ERR_CLOSED = 13,
    CANON_ERR_INTERNAL = 14
} canon_status_t;

typedef enum canon_col_type_t {
    CANON_TYPE_NULL = 0,
    CANON_TYPE_INT32 = 1,
    CANON_TYPE_INT64 = 2,
    CANON_TYPE_UINT64 = 3,
    CANON_TYPE_FLOAT64 = 4,
    CANON_TYPE_BOOL = 5,
    CANON_TYPE_TIMESTAMP = 6,
    CANON_TYPE_UUID = 7,
    CANON_TYPE_CHAR = 8,
    CANON_TYPE_CLOB = 9,
    CANON_TYPE_BLOB = 10
} canon_col_type_t;

typedef struct canon_result_t {
    const char* const* column_names;
    size_t column_count;
    const char* const* cells; /* row-major: row * column_count + col (NULL string for SQL NULL) */
    size_t row_count;
    uint64_t affected_rows;
    const char* message;
    const canon_col_type_t* column_types;
    const size_t* cell_byte_lengths;
} canon_result_t;

typedef struct canon_stats_t {
    uint32_t total_pages;
    uint32_t table_count;
    uint32_t index_count;
    uint64_t buffer_hits;
    uint64_t buffer_misses;
    uint64_t buffer_evictions;
    double buffer_hit_ratio;
    uint64_t wal_bytes;
    uint64_t committed_txns;
    uint64_t aborted_txns;
} canon_stats_t;

/* ── Connection & Legacy Convenience API ────────────────────────────────────── */

CANON_API canon_db_t* canon_open(const char* db_path, size_t buffer_pool_pages, int sync_wal_on_commit);
CANON_API canon_status_t canon_open_ex(
    const char* db_path,
    size_t buffer_pool_pages,
    int sync_wal_on_commit,
    int read_only,
    int allow_corrupt_wal_truncation,
    canon_db_t** out_db,
    char* err_buf,
    size_t err_buf_len);
CANON_API void canon_close(canon_db_t* db);

CANON_API canon_status_t canon_exec(canon_db_t* db, const char* sql, canon_result_t** out_result);
CANON_API void canon_free_result(canon_result_t* result);

CANON_API canon_status_t canon_checkpoint(canon_db_t* db);
CANON_API canon_status_t canon_get_stats(canon_db_t* db, canon_stats_t* out_stats);
CANON_API const char* canon_last_error(canon_db_t* db);
CANON_API const char* canon_version(void);

/* ── Explicit Snapshot Isolation Transaction Handles ──────────────────────────── */

CANON_API canon_status_t canon_begin(canon_db_t* db, canon_txn_t** out_txn);
CANON_API canon_status_t canon_commit(canon_txn_t* txn);
CANON_API canon_status_t canon_rollback(canon_txn_t* txn);
CANON_API uint64_t canon_txn_id(const canon_txn_t* txn);

/* ── Prepared Statement & Strict Typed Binding / Streaming Fetch API ────────── */

CANON_API canon_status_t canon_prepare(canon_db_t* db, const char* sql, canon_stmt_t** out_stmt);
CANON_API canon_status_t canon_prepare_txn(canon_db_t* db, canon_txn_t* txn, const char* sql, canon_stmt_t** out_stmt);
CANON_API size_t canon_stmt_param_count(const canon_stmt_t* stmt);
CANON_API const char* canon_stmt_last_error(const canon_stmt_t* stmt);
CANON_API canon_status_t canon_reset(canon_stmt_t* stmt);
CANON_API void canon_finalize(canon_stmt_t* stmt);

/* Strict parameter binders (1-based index: 1..canon_stmt_param_count(stmt)) */
CANON_API canon_status_t canon_bind_null(canon_stmt_t* stmt, size_t param_idx_1);
CANON_API canon_status_t canon_bind_int32(canon_stmt_t* stmt, size_t param_idx_1, int32_t value);
CANON_API canon_status_t canon_bind_int64(canon_stmt_t* stmt, size_t param_idx_1, int64_t value);
CANON_API canon_status_t canon_bind_uint64(canon_stmt_t* stmt, size_t param_idx_1, uint64_t value);
CANON_API canon_status_t canon_bind_double(canon_stmt_t* stmt, size_t param_idx_1, double value);
CANON_API canon_status_t canon_bind_bool(canon_stmt_t* stmt, size_t param_idx_1, int value);
CANON_API canon_status_t canon_bind_timestamp(canon_stmt_t* stmt, size_t param_idx_1, int64_t epoch_us);
CANON_API canon_status_t canon_bind_uuid(canon_stmt_t* stmt, size_t param_idx_1, const uint8_t bytes[16]);
CANON_API canon_status_t canon_bind_char(canon_stmt_t* stmt, size_t param_idx_1, const char* utf8, size_t byte_len);
CANON_API canon_status_t canon_bind_clob(canon_stmt_t* stmt, size_t param_idx_1, const char* utf8, size_t byte_len);
CANON_API canon_status_t canon_bind_blob(canon_stmt_t* stmt, size_t param_idx_1, const void* data, size_t byte_len);

/* Execution & streaming row access (0-based column index) */
CANON_API canon_status_t canon_step(canon_stmt_t* stmt, int* out_has_row);
CANON_API size_t canon_column_count(const canon_stmt_t* stmt);
CANON_API const char* canon_column_name(const canon_stmt_t* stmt, size_t col_idx_0);
CANON_API canon_col_type_t canon_column_type(const canon_stmt_t* stmt, size_t col_idx_0);
CANON_API uint64_t canon_affected_rows(const canon_stmt_t* stmt);

CANON_API int canon_col_is_null(const canon_stmt_t* stmt, size_t col_idx_0);
CANON_API size_t canon_col_byte_length(const canon_stmt_t* stmt, size_t col_idx_0);
CANON_API int32_t canon_col_int32(const canon_stmt_t* stmt, size_t col_idx_0);
CANON_API int64_t canon_col_int64(const canon_stmt_t* stmt, size_t col_idx_0);
CANON_API uint64_t canon_col_uint64(const canon_stmt_t* stmt, size_t col_idx_0);
CANON_API double canon_col_double(const canon_stmt_t* stmt, size_t col_idx_0);
CANON_API int canon_col_bool(const canon_stmt_t* stmt, size_t col_idx_0);
CANON_API int64_t canon_col_timestamp(const canon_stmt_t* stmt, size_t col_idx_0);
CANON_API canon_status_t canon_col_uuid(const canon_stmt_t* stmt, size_t col_idx_0, uint8_t out_bytes[16]);
CANON_API const char* canon_col_char(const canon_stmt_t* stmt, size_t col_idx_0, size_t* out_byte_len);
CANON_API const char* canon_col_clob(const canon_stmt_t* stmt, size_t col_idx_0, size_t* out_byte_len);
CANON_API const void* canon_col_blob(const canon_stmt_t* stmt, size_t col_idx_0, size_t* out_byte_len);

/* ── Catalog & Schema Introspection API (for ODBC / JDBC / tooling) ────────── */

typedef struct canon_column_info_t {
    const char* name;
    canon_col_type_t type;
    uint16_t char_len;
    uint16_t storage_bytes;
    int not_null;
    int primary_key;
    int unique;
} canon_column_info_t;

typedef struct canon_index_info_t {
    const char* name;
    const char* table_name;
    const char* column_name;
    canon_col_type_t key_type;
    int is_unique;
} canon_index_info_t;

typedef struct canon_foreign_key_info_t {
    const char* name;
    const char* table_name;
    const char* column_name;
    const char* ref_table_name;
    const char* ref_column_name;
    int on_delete; /* 0=RESTRICT, 1=CASCADE, 2=SET NULL */
} canon_foreign_key_info_t;

typedef struct canon_view_info_t {
    const char* name;
    const char* select_sql;
} canon_view_info_t;

CANON_API canon_status_t canon_inspect_schema(canon_db_t* db, canon_schema_t** out_schema);
CANON_API void canon_free_schema(canon_schema_t* schema);
CANON_API size_t canon_schema_table_count(const canon_schema_t* schema);
CANON_API const char* canon_schema_table_name(const canon_schema_t* schema, size_t table_idx);
CANON_API uint64_t canon_schema_table_row_count(const canon_schema_t* schema, size_t table_idx);
CANON_API size_t canon_schema_column_count(const canon_schema_t* schema, size_t table_idx);
CANON_API canon_status_t canon_schema_column_info(
    const canon_schema_t* schema,
    size_t table_idx,
    size_t col_idx,
    canon_column_info_t* out_info);
CANON_API size_t canon_schema_index_count(const canon_schema_t* schema);
CANON_API canon_status_t canon_schema_index_info(
    const canon_schema_t* schema,
    size_t index_idx,
    canon_index_info_t* out_info);
CANON_API size_t canon_schema_fk_count(const canon_schema_t* schema, size_t table_idx);
CANON_API canon_status_t canon_schema_fk_info(
    const canon_schema_t* schema,
    size_t table_idx,
    size_t fk_idx,
    canon_foreign_key_info_t* out_info);
CANON_API size_t canon_schema_view_count(const canon_schema_t* schema);
CANON_API canon_status_t canon_schema_view_info(
    const canon_schema_t* schema,
    size_t view_idx,
    canon_view_info_t* out_info);

#ifdef __cplusplus
}
#endif

#endif /* CANONDB_CANON_C_H */
