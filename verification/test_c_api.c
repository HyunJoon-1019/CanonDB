#include "canondb/canon_c.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
#include <process.h>
#define getpid _getpid
#else
#include <unistd.h>
#endif

#define CHECK(cond)                                                         \
    do {                                                                    \
        if (!(cond)) {                                                      \
            fprintf(stderr, "CanonDB C11 check failed at line %d: %s\n",    \
                    __LINE__, #cond);                                       \
            return 1;                                                       \
        }                                                                   \
    } while (0)

int main(void) {
    char db_path[512];
#ifdef _WIN32
    const char* tmp = getenv("TEMP");
    if (!tmp) tmp = ".";
    snprintf(db_path, sizeof(db_path), "%s\\canon_c_test_%d_%llu.cdb",
             tmp, (int)getpid(), (unsigned long long)(size_t)&db_path);
#else
    snprintf(db_path, sizeof(db_path), "/tmp/canon_c_test_%d_%llu.cdb",
             (int)getpid(), (unsigned long long)(size_t)&db_path);
#endif

    canon_db_t* db = canon_open(db_path, 64, 1);
    CHECK(db != NULL);
    CHECK(strcmp(canon_version(), "0.1.0") == 0);

    CHECK(canon_exec(
              db,
              "CREATE TABLE metrics (id INT64 PRIMARY KEY, code CHAR(12) NOT NULL, temp FLOAT64, active BOOL, ts TIMESTAMP, uid UUID);",
              NULL) == CANON_OK);

    /* Prepared statement + strict binary typed bindings */
    canon_stmt_t* ins = NULL;
    CHECK(canon_prepare(db, "INSERT INTO metrics VALUES (?, ?, ?, ?, ?, ?);", &ins) == CANON_OK);
    CHECK(canon_stmt_param_count(ins) == 6);

    const uint8_t uuid_bytes[16] = {
        0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4,
        0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x01
    };

    /* Check strict TypeMismatch: passing INT64 into BOOL slot (#4) must fail */
    CHECK(canon_bind_int64(ins, 1, 10) == CANON_OK);
    CHECK(canon_bind_char(ins, 2, "sensor-a", 8) == CANON_OK);
    CHECK(canon_bind_double(ins, 3, 24.5) == CANON_OK);
    CHECK(canon_bind_int64(ins, 4, 1) == CANON_OK);
    CHECK(canon_bind_timestamp(ins, 5, 1765000000000000LL) == CANON_OK);
    CHECK(canon_bind_uuid(ins, 6, uuid_bytes) == CANON_OK);
    int has_row = 0;
    CHECK(canon_step(ins, &has_row) == CANON_ERR_TYPE_MISMATCH);

    /* Check strict ValueTooLong: 13 bytes > CHAR(12) */
    CHECK(canon_reset(ins) == CANON_OK);
    CHECK(canon_bind_bool(ins, 4, 1) == CANON_OK);
    CHECK(canon_bind_char(ins, 2, "1234567890123", 13) == CANON_OK);
    CHECK(canon_step(ins, &has_row) == CANON_ERR_VALUE_TOO_LONG);

    /* Valid prepared insert inside explicit C transaction */
    canon_txn_t* txn = NULL;
    CHECK(canon_begin(db, &txn) == CANON_OK);
    CHECK(canon_txn_id(txn) > 0);
    canon_finalize(ins);

    CHECK(canon_prepare_txn(db, txn, "INSERT INTO metrics VALUES (?, ?, ?, ?, ?, ?);", &ins) == CANON_OK);
    CHECK(canon_bind_int64(ins, 1, 10) == CANON_OK);
    CHECK(canon_bind_char(ins, 2, "sensor-a", 8) == CANON_OK);
    CHECK(canon_bind_double(ins, 3, 24.5) == CANON_OK);
    CHECK(canon_bind_bool(ins, 4, 1) == CANON_OK);
    CHECK(canon_bind_timestamp(ins, 5, 1765000000000000LL) == CANON_OK);
    CHECK(canon_bind_uuid(ins, 6, uuid_bytes) == CANON_OK);
    CHECK(canon_step(ins, &has_row) == CANON_OK);
    CHECK(has_row == 0);
    CHECK(canon_affected_rows(ins) == 1);
    canon_finalize(ins);

    CHECK(canon_commit(txn) == CANON_OK);

    /* Streaming typed fetch */
    canon_stmt_t* sel = NULL;
    CHECK(canon_prepare(db, "SELECT id, code, temp, active, ts, uid FROM metrics WHERE id = ?;", &sel) == CANON_OK);
    CHECK(canon_bind_int64(sel, 1, 10) == CANON_OK);
    CHECK(canon_step(sel, &has_row) == CANON_OK);
    CHECK(has_row == 1);
    CHECK(canon_column_count(sel) == 6);
    CHECK(canon_column_type(sel, 0) == CANON_TYPE_INT64);
    CHECK(canon_column_type(sel, 1) == CANON_TYPE_CHAR);
    CHECK(canon_col_int64(sel, 0) == 10);
    size_t clen = 0;
    const char* code = canon_col_char(sel, 1, &clen);
    CHECK(clen == 8 && strcmp(code, "sensor-a") == 0);
    CHECK(canon_col_double(sel, 2) > 24.4 && canon_col_double(sel, 2) < 24.6);
    CHECK(canon_col_bool(sel, 3) == 1);
    CHECK(canon_col_timestamp(sel, 4) == 1765000000000000LL);
    uint8_t got_uuid[16];
    CHECK(canon_col_uuid(sel, 5, got_uuid) == CANON_OK);
    CHECK(memcmp(got_uuid, uuid_bytes, 16) == 0);

    CHECK(canon_step(sel, &has_row) == CANON_OK);
    CHECK(has_row == 0);
    canon_finalize(sel);

    canon_stats_t st;
    CHECK(canon_get_stats(db, &st) == CANON_OK);
    CHECK(st.table_count == 1);
    CHECK(st.index_count == 1);

    /* CLOB & binary BLOB with embedded NUL bytes + exact size getter */
    CHECK(canon_exec(
              db,
              "CREATE TABLE blobs (id INT64 PRIMARY KEY, label CHAR(500) NOT NULL, doc CLOB NOT NULL, raw BLOB NOT NULL);",
              NULL) == CANON_OK);

    canon_stmt_t* bin_ins = NULL;
    CHECK(canon_prepare(db, "INSERT INTO blobs VALUES (?, ?, ?, ?);", &bin_ins) == CANON_OK);
    const char* clob_txt = "Large UTF-8 CLOB payload";
    const uint8_t raw_bin[6] = {0x00, 0x11, 0x22, 0x00, 0xDE, 0xAD};
    CHECK(canon_bind_int64(bin_ins, 1, 7) == CANON_OK);
    CHECK(canon_bind_char(bin_ins, 2, "wide-label", 10) == CANON_OK);
    CHECK(canon_bind_clob(bin_ins, 3, clob_txt, strlen(clob_txt)) == CANON_OK);
    CHECK(canon_bind_blob(bin_ins, 4, raw_bin, sizeof(raw_bin)) == CANON_OK);
    CHECK(canon_step(bin_ins, &has_row) == CANON_OK);
    canon_finalize(bin_ins);

    canon_stmt_t* bin_sel = NULL;
    CHECK(canon_prepare(db, "SELECT doc, raw FROM blobs WHERE id = ?;", &bin_sel) == CANON_OK);
    CHECK(canon_bind_int64(bin_sel, 1, 7) == CANON_OK);
    CHECK(canon_step(bin_sel, &has_row) == CANON_OK);
    CHECK(has_row == 1);
    CHECK(canon_column_type(bin_sel, 0) == CANON_TYPE_CLOB);
    CHECK(canon_column_type(bin_sel, 1) == CANON_TYPE_BLOB);
    CHECK(canon_col_byte_length(bin_sel, 0) == strlen(clob_txt));
    CHECK(canon_col_byte_length(bin_sel, 1) == sizeof(raw_bin));
    size_t out_clob_len = 0, out_blob_len = 0;
    const char* got_clob = canon_col_clob(bin_sel, 0, &out_clob_len);
    const void* got_blob = canon_col_blob(bin_sel, 1, &out_blob_len);
    CHECK(out_clob_len == strlen(clob_txt) && memcmp(got_clob, clob_txt, out_clob_len) == 0);
    CHECK(out_blob_len == sizeof(raw_bin) && memcmp(got_blob, raw_bin, sizeof(raw_bin)) == 0);
    canon_finalize(bin_sel);

    /* Quoted identifier execution + Schema catalog C11 introspection */
    CHECK(canon_exec(db, "SELECT \"id\", \"label\" FROM \"blobs\" WHERE \"id\" = 7;", NULL) == CANON_OK);

    CHECK(canon_exec(db, "CREATE VIEW v_c_metrics AS SELECT id, code FROM metrics;", NULL) == CANON_OK);

    canon_schema_t* schema = NULL;
    CHECK(canon_inspect_schema(db, &schema) == CANON_OK);
    CHECK(canon_schema_table_count(schema) == 2);
    CHECK(canon_schema_view_count(schema) == 1);
    canon_view_info_t vinfo;
    CHECK(canon_schema_view_info(schema, 0, &vinfo) == CANON_OK);
    CHECK(strcmp(vinfo.name, "v_c_metrics") == 0);
    CHECK(strcmp(canon_schema_table_name(schema, 0), "metrics") == 0);
    CHECK(canon_schema_column_count(schema, 0) == 6);
    canon_column_info_t col0;
    CHECK(canon_schema_column_info(schema, 0, 1, &col0) == CANON_OK);
    CHECK(strcmp(col0.name, "code") == 0 && col0.type == CANON_TYPE_CHAR && col0.char_len == 12 && col0.not_null == 1);
    CHECK(canon_schema_index_count(schema) >= 2);
    canon_index_info_t idx0;
    CHECK(canon_schema_index_info(schema, 0, &idx0) == CANON_OK);
    CHECK(idx0.name != NULL && idx0.table_name != NULL && idx0.column_name != NULL);
    canon_free_schema(schema);

    canon_close(db);

    canon_db_t* ro_db = NULL;
    char ro_err_buf[256] = {0};
    CHECK(canon_open_ex(db_path, 64, 1, 1, 0, &ro_db, ro_err_buf, sizeof(ro_err_buf)) == CANON_OK);
    CHECK(canon_exec(ro_db, "SELECT id FROM v_c_metrics;", NULL) == CANON_OK);
    CHECK(canon_exec(ro_db, "INSERT INTO metrics VALUES (99, 'x', 0, true, 0, 'n');", NULL) != CANON_OK);
    canon_close(ro_db);

    char wal_path[520];
    snprintf(wal_path, sizeof(wal_path), "%s.wal", db_path);
    remove(db_path);
    remove(wal_path);

    printf("CanonDB C11 ABI & Driver test passed!\n");
    return 0;
}
