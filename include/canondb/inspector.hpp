#pragma once

#include "canondb/database.hpp"
#include "canondb/types.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace canondb {

struct InspectedFileHeader {
    std::string magic;
    uint32_t version = 0;
    uint32_t page_size = kPageSize;
    uint32_t page_count = 0;
    uint32_t catalog_page_id = kInvalidPageId;
    uint32_t next_table_id = 0;
    uint32_t next_index_id = 0;
    uint32_t free_page_head = kInvalidPageId;
    uint64_t next_txn_id = 0;
    uint64_t checkpoint_lsn = 0;
    uint32_t stored_crc32 = 0;
    uint32_t computed_crc32 = 0;
    bool crc_valid = false;
    uint64_t file_size_bytes = 0;
    uint32_t header_struct_bytes = 0;
};

struct InspectedIndexInfo {
    uint32_t index_id = 0;
    std::string name;
    uint32_t table_id = 0;
    std::string table_name;
    uint16_t col_idx = 0;
    std::string col_name;
    std::vector<uint16_t> col_idxs;
    std::vector<std::string> col_names;
    ColumnType key_type = ColumnType::Int64;
    uint16_t key_bytes = 0;
    uint32_t root_page_id = kInvalidPageId;
    bool is_unique = false;
};

struct InspectedTableInfo {
    TableSchema schema;
    uint32_t first_page_id = kInvalidPageId;
    uint32_t last_page_id = kInvalidPageId;
    uint32_t page_count = 0;
    uint64_t total_slots_occupied = 0;
    uint64_t total_slots_capacity = 0;
};

struct InspectedViewInfo {
    std::string name;
    std::string select_sql;
};

struct InspectedSchema {
    uint32_t next_table_id = 1;
    uint32_t next_index_id = 1;
    std::vector<InspectedTableInfo> tables;
    std::vector<InspectedIndexInfo> indexes;
    std::vector<InspectedViewInfo> views;
    std::vector<uint64_t> active_txn_ids;
};

struct InspectedPageSummary {
    uint32_t page_id = 0;
    uint8_t page_type = 0;
    std::string page_type_name;
    uint32_t table_id = 0;
    std::string table_name;
    uint32_t next_page_id = kInvalidPageId;
    uint32_t prev_page_id = kInvalidPageId;
    uint16_t row_stride = 0;
    uint16_t capacity = 0;
    uint16_t alive_count = 0;
    uint16_t key_count = 0;
    uint16_t max_keys = 0;
    bool is_leaf = false;
    double usage_percent = 0.0;
    bool in_buffer_pool = false;
    bool is_dirty = false;
};

struct InspectedByteRange {
    uint16_t start_offset = 0;
    uint16_t end_offset = 0; // exclusive
    std::string category;    // "file_header" | "header" | "bitmap" | "mvcc" | "null_bitmap" | "column" | "btree_entry" | "catalog_payload" | "padding"
    std::string label;
    std::string detail;
};

struct InspectedTupleSlot {
    uint16_t slot_idx = 0;
    bool occupied = false;
    uint16_t offset = 0;
    uint64_t xmin = 0;
    uint64_t xmax = 0;
    uint32_t prev_page_id = kInvalidPageId;
    uint16_t prev_slot_idx = 0;
    uint16_t flags = 0;
    std::vector<bool> null_cols;
    std::vector<std::string> formatted_values;
    std::string mvcc_status; // "live" | "deleted" | "uncommitted" | "empty"
};

struct InspectedPageDetail {
    InspectedPageSummary summary;
    std::vector<uint8_t> raw_bytes; // Always 8,192 bytes when successful
    std::vector<InspectedByteRange> byte_ranges;
    std::vector<InspectedTupleSlot> tuple_slots;
    uint32_t crc32_stored = 0;
    uint32_t crc32_computed = 0;
    bool has_page_crc = false;
    bool page_crc_valid = false;
};

struct InspectedBTreeEntry {
    uint16_t idx = 0;
    std::string key_display;
    uint32_t rid_page_id = kInvalidPageId;
    uint16_t rid_slot_idx = 0;
    uint32_t right_child = kInvalidPageId;
};

struct InspectedBTreeNode {
    uint32_t page_id = kInvalidPageId;
    bool is_leaf = true;
    uint16_t key_size = 0;
    uint16_t key_count = 0;
    uint16_t max_keys = 0;
    uint32_t next_leaf = kInvalidPageId;
    uint32_t child0 = kInvalidPageId;
    std::vector<uint32_t> children_page_ids;
    std::vector<InspectedBTreeEntry> entries;
};

struct InspectedBTree {
    std::string index_name;
    std::string table_name;
    std::string col_name;
    std::vector<uint16_t> col_idxs;
    std::vector<std::string> col_names;
    ColumnType key_type = ColumnType::Int64;
    uint16_t key_bytes = 0;
    bool is_unique = false;
    uint32_t root_page_id = kInvalidPageId;
    uint32_t height = 0;
    uint32_t total_nodes = 0;
    uint64_t total_entries = 0;
    std::vector<InspectedBTreeNode> nodes;
};

struct InspectedWalFrame {
    uint32_t index = 0;
    uint64_t file_offset = 0;
    uint32_t frame_bytes = 0;
    uint32_t payload_len = 0;
    uint32_t expected_crc32 = 0;
    uint32_t computed_crc32 = 0;
    bool crc_valid = false;
    bool in_pending_buffer = false;
    uint64_t lsn = 0;
    uint64_t txn_id = 0;
    std::string type_name;
    uint32_t page_id = kInvalidPageId;
    uint16_t offset = 0;
    uint16_t data_len = 0;
    /// Spec 3.2: 9, 17 or 25 depending on the two omission bits below.
    uint16_t meta_len = 0;
    /// lsn was not stored in this frame; it is the previous frame's lsn + 1.
    bool lsn_implied = false;
    /// txn_id was not stored in this frame; it is the previous frame's.
    bool txn_implied = false;
    std::string old_hex_preview;
    std::string new_hex_preview;
};

struct InspectedWalReport {
    std::string wal_path;
    bool exists = false;
    uint64_t file_size_bytes = 0;
    std::string magic;
    uint32_t version = 0;
    bool header_valid = false;
    uint64_t flushed_lsn = 0;
    uint64_t next_lsn = 1;
    uint64_t pending_buffer_bytes = 0;
    bool corrupt_tail_detected = false;
    std::vector<InspectedWalFrame> frames;
};

struct InspectedBufferFrame {
    size_t frame_id = 0;
    uint32_t page_id = kInvalidPageId;
    uint8_t page_type = 0;
    std::string page_type_name;
    uint32_t pin_count = 0;
    bool is_dirty = false;
    bool ref_bit = false;
};

struct InspectedBufferPool {
    size_t pool_pages = 0;
    size_t clock_hand = 0;
    uint64_t hits = 0;
    uint64_t misses = 0;
    uint64_t evictions = 0;
    double hit_ratio = 0.0;
    std::vector<InspectedBufferFrame> frames;
};

/// Read-only binary & MVCC inspection API for Canon Studio and diagnostics.
class DatabaseInspector {
public:
    [[nodiscard]] static Result<InspectedFileHeader> InspectFileHeader(const Database& db);
    [[nodiscard]] static Result<InspectedSchema> InspectSchema(const Database& db);
    [[nodiscard]] static Result<std::vector<InspectedPageSummary>> InspectPages(const Database& db);
    [[nodiscard]] static Result<InspectedPageDetail> InspectPage(const Database& db, uint32_t page_id);
    [[nodiscard]] static Result<InspectedBTree> InspectBTree(const Database& db, std::string_view index_name);
    [[nodiscard]] static Result<InspectedWalReport> InspectWal(const Database& db);
    [[nodiscard]] static Result<InspectedBufferPool> InspectBufferPool(const Database& db);
};

} // namespace canondb
