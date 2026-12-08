#!/usr/bin/env python3
"""Independent binary verifier for CanonDB .cdb and .cdb.wal files.

Written strictly from docs/SPECIFICATION.md without consulting C++ struct
definitions, to verify that the specification completely and accurately
describes the on-disk format emitted by CanonDB.
"""

import argparse
import json
import os
import shutil
import struct
import subprocess
import sys
import tempfile
import time
import zlib
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Set, Tuple

PAGE_SIZE = 8192
INVALID_PAGE_ID = 0xFFFFFFFF
INVALID_TXN_ID = 0

PAGE_TYPES = {
    0: "Invalid",
    1: "FileHeader",
    2: "Catalog",
    3: "TupleData",
    4: "BTreeInternal",
    5: "BTreeLeaf",
    6: "Free",
    7: "LobData",
}

COL_TYPES = {
    1: "INT32",
    2: "INT64",
    3: "UINT64",
    4: "FLOAT64",
    5: "BOOL",
    6: "TIMESTAMP",
    7: "UUID",
    8: "CHAR",
    9: "CLOB",
    10: "BLOB",
}

WAL_TYPES = {
    1: "BeginTxn",
    2: "CommitTxn",
    3: "AbortTxn",
    4: "PageDelta",
    5: "Checkpoint",
    6: "PageInit",
    7: "FreePage",
    8: "BTreeLeafInsert",
    9: "BTreeLeafDelete",
    10: "SlotInsert",
    11: "PageZeroFill",
    12: "PageImage",
}

# Spec 2.5: 인덱스 키는 리틀엔디언 원본 그대로이므로 memcmp 순서가 논리
# 순서와 다릅니다. 그래서 리프 논리 레코드는 파트별 타입을 함께 싣습니다.
# 값은 타입 코드 -> 고정 폭. CHAR(8)만 2 + N 으로 가변입니다.
KEY_PART_FIXED_WIDTH = {1: 4, 2: 8, 3: 8, 4: 8, 5: 1, 6: 8, 7: 16}
MAX_INDEXABLE_KEY_BYTES = 256
MAX_CHAR_LEN = 4000

LOB_CHUNK_CAPACITY = 8172
CATALOG_CHUNK_CAPACITY = 8172


def crc32_ieee(data: bytes) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


def u16_le(buf: bytes, off: int) -> int:
    return struct.unpack_from("<H", buf, off)[0]


def u32_le(buf: bytes, off: int) -> int:
    return struct.unpack_from("<I", buf, off)[0]


def u64_le(buf: bytes, off: int) -> int:
    return struct.unpack_from("<Q", buf, off)[0]


def storage_bytes_for_col(col_type: int, char_len: int) -> int:
    fixed = {
        1: 4,
        2: 8,
        3: 8,
        4: 8,
        5: 1,
        6: 8,
        7: 16,
        9: 20,
        10: 20,
    }
    if col_type in fixed:
        return fixed[col_type]
    if col_type == 8:
        return 2 + char_len
    raise ValueError(f"Unknown ColumnType code {col_type}")


@dataclass
class ColumnDef:
    name: str
    col_type: int
    flags: int
    char_len: int
    storage_bytes: int
    byte_offset: int

    @property
    def type_name(self) -> str:
        name = COL_TYPES.get(self.col_type, f"UNKNOWN({self.col_type})")
        return f"CHAR({self.char_len})" if self.col_type == 8 else name

    @property
    def not_null(self) -> bool:
        return bool(self.flags & 0x01)

    @property
    def primary_key(self) -> bool:
        return bool(self.flags & 0x02)

    @property
    def unique(self) -> bool:
        return bool(self.flags & 0x04)


@dataclass
class TableSchema:
    table_id: int
    first_page_id: int
    last_page_id: int
    name: str
    columns: List[ColumnDef]
    null_bitmap_bytes: int
    payload_bytes: int
    row_stride: int


@dataclass
class IndexSchema:
    index_id: int
    table_id: int
    col_idx: int
    key_type: int
    is_unique: bool
    key_bytes: int
    root_page_id: int
    name: str
    col_idxs: List[int]
    key_parts: List[Tuple[int, int]]


@dataclass
class FileHeader:
    magic: str
    version: int
    page_size: int
    page_count: int
    catalog_page_id: int
    next_table_id: int
    next_index_id: int
    free_page_head: int
    next_txn_id: int
    checkpoint_lsn: int
    crc32: int
    crc_valid: bool


def parse_file_header(page0: bytes, warnings: List[str]) -> FileHeader:
    magic_bytes = page0[0:4]
    if magic_bytes != b"CNDB":
        raise ValueError(f"Invalid .cdb magic: {magic_bytes!r}")
    version = u32_le(page0, 4)
    page_size = u32_le(page0, 8)
    if page_size != PAGE_SIZE:
        raise ValueError(f"Unexpected page_size={page_size}, expected {PAGE_SIZE}")
    page_count = u32_le(page0, 12)
    catalog_page_id = u32_le(page0, 16)
    next_table_id = u32_le(page0, 20)
    next_index_id = u32_le(page0, 24)
    free_page_head = u32_le(page0, 28)
    next_txn_id = u64_le(page0, 32)
    checkpoint_lsn = u64_le(page0, 40)
    crc32_val = u32_le(page0, 48)
    struct_pad = page0[52:56]
    if struct_pad != b"\x00\x00\x00\x00":
        warnings.append(f"Page 0 +52..55 struct padding non-zero: {struct_pad.hex()}")

    buf = bytearray(page0[:56])
    buf[48:52] = b"\x00\x00\x00\x00"
    computed_crc = crc32_ieee(bytes(buf))
    crc_valid = (computed_crc == crc32_val)
    if not crc_valid:
        raise ValueError(
            f"FileHeader CRC mismatch: stored=0x{crc32_val:08x}, computed=0x{computed_crc:08x}"
        )

    return FileHeader(
        magic="CNDB",
        version=version,
        page_size=page_size,
        page_count=page_count,
        catalog_page_id=catalog_page_id,
        next_table_id=next_table_id,
        next_index_id=next_index_id,
        free_page_head=free_page_head,
        next_txn_id=next_txn_id,
        checkpoint_lsn=checkpoint_lsn,
        crc32=crc32_val,
        crc_valid=crc_valid,
    )


def read_len2_str(blob: bytes, off: int) -> Tuple[str, int]:
    ln = u16_le(blob, off)
    off += 2
    s = blob[off : off + ln].decode("utf-8")
    return s, off + ln


def parse_catalog(
    raw: bytes, hdr: FileHeader, used_pages: Dict[int, str]
) -> Tuple[int, int, List[TableSchema], List[IndexSchema], List[int],
           Dict[int, int], Dict[int, Tuple[int, int, int]]]:
    cat_pages: List[int] = []
    if hdr.catalog_page_id == INVALID_PAGE_ID:
        return 1, 1, [], [], cat_pages, {}, {}

    chunks: List[bytes] = []
    expected_total: Optional[int] = None
    cur = hdr.catalog_page_id
    visited: Set[int] = set()
    while cur != INVALID_PAGE_ID:
        if cur in visited:
            raise ValueError(f"Cycle detected in Catalog page chain at page {cur}")
        if cur >= hdr.page_count:
            raise ValueError(f"Catalog page {cur} out of range (page_count={hdr.page_count})")
        visited.add(cur)
        cat_pages.append(cur)
        if cur in used_pages:
            raise ValueError(f"Page {cur} double-claimed as Catalog and {used_pages[cur]}")
        used_pages[cur] = "Catalog"

        p = raw[cur * PAGE_SIZE : (cur + 1) * PAGE_SIZE]
        ptype = p[0]
        if ptype != 2:
            raise ValueError(f"Catalog page {cur} has page_type={ptype}, expected 2")
        next_pg = u32_le(p, 4)
        chunk_bytes = u32_le(p, 8)
        total_bytes = u32_le(p, 12)
        stored_crc = u32_le(p, 16)
        if chunk_bytes > CATALOG_CHUNK_CAPACITY:
            raise ValueError(f"Catalog page {cur} chunk_bytes={chunk_bytes} > {CATALOG_CHUNK_CAPACITY}")
        payload = p[20 : 20 + chunk_bytes]
        calc_crc = crc32_ieee(payload)
        if calc_crc != stored_crc:
            raise ValueError(
                f"Catalog page {cur} CRC mismatch: stored=0x{stored_crc:08x}, computed=0x{calc_crc:08x}"
            )
        if expected_total is None:
            expected_total = total_bytes
        elif expected_total != total_bytes:
            raise ValueError(f"Catalog page {cur} total_bytes={total_bytes} != {expected_total}")
        chunks.append(payload)
        cur = next_pg

    blob = b"".join(chunks)
    if expected_total is not None and len(blob) != expected_total:
        raise ValueError(f"Catalog total_bytes={expected_total}, actual assembled={len(blob)}")

    off = 0
    cat_next_table_id = u32_le(blob, off); off += 4
    cat_next_index_id = u32_le(blob, off); off += 4
    table_count = u32_le(blob, off); off += 4

    tables: List[TableSchema] = []
    for _ in range(table_count):
        table_id = u32_le(blob, off); off += 4
        first_page_id = u32_le(blob, off); off += 4
        last_page_id = u32_le(blob, off); off += 4
        tname, off = read_len2_str(blob, off)
        col_count = u16_le(blob, off); off += 2

        null_bitmap_bytes = (col_count + 7) // 8
        cols: List[ColumnDef] = []
        payload_off = 0
        payload_bytes = 0
        for _c in range(col_count):
            cname, off = read_len2_str(blob, off)
            ctype = blob[off]; off += 1
            cflags = blob[off]; off += 1
            char_len = u16_le(blob, off); off += 2
            sbytes = storage_bytes_for_col(ctype, char_len)
            cols.append(
                ColumnDef(
                    name=cname,
                    col_type=ctype,
                    flags=cflags,
                    char_len=char_len,
                    storage_bytes=sbytes,
                    byte_offset=payload_off,
                )
            )
            payload_off += sbytes
            payload_bytes += sbytes

        row_stride = 24 + null_bitmap_bytes + payload_bytes
        tables.append(
            TableSchema(
                table_id=table_id,
                first_page_id=first_page_id,
                last_page_id=last_page_id,
                name=tname,
                columns=cols,
                null_bitmap_bytes=null_bitmap_bytes,
                payload_bytes=payload_bytes,
                row_stride=row_stride,
            )
        )

    tables_by_id = {t.table_id: t for t in tables}
    index_count = u32_le(blob, off); off += 4
    indexes: List[IndexSchema] = []
    for _ in range(index_count):
        index_id = u32_le(blob, off); off += 4
        table_id = u32_le(blob, off); off += 4
        col_idx = u16_le(blob, off); off += 2
        key_type = blob[off]; off += 1
        is_unique = bool(blob[off]); off += 1
        key_bytes = u16_le(blob, off); off += 2
        root_page_id = u32_le(blob, off); off += 4
        iname, off = read_len2_str(blob, off)
        tbl = tables_by_id.get(table_id)
        if tbl and col_idx < len(tbl.columns):
            kparts = [(tbl.columns[col_idx].col_type, tbl.columns[col_idx].storage_bytes)]
        else:
            kparts = [(key_type, key_bytes)]
        indexes.append(
            IndexSchema(
                index_id=index_id,
                table_id=table_id,
                col_idx=col_idx,
                key_type=key_type,
                is_unique=is_unique,
                key_bytes=key_bytes,
                root_page_id=root_page_id,
                name=iname,
                col_idxs=[col_idx],
                key_parts=kparts,
            )
        )

    # Optional composite-index column lists ("CMPX" = 0x434D5058 LE)
    if off + 8 <= len(blob) and u32_le(blob, off) == 0x434D5058:
        off += 4
        comp_cnt = u32_le(blob, off); off += 4
        idx_by_id = {im.index_id: im for im in indexes}
        for _ in range(comp_cnt):
            iid = u32_le(blob, off); off += 4
            ncols = u16_le(blob, off); off += 2
            cidxs = []
            for _j in range(ncols):
                cidxs.append(u16_le(blob, off)); off += 2
            im = idx_by_id.get(iid)
            if im is not None:
                im.col_idxs = cidxs
                tbl = tables_by_id.get(im.table_id)
                if tbl:
                    im.key_parts = [(tbl.columns[c].col_type, tbl.columns[c].storage_bytes) for c in cidxs]

    # Optional foreign-key definitions ("FKEY" = 0x464B4559 LE)
    if off + 8 <= len(blob) and u32_le(blob, off) == 0x464B4559:
        off += 4
        fk_cnt = u32_le(blob, off); off += 4
        for _ in range(fk_cnt):
            _tid = u32_le(blob, off); off += 4
            _cidx = u16_le(blob, off); off += 2
            _rtid = u32_le(blob, off); off += 4
            _rcidx = u16_le(blob, off); off += 2
            _, off = read_len2_str(blob, off)
            _, off = read_len2_str(blob, off)
            _, off = read_len2_str(blob, off)

    # Optional FK ON DELETE rules ("FKOD" = 0x464B4F44 LE)
    if off + 8 <= len(blob) and u32_le(blob, off) == 0x464B4F44:
        off += 4
        fk_rule_cnt = u32_le(blob, off); off += 4
        for _ in range(fk_rule_cnt):
            _tid = u32_le(blob, off); off += 4
            _fi = u16_le(blob, off); off += 2
            _rule = blob[off]; off += 1

    # Optional column DEFAULT expressions ("CDEF" = 0x43444546 LE)
    if off + 8 <= len(blob) and u32_le(blob, off) == 0x43444546:
        off += 4
        cdef_cnt = u32_le(blob, off); off += 4
        for _ in range(cdef_cnt):
            _tid = u32_le(blob, off); off += 4
            _ci = u16_le(blob, off); off += 2
            _, off = read_len2_str(blob, off)

    # Optional CHECK constraints ("CHKC" = 0x43484B43 LE)
    if off + 8 <= len(blob) and u32_le(blob, off) == 0x43484B43:
        off += 4
        chk_cnt = u32_le(blob, off); off += 4
        for _ in range(chk_cnt):
            _tid = u32_le(blob, off); off += 4
            _, off = read_len2_str(blob, off)
            _, off = read_len2_str(blob, off)

    # Optional persistent VIEW definitions ("VIEW" = 0x56494557 LE)
    if off + 8 <= len(blob) and u32_le(blob, off) == 0x56494557:
        off += 4
        view_cnt = u32_le(blob, off); off += 4
        for _ in range(view_cnt):
            _, off = read_len2_str(blob, off)
            _, off = read_len2_str(blob, off)

    # 선택 구역: 표 통계 ("TSTA" = 0x54535441 LE). `ANALYZE` 나 `VACUUM` 이 한
    # 번도 돈 적 없는 파일에는 나타나지 않습니다. 명세 2.2 를 읽고 그대로 다시
    # 구현한 것입니다 -- 구역은 적힌 순서대로 엿보아(peek) 소비하고, 새 구역은
    # 반드시 맨 뒤에 붙습니다.
    table_stats: Dict[int, int] = {}
    if off + 8 <= len(blob) and u32_le(blob, off) == 0x54535441:
        off += 4
        tstat_cnt = u32_le(blob, off); off += 4
        for _ in range(tstat_cnt):
            if off + 12 > len(blob):
                raise ValueError("Truncated TSTA entry in catalog blob")
            tid = u32_le(blob, off); off += 4
            table_stats[tid] = u64_le(blob, off); off += 8

    # 선택 구역: 인덱스 통계 ("ISTA" = 0x49535441 LE).
    index_stats: Dict[int, Tuple[int, int, int]] = {}
    if off + 8 <= len(blob) and u32_le(blob, off) == 0x49535441:
        off += 4
        istat_cnt = u32_le(blob, off); off += 4
        for _ in range(istat_cnt):
            if off + 28 > len(blob):
                raise ValueError("Truncated ISTA entry in catalog blob")
            iid = u32_le(blob, off); off += 4
            entry_count = u64_le(blob, off); off += 8
            ndv = u64_le(blob, off); off += 8
            null_count = u64_le(blob, off); off += 8
            index_stats[iid] = (entry_count, ndv, null_count)

    # 통계가 담겨 있으면 그 자체로 모순이 없는지 봅니다. 통계는 계획을 돕는
    # 값이라 데이터와 어긋나도 답이 틀리지는 않지만(오래된 값일 수 있습니다),
    # 아래 둘은 **어떤 시점에도 성립할 수 없는** 조합이라 직렬화 오류입니다.
    for iid, (entry_count, ndv, null_count) in index_stats.items():
        if ndv > entry_count:
            raise ValueError(
                f"Index {iid} stats: ndv={ndv} exceeds entry_count={entry_count}"
            )
        if entry_count > 0 and ndv == 0:
            raise ValueError(
                f"Index {iid} stats: entry_count={entry_count} but ndv=0"
            )

    # 통계는 자기가 가리키는 표/인덱스가 같은 blob 안에 있어야 합니다. 없다면
    # `DROP` 이 통계를 데려가지 못한 것이고, 그건 새는 자리입니다.
    known_tids = {t.table_id for t in tables}
    for tid in sorted(table_stats):
        if tid not in known_tids:
            raise ValueError(f"TSTA holds stats for table_id={tid}, which the catalog does not define")
    known_iids = {i.index_id for i in indexes}
    for iid in sorted(index_stats):
        if iid not in known_iids:
            raise ValueError(f"ISTA holds stats for index_id={iid}, which the catalog does not define")

    if off != len(blob):
        raise ValueError(f"Catalog blob trailing unconsumed bytes: parsed={off}, total={len(blob)}")

    return cat_next_table_id, cat_next_index_id, tables, indexes, cat_pages, table_stats, index_stats


def read_lob_chain(
    raw: bytes,
    page_count: int,
    first_page_id: int,
    byte_length: int,
    expected_crc: int,
    expected_kind: int,
    used_pages: Dict[int, str],
    owner_desc: str,
) -> bytes:
    if byte_length == 0:
        if first_page_id != INVALID_PAGE_ID:
            raise ValueError(f"{owner_desc}: empty LOB has first_page_id={first_page_id}, expected INVALID")
        return b""
    if first_page_id == INVALID_PAGE_ID:
        raise ValueError(f"{owner_desc}: non-empty LOB ({byte_length}B) has INVALID first_page_id")

    chunks: List[bytes] = []
    cur = first_page_id
    visited: Set[int] = set()
    while cur != INVALID_PAGE_ID:
        if cur in visited:
            raise ValueError(f"{owner_desc}: cycle detected in LobData chain at page {cur}")
        if cur >= page_count:
            raise ValueError(f"{owner_desc}: LobData page {cur} >= page_count {page_count}")
        visited.add(cur)
        if cur in used_pages and not used_pages[cur].startswith("LobData("):
            raise ValueError(f"Page {cur} double-claimed as {used_pages[cur]} and LobData({owner_desc})")
        used_pages[cur] = f"LobData({owner_desc})"

        p = raw[cur * PAGE_SIZE : (cur + 1) * PAGE_SIZE]
        ptype = p[0]
        if ptype != 7:
            raise ValueError(f"LobData page {cur} has page_type={ptype}, expected 7")
        lob_kind = p[1]
        if lob_kind != expected_kind:
            raise ValueError(f"LobData page {cur} has lob_kind={lob_kind}, expected {expected_kind}")
        next_pg = u32_le(p, 4)
        chunk_bytes = u32_le(p, 8)
        chunk_crc = u32_le(p, 12)
        if chunk_bytes == 0 or chunk_bytes > LOB_CHUNK_CAPACITY:
            raise ValueError(f"LobData page {cur} invalid chunk_bytes={chunk_bytes}")
        chunk = p[20 : 20 + chunk_bytes]
        calc_chunk_crc = crc32_ieee(chunk)
        if calc_chunk_crc != chunk_crc:
            raise ValueError(
                f"LobData page {cur} chunk CRC mismatch: stored=0x{chunk_crc:08x}, calc=0x{calc_chunk_crc:08x}"
            )
        chunks.append(chunk)
        cur = next_pg

    full = b"".join(chunks)
    if len(full) != byte_length:
        raise ValueError(f"{owner_desc}: LOB byte_length mismatch spec={byte_length}, actual={len(full)}")
    calc_full_crc = crc32_ieee(full)
    if calc_full_crc != expected_crc:
        raise ValueError(
            f"{owner_desc}: full LOB CRC mismatch stored=0x{expected_crc:08x}, calc=0x{calc_full_crc:08x}"
        )
    if expected_kind == 9:
        full.decode("utf-8")
    return full


def decode_scalar_bytes(col_type: int, b: bytes, char_len: int = 0) -> Any:
    if col_type == 1:
        return struct.unpack("<i", b)[0]
    if col_type == 2:
        return struct.unpack("<q", b)[0]
    if col_type == 3:
        return struct.unpack("<Q", b)[0]
    if col_type == 4:
        return struct.unpack("<d", b)[0]
    if col_type == 5:
        if b[0] not in (0, 1):
            raise ValueError(f"Invalid BOOL byte 0x{b[0]:02x}")
        return bool(b[0])
    if col_type == 6:
        return struct.unpack("<q", b)[0]
    if col_type == 7:
        hx = b.hex()
        return f"{hx[0:8]}-{hx[8:12]}-{hx[12:16]}-{hx[16:20]}-{hx[20:32]}"
    if col_type == 8:
        ln = u16_le(b, 0)
        if char_len and ln > char_len:
            raise ValueError(f"CHAR({char_len}) prefix len={ln} exceeds limit")
        return b[2 : 2 + ln].decode("utf-8")
    raise ValueError(f"Unsupported scalar col_type={col_type}")


def decode_column_value(
    col: ColumnDef,
    payload_bytes: bytes,
    raw: bytes,
    page_count: int,
    used_pages: Dict[int, str],
    owner_desc: str,
) -> Any:
    b = payload_bytes[col.byte_offset : col.byte_offset + col.storage_bytes]
    if col.col_type == 6:
        return {"timestamp_epoch_us": decode_scalar_bytes(6, b)}
    if col.col_type in (1, 2, 3, 4, 5, 7, 8):
        return decode_scalar_bytes(col.col_type, b, col.char_len)
    if col.col_type in (9, 10):
        first_pg = u32_le(b, 0)
        byte_len = u64_le(b, 4)
        crc_val = u32_le(b, 12)
        lob_flags = u32_le(b, 16)
        if (lob_flags & 1) != 0 and first_pg == INVALID_PAGE_ID:
            return {"lob": "CLOB" if col.col_type == 9 else "BLOB", "reclaimed": True, "bytes": byte_len, "crc32": crc_val}
        data = read_lob_chain(
            raw, page_count, first_pg, byte_len, crc_val, col.col_type, used_pages, f"{owner_desc}.{col.name}"
        )
        if col.col_type == 9:
            return {"lob": "CLOB", "bytes": byte_len, "crc32": crc_val, "text": data.decode("utf-8")}
        return {"lob": "BLOB", "bytes": byte_len, "crc32": crc_val, "hex_prefix": data[:16].hex()}
    raise ValueError(f"Unsupported col_type={col.col_type}")


def parse_tables_data(
    raw: bytes,
    hdr: FileHeader,
    tables: List[TableSchema],
    used_pages: Dict[int, str],
    warnings: List[str],
    page_summaries: Dict[int, Dict[str, Any]],
) -> Dict[str, Any]:
    results: Dict[str, Any] = {}
    for tbl in tables:
        pages_visited: List[int] = []
        tuples: List[Dict[str, Any]] = []
        cur = tbl.first_page_id
        prev_expected = INVALID_PAGE_ID
        visited_set: Set[int] = set()
        while cur != INVALID_PAGE_ID:
            if cur in visited_set:
                raise ValueError(f"Table {tbl.name}: cycle in TupleData chain at page {cur}")
            if cur >= hdr.page_count:
                raise ValueError(f"Table {tbl.name}: page {cur} >= page_count {hdr.page_count}")
            visited_set.add(cur)
            pages_visited.append(cur)
            if cur in used_pages:
                raise ValueError(f"Page {cur} double-claimed as {used_pages[cur]} and TupleData({tbl.name})")
            used_pages[cur] = f"TupleData({tbl.name})"

            p = raw[cur * PAGE_SIZE : (cur + 1) * PAGE_SIZE]
            ptype = p[0]
            if ptype != 3:
                raise ValueError(f"Table {tbl.name} page {cur} has page_type={ptype}, expected 3")
            owner_tid = u32_le(p, 4)
            if owner_tid != tbl.table_id:
                raise ValueError(f"TupleData page {cur} table_id={owner_tid} != {tbl.table_id}")
            self_pg = u32_le(p, 16)
            if self_pg != cur:
                raise ValueError(f"TupleData page {cur} self page_id={self_pg} != {cur}")
            next_pg = u32_le(p, 20)
            prev_pg = u32_le(p, 24)
            if prev_pg != prev_expected:
                warnings.append(
                    f"Table {tbl.name} page {cur} prev_page_id={prev_pg} != expected {prev_expected}"
                )
            row_stride = u16_le(p, 28)
            capacity = u16_le(p, 30)
            alive_count = u16_le(p, 32)
            bitmap_bytes = u16_le(p, 34)
            if row_stride != tbl.row_stride:
                raise ValueError(
                    f"TupleData page {cur} row_stride={row_stride} != schema row_stride={tbl.row_stride}"
                )
            expected_bmap = (capacity + 7) // 8
            if bitmap_bytes != expected_bmap:
                raise ValueError(
                    f"TupleData page {cur} bitmap_bytes={bitmap_bytes} != ceil({capacity}/8)={expected_bmap}"
                )
            if bitmap_bytes + capacity * row_stride > 8152:
                raise ValueError(f"TupleData page {cur} exceeds 8152 payload capacity")

            page_summaries[cur] = {
                "page_id": cur,
                "page_type": 3,
                "table_id": tbl.table_id,
                "next_page_id": None if next_pg == INVALID_PAGE_ID else next_pg,
                "prev_page_id": None if prev_pg == INVALID_PAGE_ID else prev_pg,
                "row_stride": row_stride,
                "capacity": capacity,
                "alive_count": alive_count,
            }

            occ_indices = []
            for s in range(capacity):
                if p[40 + (s >> 3)] & (1 << (s & 7)):
                    occ_indices.append(s)
            occ_set = set(occ_indices)
            if len(occ_indices) != alive_count:
                raise ValueError(
                    f"TupleData page {cur} alive_count={alive_count} != occupied bitmap bits={len(occ_indices)}"
                )

            # 명세 2.3 "빈 슬롯 불변식": 점유 비트가 0 인 슬롯의 본문은 전부
            # 0x00 이어야 합니다. 이 불변식이 있어서 SlotInsert 가 변경 전
            # 이미지를 싣지 않고도 되돌릴 수 있습니다(명세 3.2). 깨져 있으면
            # 되돌린 삽입의 바이트가 남아 있다는 뜻이고, 외부 파서가 그
            # 슬롯의 LobRef 를 해석하면 이미 회수된 페이지를 가리킵니다.
            for s in range(capacity):
                if s in occ_set:
                    continue
                soff = 40 + bitmap_bytes + s * row_stride
                if any(p[soff : soff + row_stride]):
                    nz = next(
                        i for i in range(row_stride) if p[soff + i] != 0
                    )
                    raise ValueError(
                        f"TupleData page {cur} slot {s} is unoccupied but its body is not "
                        f"zero-filled (first non-zero byte at slot offset {nz})"
                    )

            for s in occ_indices:
                soff = 40 + bitmap_bytes + s * row_stride
                slot = p[soff : soff + row_stride]
                xmin = u64_le(slot, 0)
                xmax = u64_le(slot, 8)
                mvcc_prev_pg = u32_le(slot, 16)
                mvcc_prev_slot = u16_le(slot, 20)
                null_bmap = slot[24 : 24 + tbl.null_bitmap_bytes]
                row_payload = slot[24 + tbl.null_bitmap_bytes :]
                vals: Dict[str, Any] = {}
                for ci, col in enumerate(tbl.columns):
                    is_null = bool(null_bmap[ci >> 3] & (1 << (ci & 7)))
                    if is_null:
                        vals[col.name] = None
                    else:
                        vals[col.name] = decode_column_value(
                            col,
                            row_payload,
                            raw,
                            hdr.page_count,
                            used_pages,
                            f"{tbl.name}@({cur},{s})",
                        )
                tuples.append(
                    {
                        "page_id": cur,
                        "slot_idx": s,
                        "xmin": xmin,
                        "xmax": xmax,
                        "prev_rid": None if mvcc_prev_pg == INVALID_PAGE_ID else [mvcc_prev_pg, mvcc_prev_slot],
                        "values": vals,
                    }
                )
            prev_expected = cur
            cur = next_pg

        if tbl.last_page_id != INVALID_PAGE_ID and pages_visited and pages_visited[-1] != tbl.last_page_id:
            warnings.append(
                f"Table {tbl.name} last_page_id={tbl.last_page_id} != tail page {pages_visited[-1]}"
            )

        results[tbl.name] = {
            "table_id": tbl.table_id,
            "row_stride": tbl.row_stride,
            "pages": pages_visited,
            "occupied_slots": len(tuples),
            "tuples": tuples,
        }
    return results


def decode_btree_sort_key(key_parts: List[Tuple[int, int]], raw_key: bytes) -> Any:
    parts: List[Any] = []
    off = 0
    for kt, kb in key_parts:
        chunk = raw_key[off : off + kb]
        off += kb
        if kt == 5:
            parts.append(int(chunk[0] != 0))
        elif kt in (1, 2, 3, 4, 6):
            parts.append(decode_scalar_bytes(kt, chunk))
        elif kt == 8:
            ln = u16_le(chunk, 0)
            parts.append(chunk[2 : 2 + ln])
        else:
            parts.append(chunk)
    return tuple(parts)


def parse_btree_indexes(
    raw: bytes,
    hdr: FileHeader,
    indexes: List[IndexSchema],
    used_pages: Dict[int, str],
    page_summaries: Dict[int, Dict[str, Any]],
) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for idx in indexes:
        node_pages: List[int] = []
        leaf_chain: List[int] = []
        total_leaf_entries = 0
        nodes_detail: List[Dict[str, Any]] = []

        if idx.root_page_id != INVALID_PAGE_ID:
            queue = [idx.root_page_id]
            visited: Set[int] = set()
            while queue:
                pg = queue.pop(0)
                if pg in visited:
                    raise ValueError(f"Index {idx.name}: cycle at node page {pg}")
                if pg >= hdr.page_count:
                    raise ValueError(f"Index {idx.name}: node page {pg} >= page_count {hdr.page_count}")
                visited.add(pg)
                node_pages.append(pg)
                if pg in used_pages:
                    raise ValueError(f"Page {pg} double-claimed as {used_pages[pg]} and BTree({idx.name})")
                used_pages[pg] = f"BTree({idx.name})"

                p = raw[pg * PAGE_SIZE : (pg + 1) * PAGE_SIZE]
                ptype = p[0]
                is_leaf = p[1]
                key_size = u16_le(p, 2)
                key_count = u16_le(p, 4)
                max_keys = u16_le(p, 6)
                next_leaf = u32_le(p, 8)
                child0 = u32_le(p, 12)

                if key_size != idx.key_bytes:
                    raise ValueError(
                        f"Index {idx.name} page {pg}: key_size={key_size} != index.key_bytes={idx.key_bytes}"
                    )

                # 명세 2.4 "key_count 를 넘는 영역은 내용이 정해지지 않습니다":
                # 노드는 idx < key_count 까지만 읽습니다. 그 뒤 max_keys 까지는
                # 0x00 일 수도 있고 분할 때 오른쪽으로 옮겨간 예전 엔트리가 그대로
                # 남아 있을 수도 있습니다. TupleData 의 빈 슬롯 불변식(2.3)과
                # 달라서, 여기에 0 채움 검사를 더하면 맞는 파일을 틀렸다고
                # 합니다 — 뒤가 유효한 엔트리처럼 보여도 트리의 일부가 아닙니다.
                entries: List[Dict[str, Any]] = []
                prev_composite: Optional[Tuple[Any, int, int]] = None
                if is_leaf == 1:
                    if ptype != 5:
                        raise ValueError(f"Index {idx.name} leaf page {pg} page_type={ptype} != 5")
                    exp_max = (PAGE_SIZE - 24) // (key_size + 6)
                    if max_keys != exp_max:
                        raise ValueError(
                            f"Index {idx.name} leaf page {pg} max_keys={max_keys} != spec formula {exp_max}"
                        )
                    if key_count > max_keys:
                        raise ValueError(f"Index {idx.name} leaf page {pg} key_count={key_count} > {max_keys}")
                    stride = key_size + 6
                    for i in range(key_count):
                        eoff = 24 + i * stride
                        raw_key = p[eoff : eoff + key_size]
                        rid_pg = u32_le(p, eoff + key_size)
                        rid_sl = u16_le(p, eoff + key_size + 4)
                        comp = (decode_btree_sort_key(idx.key_parts, raw_key), rid_pg, rid_sl)
                        if prev_composite is not None and comp <= prev_composite:
                            raise ValueError(
                                f"Index {idx.name} leaf {pg} unsorted entry[{i}]: {comp!r} <= {prev_composite!r}"
                            )
                        prev_composite = comp
                        entries.append(
                            {"rid_page_id": rid_pg, "rid_slot_idx": rid_sl, "right_child": None, "comp_key": comp[0]}
                        )
                    total_leaf_entries += key_count
                elif is_leaf == 0:
                    if ptype != 4:
                        raise ValueError(f"Index {idx.name} internal page {pg} page_type={ptype} != 4")
                    exp_max = (PAGE_SIZE - 24) // (key_size + 10)
                    if max_keys != exp_max:
                        raise ValueError(
                            f"Index {idx.name} internal page {pg} max_keys={max_keys} != spec formula {exp_max}"
                        )
                    if key_count > max_keys:
                        raise ValueError(
                            f"Index {idx.name} internal page {pg} key_count={key_count} > {max_keys}"
                        )
                    if child0 != INVALID_PAGE_ID:
                        queue.append(child0)
                    stride = key_size + 10
                    for i in range(key_count):
                        eoff = 24 + i * stride
                        raw_key = p[eoff : eoff + key_size]
                        rid_pg = u32_le(p, eoff + key_size)
                        rid_sl = u16_le(p, eoff + key_size + 4)
                        rchild = u32_le(p, eoff + key_size + 6)
                        comp = (decode_btree_sort_key(idx.key_parts, raw_key), rid_pg, rid_sl)
                        if prev_composite is not None and comp <= prev_composite:
                            raise ValueError(
                                f"Index {idx.name} internal {pg} unsorted entry[{i}]: {comp!r} <= {prev_composite!r}"
                            )
                        prev_composite = comp
                        entries.append({"rid_page_id": rid_pg, "rid_slot_idx": rid_sl, "right_child": rchild})
                        queue.append(rchild)
                else:
                    raise ValueError(f"Index {idx.name} page {pg} invalid is_leaf={is_leaf}")

                page_summaries[pg] = {
                    "page_id": pg,
                    "page_type": ptype,
                    "key_count": key_count,
                    "max_keys": max_keys,
                    "is_leaf": is_leaf == 1,
                }
                nodes_detail.append(
                    {
                        "page_id": pg,
                        "is_leaf": is_leaf == 1,
                        "key_size": key_size,
                        "key_count": key_count,
                        "max_keys": max_keys,
                        "next_leaf": None if next_leaf == INVALID_PAGE_ID else next_leaf,
                        "child0": None if child0 == INVALID_PAGE_ID else child0,
                        "entries": entries,
                    }
                )

            cur = idx.root_page_id
            while cur != INVALID_PAGE_ID:
                p = raw[cur * PAGE_SIZE : (cur + 1) * PAGE_SIZE]
                if p[1] == 1:
                    break
                cur = u32_le(p, 12)
            leaf_seen: Set[int] = set()
            prev_leaf_max: Optional[Tuple[Any, int, int]] = None
            while cur != INVALID_PAGE_ID:
                if cur in leaf_seen:
                    raise ValueError(f"Index {idx.name}: cycle in next_leaf at page {cur}")
                leaf_seen.add(cur)
                leaf_chain.append(cur)
                lp = raw[cur * PAGE_SIZE : (cur + 1) * PAGE_SIZE]
                lkc = u16_le(lp, 4)
                lstride = idx.key_bytes + 6
                for i in range(lkc):
                    eoff = 24 + i * lstride
                    rk = lp[eoff : eoff + idx.key_bytes]
                    rp = u32_le(lp, eoff + idx.key_bytes)
                    rs = u16_le(lp, eoff + idx.key_bytes + 4)
                    comp = (decode_btree_sort_key(idx.key_parts, rk), rp, rs)
                    if prev_leaf_max is not None and comp <= prev_leaf_max:
                        raise ValueError(
                            f"Index {idx.name} leaf chain order violation at leaf {cur}: {comp!r} <= {prev_leaf_max!r}"
                        )
                    prev_leaf_max = comp
                cur = u32_le(raw, cur * PAGE_SIZE + 8)

        out[idx.name] = {
            "index_id": idx.index_id,
            "table_id": idx.table_id,
            "root_page_id": None if idx.root_page_id == INVALID_PAGE_ID else idx.root_page_id,
            "key_bytes": idx.key_bytes,
            "node_pages": node_pages,
            "leaf_chain_count": len(leaf_chain),
            "total_nodes": len(node_pages),
            "leaf_entries": total_leaf_entries,
            "nodes": nodes_detail,
        }
    return out


def parse_free_list(raw: bytes, hdr: FileHeader, used_pages: Dict[int, str]) -> List[int]:
    free_pages: List[int] = []
    cur = hdr.free_page_head
    visited: Set[int] = set()
    while cur != INVALID_PAGE_ID:
        if cur in visited:
            raise ValueError(f"Cycle detected in free_page_head chain at page {cur}")
        if cur >= hdr.page_count:
            raise ValueError(f"Free page {cur} >= page_count {hdr.page_count}")
        visited.add(cur)
        if cur in used_pages:
            raise ValueError(f"Page {cur} is in BOTH free list and {used_pages[cur]}")
        used_pages[cur] = "Free"

        p = raw[cur * PAGE_SIZE : (cur + 1) * PAGE_SIZE]
        if p[0] != 6:
            raise ValueError(f"Free page {cur} has page_type={p[0]}, expected 6")
        free_pages.append(cur)
        cur = u32_le(p, 4)
    return free_pages


def parse_btree_leaf_payload(body: bytes, frame_pos: int, type_name: str) -> Dict[str, Any]:
    """Spec 3.2 의 리프 논리 레코드 페이로드를 명세 글귀 그대로 다시 풉니다.

    data_len == 1 + 3 * n_parts + key_size + 6 이어야 하고, 각 파트의
    storage_bytes 는 타입의 고정 폭과 같아야 합니다 (CHAR 만 2 + N).
    """
    if len(body) < 1 + 3 + 6:
        raise ValueError(f"{type_name} payload too short at offset {frame_pos}: {len(body)}B")
    n_parts = body[0]
    if n_parts == 0:
        raise ValueError(f"{type_name} at offset {frame_pos} declares zero key parts")
    desc_end = 1 + n_parts * 3
    if len(body) < desc_end + 6:
        raise ValueError(f"{type_name} at offset {frame_pos} truncated in part descriptors")

    parts: List[Dict[str, int]] = []
    key_size = 0
    for i in range(n_parts):
        off = 1 + i * 3
        type_code = body[off]
        storage_bytes = u16_le(body, off + 1)
        if type_code in KEY_PART_FIXED_WIDTH:
            if storage_bytes != KEY_PART_FIXED_WIDTH[type_code]:
                raise ValueError(
                    f"{type_name} at offset {frame_pos}: key part {i} type {type_code} "
                    f"declares {storage_bytes}B, spec fixes it at "
                    f"{KEY_PART_FIXED_WIDTH[type_code]}B"
                )
        elif type_code == 8:  # CHAR(N) -> 2 + N
            if not (3 <= storage_bytes <= 2 + MAX_CHAR_LEN):
                raise ValueError(
                    f"{type_name} at offset {frame_pos}: CHAR key part {i} width {storage_bytes}B "
                    f"outside 3..{2 + MAX_CHAR_LEN}"
                )
        else:
            raise ValueError(
                f"{type_name} at offset {frame_pos}: key part {i} has non-indexable "
                f"type code {type_code}"
            )
        parts.append({"type": type_code, "storage_bytes": storage_bytes})
        key_size += storage_bytes

    if not (1 <= key_size <= MAX_INDEXABLE_KEY_BYTES):
        raise ValueError(
            f"{type_name} at offset {frame_pos}: key_size {key_size} outside "
            f"1..{MAX_INDEXABLE_KEY_BYTES}"
        )
    expected = desc_end + key_size + 6
    if len(body) != expected:
        raise ValueError(
            f"{type_name} at offset {frame_pos}: data_len {len(body)} != "
            f"1 + 3*{n_parts} + {key_size} + 6 = {expected}"
        )
    key_bytes = body[desc_end : desc_end + key_size]
    rid_page_id = u32_le(body, desc_end + key_size)
    rid_slot_idx = u16_le(body, desc_end + key_size + 4)
    return {
        "key_parts": parts,
        "key_size": key_size,
        "key_hex": key_bytes.hex(),
        "rid": {"page_id": rid_page_id, "slot_idx": rid_slot_idx},
    }


def parse_wal(wal_path: str) -> Dict[str, Any]:
    with open(wal_path, "rb") as f:
        data = f.read()
    if len(data) < 16:
        raise ValueError(f"WAL file smaller than 16B header: {len(data)}B")
    magic = data[0:4]
    if magic != b"CNWL":
        raise ValueError(f"Invalid WAL magic: {magic!r}")
    version = u32_le(data, 4)
    if version not in (1, 2, 3, 4):
        raise ValueError(f"Unexpected WAL version {version}, expected 1, 2, 3 or 4")
    reserved = u64_le(data, 8)
    if reserved != 0:
        raise ValueError(f"Unexpected WAL reserved field {reserved}")

    # 명세 3.2 — 버전 2 페이로드는 첫 바이트가 type_flags 이고, 그 비트 6/7 이
    # lsn / txn_id 필드의 생략을 알립니다. 생략된 값은 바로 앞 프레임에서
    # 이어받습니다(lsn 은 +1, txn_id 는 그대로). 버전 1 은 생략 비트가 없는
    # 고정 25바이트 메타이고 필드 순서가 lsn | txn_id | type | ... 였습니다.
    LSN_IMPLIED = 0x40
    TXN_IMPLIED = 0x80
    # txn_id 를 반드시 명시해야 하는 타입 — 프레임 하나가 깨진 뒤의 진단
    # 경로가 이어받을 값을 모르기 때문입니다.
    TXN_MUST_BE_EXPLICIT = (1, 2, 3, 5)  # BeginTxn / CommitTxn / AbortTxn / Checkpoint

    pos = 16
    frames: List[Dict[str, Any]] = []
    prev_lsn: Optional[int] = None
    prev_txn_id: Optional[int] = None
    while pos < len(data):
        if pos + 8 > len(data):
            raise ValueError(f"Truncated WAL frame header at byte offset {pos}")
        payload_len = u32_le(data, pos)
        stored_crc = u32_le(data, pos + 4)
        if pos + 8 + payload_len > len(data):
            raise ValueError(
                f"Truncated WAL payload at offset {pos}: need {payload_len}B, have {len(data) - pos - 8}B"
            )
        payload = data[pos + 8 : pos + 8 + payload_len]
        # Spec §3.2: CRC-32 covers payload ONLY (payload_len excluded).
        calc_crc = crc32_ieee(payload)
        if calc_crc != stored_crc:
            raise ValueError(
                f"WAL frame CRC mismatch at offset {pos}: stored=0x{stored_crc:08x}, calc=0x{calc_crc:08x}"
            )

        if version == 1:
            if payload_len < 25:
                raise ValueError(f"WAL frame payload_len={payload_len} < 25B meta at offset {pos}")
            meta_len = 25
            lsn = u64_le(payload, 0)
            txn_id = u64_le(payload, 8)
            rtype = payload[16]
            page_id = u32_le(payload, 17)
            offset = u16_le(payload, 21)
            data_len = u16_le(payload, 23)
        else:
            if payload_len < 9:
                raise ValueError(f"WAL frame payload_len={payload_len} < 9B meta at offset {pos}")
            type_flags = payload[0]
            rtype = type_flags & 0x3F
            lsn_implied = bool(type_flags & LSN_IMPLIED)
            txn_implied = bool(type_flags & TXN_IMPLIED)
            meta_len = 1 + (0 if lsn_implied else 8) + (0 if txn_implied else 8) + 4 + 2 + 2
            if payload_len < meta_len:
                raise ValueError(
                    f"WAL frame at offset {pos} declares meta_len={meta_len} "
                    f"but payload_len is only {payload_len}"
                )
            # 파일의 첫 프레임은 이어받을 앞 프레임이 없으므로 둘 다 명시해야 합니다.
            if prev_lsn is None and (lsn_implied or txn_implied):
                raise ValueError(
                    f"First WAL frame at offset {pos} omits lsn/txn_id "
                    f"(type_flags=0x{type_flags:02x}) but has no preceding frame to inherit from"
                )
            if rtype in TXN_MUST_BE_EXPLICIT and txn_implied:
                raise ValueError(
                    f"{WAL_TYPES.get(rtype, rtype)} at offset {pos} must carry an explicit txn_id"
                )
            cur = 1
            if lsn_implied:
                lsn = prev_lsn + 1
            else:
                lsn = u64_le(payload, cur)
                cur += 8
            if txn_implied:
                txn_id = prev_txn_id
            else:
                txn_id = u64_le(payload, cur)
                cur += 8
            page_id = u32_le(payload, cur)
            offset = u16_le(payload, cur + 4)
            data_len = u16_le(payload, cur + 6)
            # 생략할 수 있으면 반드시 생략해야 합니다 — 안 한 기록은 형식 위반이고
            # 앞뒤 두 프레임만 보면 드러납니다.
            if not lsn_implied and prev_lsn is not None and lsn == prev_lsn + 1:
                raise ValueError(
                    f"WAL frame at offset {pos} spells out lsn={lsn} although it is the "
                    f"previous frame's lsn+1: bit 6 (LSN_IMPLIED) must be set"
                )
            if (
                not txn_implied
                and prev_txn_id is not None
                and rtype not in TXN_MUST_BE_EXPLICIT
                and txn_id == prev_txn_id
            ):
                raise ValueError(
                    f"WAL frame at offset {pos} spells out txn_id={txn_id} although it is "
                    f"the previous frame's: bit 7 (TXN_IMPLIED) must be set"
                )

        if rtype not in WAL_TYPES:
            raise ValueError(f"Unknown WAL record type {rtype} at offset {pos}")
        leaf_entry: Optional[Dict[str, Any]] = None
        if rtype == 4:  # PageDelta
            if payload_len != meta_len + 2 * data_len or offset + data_len > PAGE_SIZE:
                raise ValueError(f"Invalid PageDelta lengths at offset {pos}")
        elif rtype == 11:  # PageZeroFill
            # 명세 3.2: 전 이미지만 실으므로 구간이 한 번만 들어갑니다.
            # 후 이미지는 구간 전신이 0x00 이라는 뜻이니, 이미 전부 0 이던
            # 구간을 이 레코드로 적는 것은 아무 일도 하지 않는 헛레코드입니다.
            if payload_len != meta_len + data_len or offset + data_len > PAGE_SIZE:
                raise ValueError(f"Invalid PageZeroFill lengths at offset {pos}")
            if data_len == 0:
                raise ValueError(f"PageZeroFill at offset {pos} has data_len=0")
            if page_id == INVALID_PAGE_ID:
                raise ValueError(f"PageZeroFill at offset {pos} has no page_id")
            if not any(payload[meta_len : meta_len + data_len]):
                raise ValueError(
                    f"PageZeroFill at offset {pos} clears {data_len}B that were already "
                    f"all 0x00: the record changes nothing and must not be written"
                )
        elif rtype == 12:  # PageImage
            # 명세 3.2 · 3.3: 체크포인트 구간 안에서 그 페이지를 처음 고치기
            # 직전의 페이지 전체 이미지. 배치 규약은 PageInit 과 같습니다 —
            # 이미지를 한 번만 싣고, offset 은 쓰지 않고, 뒤쪽 0x00 은
            # 최대한 잘라야 합니다. 다른 것은 뜻뿐입니다: PageInit 은
            # "이 페이지를 새로 만든다", PageImage 는 "이 페이지를 이
            # 모습으로 되돌린 뒤 뒤따르는 좁은 레코드를 올려라".
            if payload_len != meta_len + data_len or data_len > PAGE_SIZE:
                raise ValueError(f"Invalid PageImage lengths at offset {pos}")
            if offset != 0:
                raise ValueError(
                    f"PageImage at offset {pos} must leave offset unused, got {offset}"
                )
            if page_id == INVALID_PAGE_ID:
                raise ValueError(f"PageImage at offset {pos} has no page_id")
            if data_len > 0 and payload[meta_len + data_len - 1] == 0:
                raise ValueError(
                    f"PageImage at offset {pos} is not trimmed: "
                    f"data_len={data_len} but its last byte is 0x00"
                )
        elif rtype == 6:  # PageInit
            # 명세 3.2: 페이로드는 페이지의 앞 data_len 바이트이고 그 뒤는
            # 전부 0x00 이다. offset 은 쓰지 않는다. 기록하는 쪽은 뒤쪽 0x00 을
            # 최대한 잘라야 하므로, data_len > 0 이면 마지막 바이트가 0 이
            # 아니어야 한다 (data_len == 0 은 전체가 0x00 인 페이지).
            if payload_len != meta_len + data_len or data_len > PAGE_SIZE:
                raise ValueError(f"Invalid PageInit lengths at offset {pos}")
            if offset != 0:
                raise ValueError(
                    f"PageInit at offset {pos} must leave offset unused, got {offset}"
                )
            if page_id == INVALID_PAGE_ID:
                raise ValueError(f"PageInit at offset {pos} has no page_id")
            if data_len > 0 and payload[meta_len + data_len - 1] == 0:
                raise ValueError(
                    f"PageInit at offset {pos} is not trimmed: "
                    f"data_len={data_len} but its last byte is 0x00"
                )
        elif rtype in (8, 9):  # BTreeLeafInsert / BTreeLeafDelete
            if payload_len != meta_len + data_len:
                raise ValueError(f"Invalid {WAL_TYPES[rtype]} lengths at offset {pos}")
            if offset != 0:
                raise ValueError(
                    f"{WAL_TYPES[rtype]} at offset {pos} must leave offset unused, got {offset}"
                )
            leaf_entry = parse_btree_leaf_payload(
                payload[meta_len : meta_len + data_len], pos, WAL_TYPES[rtype]
            )
        elif rtype == 10:  # SlotInsert
            # 명세 3.2: old_bytes 를 싣지 않고, offset 은 바이트 오프셋이 아니라
            # 슬롯 인덱스입니다. data_len 은 row_stride 라서 여기서는 길이
            # 공식만 봅니다 — row_stride / capacity 교차 검증은 데이터 파일의
            # 페이지 헤더가 있어야 하므로 verify_db 에서 합니다.
            if payload_len != meta_len + data_len:
                raise ValueError(f"Invalid SlotInsert lengths at offset {pos}")
            if data_len == 0:
                raise ValueError(f"SlotInsert at offset {pos} has data_len=0")
            if page_id == INVALID_PAGE_ID:
                raise ValueError(f"SlotInsert at offset {pos} must name a TupleData page")
        else:
            if payload_len != meta_len or data_len != 0:
                raise ValueError(f"Invalid {WAL_TYPES[rtype]} lengths at offset {pos}")

        frames.append(
            {
                "lsn": lsn,
                "txn_id": txn_id,
                "type": WAL_TYPES[rtype],
                "page_id": None if page_id == INVALID_PAGE_ID else page_id,
                "offset": offset,
                "leaf_entry": leaf_entry,
                "data_len": data_len,
                "meta_len": meta_len,
                "crc32": stored_crc,
            }
        )
        prev_lsn = lsn
        prev_txn_id = txn_id
        pos += 8 + payload_len

    return {
        "file_bytes": len(data),
        "version": version,
        "frame_count": len(frames),
        "frames": frames,
    }


# 명세 3.2 "데이터 페이지 체크섬" 을 읽고 그대로 다시 구현한 것입니다. 구현을
# 보고 쓴 것이 아니라 명세의 규약 -- 덮는 범위는 8KB 전체, 체크섬 필드 자신은
# 0 으로 치환, 자리는 페이지 종류마다 다른 예약 바이트 -- 를 따릅니다.
TUPLE_DATA_CHECKSUM_OFFSET = 36
BTREE_CHECKSUM_OFFSET = 16
# 버전 4 에서 들어온 두 자리. LobData 는 헤더의 예약 4바이트, Catalog 는
# 헤더에 빈 4바이트가 없어서 페이지의 마지막 4바이트입니다.
LOB_DATA_CHECKSUM_OFFSET = 16
CATALOG_CHECKSUM_OFFSET = PAGE_SIZE - 4


def page_checksum_offset(page_type: int, version: int) -> Optional[int]:
    """종류마다 체크섬이 들어온 포맷 버전이 달라서 버전을 같이 받습니다.
    버전을 모르면 '체크섬이 없던 파일의 0' 과 '체크섬 불일치' 를 가를 수
    없습니다."""
    if page_type == 3 and version >= 3:  # TupleData
        return TUPLE_DATA_CHECKSUM_OFFSET
    if page_type in (4, 5) and version >= 3:  # BTreeInternal, BTreeLeaf
        return BTREE_CHECKSUM_OFFSET
    if page_type == 7 and version >= 4:  # LobData
        return LOB_DATA_CHECKSUM_OFFSET
    if page_type == 2 and version >= 4:  # Catalog
        return CATALOG_CHECKSUM_OFFSET
    return None


def compute_page_checksum(page: bytes, off: int) -> int:
    buf = bytearray(page)
    buf[off : off + 4] = b"\x00\x00\x00\x00"
    return crc32_ieee(bytes(buf))


def verify_page_checksums(raw: bytes, hdr: FileHeader, warnings: List[str]) -> int:
    """포맷 버전 3 부터 TupleData · BTree* 페이지가, 버전 4 부터는 Catalog ·
    LobData 까지 자기 체크섬을 들고 있습니다. 이것이 찢긴 페이지(torn write)를
    잡는 유일한 수단입니다 -- WAL 프레임 CRC 는 기록이 온전한지만 말해 주고, 그
    기록을 적용받는 페이지가 온전한지는 말해 주지 않습니다. 버전 2 파일에는
    체크섬이 없어 검사할 것이 없습니다."""
    if hdr.version < 3:
        warnings.append(
            f"Format version {hdr.version}: data pages carry no checksum, "
            f"so a torn page write cannot be detected in this file"
        )
        return 0
    if hdr.version == 3:
        warnings.append(
            "Format version 3: Catalog and LobData pages carry no whole-page "
            "checksum; their headers (next_page_id above all) are covered by "
            "nothing in this file"
        )
    checked = 0
    for pid in range(1, hdr.page_count):
        page = raw[pid * PAGE_SIZE : (pid + 1) * PAGE_SIZE]
        if len(page) != PAGE_SIZE:
            raise ValueError(f"Short page {pid}")
        off = page_checksum_offset(page[0], hdr.version)
        if off is None:
            continue
        stored = u32_le(page, off)
        computed = compute_page_checksum(page, off)
        if stored != computed:
            raise ValueError(
                f"Page {pid} checksum mismatch: stored=0x{stored:08x}, "
                f"computed=0x{computed:08x} (torn page write or bit rot)"
            )
        checked += 1
    return checked


def verify_db(db_path: str, wal_path: Optional[str]) -> Dict[str, Any]:
    with open(db_path, "rb") as f:
        raw = f.read()
    if len(raw) < PAGE_SIZE or len(raw) % PAGE_SIZE != 0:
        raise ValueError(f"DB size {len(raw)} is not a positive multiple of {PAGE_SIZE}")

    warnings: List[str] = []
    used_pages: Dict[int, str] = {0: "FileHeader"}
    page_summaries: Dict[int, Dict[str, Any]] = {}
    hdr = parse_file_header(raw[0:PAGE_SIZE], warnings)
    expected_bytes = hdr.page_count * PAGE_SIZE
    if len(raw) != expected_bytes:
        raise ValueError(f"File size {len(raw)} != hdr.page_count * 8192 ({expected_bytes})")

    # 구조를 뜯어보기 **전에** 체크섬부터 봅니다. 그래야 찢긴 페이지가 "슬롯
    # 비트맵이 이상하다" 같은 2차 증상으로 보고되지 않고 원인으로 보고됩니다.
    checksummed_pages = verify_page_checksums(raw, hdr, warnings)

    (
        cat_next_tid,
        cat_next_iid,
        tables,
        indexes,
        cat_pages,
        table_stats,
        index_stats,
    ) = parse_catalog(raw, hdr, used_pages)
    if cat_next_tid != hdr.next_table_id:
        warnings.append(
            f"FileHeader next_table_id={hdr.next_table_id} != Catalog next_table_id={cat_next_tid}"
        )
    if cat_next_iid != hdr.next_index_id:
        warnings.append(
            f"FileHeader next_index_id={hdr.next_index_id} != Catalog next_index_id={cat_next_iid}"
        )

    table_data = parse_tables_data(raw, hdr, tables, used_pages, warnings, page_summaries)
    index_data = parse_btree_indexes(raw, hdr, indexes, used_pages, page_summaries)
    free_pages = parse_free_list(raw, hdr, used_pages)

    # Invariants 1 & 2: B+Tree <-> occupied TupleData slot bijection (after clean close/recovery)
    tbl_by_id = {t.table_id: t for t in tables}
    for idx in indexes:
        tbl = tbl_by_id.get(idx.table_id)
        if tbl is None:
            raise ValueError(f"Index {idx.name} references missing table_id={idx.table_id}")
        tuples_list = table_data[tbl.name]["tuples"]
        slot_by_rid = {(tu["page_id"], tu["slot_idx"]): tu for tu in tuples_list}

        idx_pairs: Set[Tuple[Any, int, int]] = set()
        for nd in index_data[idx.name]["nodes"]:
            if not nd["is_leaf"]:
                continue
            for en in nd["entries"]:
                rid = (en["rid_page_id"], en["rid_slot_idx"])
                if rid not in slot_by_rid:
                    raise ValueError(f"Dangling RID {rid} in index {idx.name} on table {tbl.name}")
                idx_pairs.add((en["comp_key"], rid[0], rid[1]))

        # Strip raw comp_key from JSON output if not needed; keep JSON clean
        for nd in index_data[idx.name]["nodes"]:
            for en in nd["entries"]:
                en.pop("comp_key", None)

        # Invariant 2: Every live (xmax == 0) non-NULL tuple must be indexed
        for tu in tuples_list:
            if tu["xmax"] != 0:
                continue
            key_parts_vals: List[Any] = []
            has_null = False
            for cid in idx.col_idxs:
                col = tbl.columns[cid]
                val = tu["values"][col.name]
                if val is None:
                    has_null = True
                    break
                if col.col_type == 5:
                    key_parts_vals.append(int(bool(val)))
                elif col.col_type == 6:
                    key_parts_vals.append(val["timestamp_epoch_us"])
                elif col.col_type == 7:
                    key_parts_vals.append(bytes.fromhex(val.replace("-", "")))
                elif col.col_type == 8:
                    key_parts_vals.append(val.encode("utf-8"))
                else:
                    key_parts_vals.append(val)
            if not has_null:
                expected = (tuple(key_parts_vals), tu["page_id"], tu["slot_idx"])
                if expected not in idx_pairs:
                    raise ValueError(
                        f"Missing index entry {expected!r} in index {idx.name} for live tuple in {tbl.name}"
                    )

    unaccounted = [p for p in range(hdr.page_count) if p not in used_pages]
    if unaccounted:
        raise ValueError(
            f"Unaccounted pages (not reachable from header/catalog/tables/indexes/free): {unaccounted}"
        )

    result: Dict[str, Any] = {
        "page_checksums": {
            "verified_pages": checksummed_pages,
            "covered_types": (
                ["TupleData", "BTreeInternal", "BTreeLeaf"]
                + (["Catalog", "LobData"] if hdr.version >= 4 else [])
            ),
        },
        "file_header": {
            "magic": hdr.magic,
            "version": hdr.version,
            "page_size": hdr.page_size,
            "page_count": hdr.page_count,
            "catalog_page_id": None if hdr.catalog_page_id == INVALID_PAGE_ID else hdr.catalog_page_id,
            "next_table_id": hdr.next_table_id,
            "next_index_id": hdr.next_index_id,
            "free_page_head": None if hdr.free_page_head == INVALID_PAGE_ID else hdr.free_page_head,
            "next_txn_id": hdr.next_txn_id,
            "checkpoint_lsn": hdr.checkpoint_lsn,
            "stored_crc32": hdr.crc32,
            "crc_valid": hdr.crc_valid,
        },
        "catalog_pages": cat_pages,
        "free_pages": free_pages,
        "page_summaries": page_summaries,
        "tables": [
            {
                "table_id": t.table_id,
                "name": t.name,
                "first_page_id": None if t.first_page_id == INVALID_PAGE_ID else t.first_page_id,
                "last_page_id": None if t.last_page_id == INVALID_PAGE_ID else t.last_page_id,
                "page_count": len(table_data[t.name]["pages"]),
                "row_stride": t.row_stride,
                "columns": [
                    {
                        "name": c.name,
                        "type": c.col_type,
                        "type_name": c.type_name,
                        "char_len": c.char_len,
                        "storage_bytes": c.storage_bytes,
                        "byte_offset": c.byte_offset,
                        "not_null": c.not_null,
                        "primary_key": c.primary_key,
                        "unique": c.unique,
                    }
                    for c in t.columns
                ],
                "data": table_data[t.name],
            }
            for t in tables
        ],
        "indexes": index_data,
        "persisted_stats": {
            "tables": {str(tid): {"row_count": rc} for tid, rc in sorted(table_stats.items())},
            "indexes": {
                str(iid): {"entry_count": ec, "ndv": nd, "null_count": nc}
                for iid, (ec, nd, nc) in sorted(index_stats.items())
            },
        },
        "warnings": warnings,
    }

    if wal_path and os.path.exists(wal_path):
        result["wal"] = parse_wal(wal_path)
        # 명세 3.2: SlotInsert 의 data_len 은 대상 페이지의 row_stride 와 같아야
        # 하고 offset(슬롯 인덱스)은 capacity 보다 작아야 합니다. 프레임만
        # 보고는 알 수 없어서 여기서 봅니다. 그 사이에 페이지가 회수되어 다른
        # 종류로 재사용되었을 수 있으므로, 지금 TupleData 인 페이지만 봅니다.
        for fr in result["wal"]["frames"]:
            if fr["type"] != "SlotInsert":
                continue
            ps = page_summaries.get(fr["page_id"])
            if ps is None or ps.get("page_type") != 3:
                warnings.append(
                    f"SlotInsert lsn={fr['lsn']} targets page {fr['page_id']} which is not a "
                    f"TupleData page in the current image; geometry not cross-checked"
                )
                continue
            if fr["data_len"] != ps["row_stride"]:
                raise ValueError(
                    f"SlotInsert lsn={fr['lsn']} data_len={fr['data_len']} != page "
                    f"{fr['page_id']} row_stride={ps['row_stride']}"
                )
            if fr["offset"] >= ps["capacity"]:
                raise ValueError(
                    f"SlotInsert lsn={fr['lsn']} slot_idx={fr['offset']} >= page "
                    f"{fr['page_id']} capacity={ps['capacity']}"
                )

    return result


def compare_with_inspector(parsed: Dict[str, Any], cli_path: str, db_path: str) -> None:
    proc = subprocess.run(
        [cli_path, db_path, "--inspect-json"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=True,
    )
    insp = json.loads(proc.stdout.decode("utf-8"))

    # 1. FileHeader
    for k, pv in parsed["file_header"].items():
        iv = insp["file_header"][k]
        if pv != iv:
            raise AssertionError(f"FileHeader.{k} mismatch: py={pv!r} vs inspector={iv!r}")

    # 2. Tables & Column layouts
    py_tables = {t["name"]: t for t in parsed["tables"]}
    in_tables = {t["name"]: t for t in insp["tables"]}
    if set(py_tables.keys()) != set(in_tables.keys()):
        raise AssertionError(f"Tables mismatch: py={set(py_tables)} vs inspector={set(in_tables)}")
    for tname, pt in py_tables.items():
        it = in_tables[tname]
        for k in ("table_id", "first_page_id", "last_page_id", "page_count", "row_stride"):
            if pt[k] != it[k]:
                raise AssertionError(f"Table {tname}.{k}: py={pt[k]!r} vs inspector={it[k]!r}")
        if pt["data"]["occupied_slots"] != it["total_slots_occupied"]:
            raise AssertionError(
                f"Table {tname} occupied_slots mismatch: py={pt['data']['occupied_slots']} vs inspector={it['total_slots_occupied']}"
            )
        if len(pt["columns"]) != len(it["columns"]):
            raise AssertionError(f"Table {tname} column count mismatch")
        for pc, ic in zip(pt["columns"], it["columns"]):
            for k in ("name", "type", "char_len", "storage_bytes", "byte_offset"):
                if pc[k] != ic[k]:
                    raise AssertionError(f"{tname}.{pc['name']}.{k}: py={pc[k]!r} vs inspector={ic[k]!r}")

    # 3. Per-page summaries
    in_pages = {p["page_id"]: p for p in insp["pages"]}
    if len(in_pages) != parsed["file_header"]["page_count"]:
        raise AssertionError("Page count mismatch vs Inspector pages")
    for pid, ps in parsed["page_summaries"].items():
        ip = in_pages[pid]
        for k, pv in ps.items():
            if ip[k] != pv:
                raise AssertionError(f"Page {pid}.{k}: py={pv!r} vs inspector={ip[k]!r}")

    # 4. B+Trees
    in_btrees = {b["index_name"]: b for b in insp["btrees"]}
    if set(parsed["indexes"].keys()) != set(in_btrees.keys()):
        raise AssertionError(f"Index set mismatch: py={set(parsed['indexes'])} vs inspector={set(in_btrees)}")
    for iname, pb in parsed["indexes"].items():
        ib = in_btrees[iname]
        for k in ("root_page_id", "key_bytes", "total_nodes"):
            if pb[k] != ib[k]:
                raise AssertionError(f"BTree {iname}.{k}: py={pb[k]!r} vs inspector={ib[k]!r}")
        if pb["leaf_entries"] != ib["total_entries"]:
            raise AssertionError(
                f"BTree {iname}.total_entries: py={pb['leaf_entries']} vs inspector={ib['total_entries']}"
            )
        p_nodes = {n["page_id"]: n for n in pb["nodes"]}
        i_nodes = {n["page_id"]: n for n in ib["nodes"]}
        if set(p_nodes.keys()) != set(i_nodes.keys()):
            raise AssertionError(f"BTree {iname} node page set mismatch")
        for npid, pn in p_nodes.items():
            inode = i_nodes[npid]
            for k in ("is_leaf", "key_size", "key_count", "max_keys", "next_leaf", "child0"):
                if pn[k] != inode[k]:
                    raise AssertionError(f"BTree {iname} node {npid}.{k}: py={pn[k]!r} vs inspector={inode[k]!r}")
            if len(pn["entries"]) != len(inode["entries"]):
                raise AssertionError(f"BTree {iname} node {npid} entry count mismatch")
            for idx_e, (pe, ie) in enumerate(zip(pn["entries"], inode["entries"])):
                for ek in ("rid_page_id", "rid_slot_idx", "right_child"):
                    if pe[ek] != ie[ek]:
                        raise AssertionError(
                            f"BTree {iname} node {npid}[{idx_e}].{ek}: py={pe[ek]!r} vs inspector={ie[ek]!r}"
                        )

    # 5. WAL header
    if "wal" in parsed:
        if parsed["wal"]["version"] != insp["wal"]["version"]:
            raise AssertionError("WAL version mismatch")


def run_self_test(cli_path: str) -> None:
    tmp_dir = tempfile.mkdtemp(prefix="canon_verify_")
    try:
        db_path = os.path.join(tmp_dir, "spec_check.cdb")
        # Step A: All 10 types, negative ints/floats/pre-1970 timestamp, >18KB LOBs, multi-level BTree, middle free page
        big_clob = ("CanonDB-CLOB-Verify-" * 1000)[:19000]
        big_blob_hex = ("ABCD1234" * 2400)  # 9600 bytes (> 8172, spans 2 LobData chunks)
        lines = [
            "CREATE TABLE temp_hole (id INT32 PRIMARY KEY, pad CHAR(1200) NOT NULL);",
            "INSERT INTO temp_hole VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e');",
            "CREATE TABLE all_types ("
            "id INT32 PRIMARY KEY, i64 INT64 NOT NULL, u64 UINT64, f64 FLOAT64, "
            "flag BOOL, ts TIMESTAMP, uid UUID UNIQUE, ch CHAR(32) UNIQUE, txt CLOB, bin BLOB);",
            "INSERT INTO all_types VALUES "
            "(10, -900000000000, 1800000000000, 3.14159265, true, TIMESTAMP '2026-12-06T10:11:12Z', "
            "UUID '12345678-9abc-def0-1234-56789abcdef0', 'hello CanonDB', "
            f"CLOB '{big_clob}', X'{big_blob_hex}'), "
            "(-5, 42, NULL, -125.75, false, TIMESTAMP '1969-12-31T23:59:59Z', "
            "UUID 'ffffffff-eeee-dddd-cccc-bbbbbbbbbbbb', 'utf8-한국어', NULL, X'00010203');",
            "CREATE TABLE split_int (id INT32 PRIMARY KEY, name CHAR(64) UNIQUE NOT NULL);",
            "CREATE INDEX ix_split_comp ON split_int (id, name);",
            "BEGIN;",
        ]
        # Insert enough rows (~850 -> INT32 leaf max_keys=(8192-24)/(4+6)=816, so >=2 leaf + internal root; CHAR(64) key_size=66 max_keys=113 -> height>=2)
        for k in range(-425, 425):
            lines.append(f"INSERT INTO split_int VALUES ({k}, 'key-{k:+05d}');")
        lines.append("COMMIT;")
        # 먼저 ANALYZE 로 temp_hole 통계까지 심어 놓고 그 표를 떨굽니다. 그러면
        # "떨군 표의 통계가 카탈로그에 남는가" 를 이 검증기가 직접 봅니다 --
        # 남으면 parse_catalog 가 TSTA/ISTA 의 고아 항목으로 거부합니다.
        lines.append("ANALYZE;")
        lines.append("DROP TABLE temp_hole;")  # creates middle Free pages in free_page_head chain
        lines.append("ANALYZE;")

        sql_script = "\n".join(lines) + "\n"
        res = subprocess.run(
            [cli_path, db_path],
            input=sql_script.encode("utf-8"),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=True,
        )
        if b"Error:" in res.stderr:
            raise RuntimeError(f"CLI reported error during fixture creation:\n{res.stderr.decode('utf-8', 'replace')}")

        parsed = verify_db(db_path, f"{db_path}.wal")
        compare_with_inspector(parsed, cli_path, db_path)

        # Verify height > 1 was actually exercised on split_int indexes and free_pages is non-empty
        if parsed["indexes"]["__pk_split_int_id"]["total_nodes"] < 2:
            raise AssertionError("Expected multi-node BTree split on __pk_split_int_id")
        if parsed["indexes"]["__uniq_split_int_name"]["total_nodes"] < 5:
            raise AssertionError("Expected multi-node BTree split on __uniq_split_int_name")
        if not parsed["free_pages"]:
            raise AssertionError("Expected non-empty free_pages after dropping middle table temp_hole")

        # ANALYZE 가 심은 통계가 파일 안에 실제로 들어갔는지 (명세 2.2 의
        # TSTA/ISTA 구역) 봅니다. 엔진을 거치지 않고 바이트에서 읽은 값입니다.
        tid_by_name = {t["name"]: t["table_id"] for t in parsed["tables"]}
        pstats = parsed["persisted_stats"]
        if not pstats["tables"] or not pstats["indexes"]:
            raise AssertionError(f"ANALYZE 뒤인데 통계 구역이 비어 있습니다: {pstats}")
        split_tid = str(tid_by_name["split_int"])
        if split_tid not in pstats["tables"]:
            raise AssertionError(f"split_int 통계가 없습니다: {pstats['tables']}")
        if pstats["tables"][split_tid]["row_count"] != 850:
            raise AssertionError(
                f"split_int row_count={pstats['tables'][split_tid]['row_count']}, 850 이어야 합니다"
            )
        pk_iid = str(parsed["indexes"]["__pk_split_int_id"]["index_id"])
        pk_stats = pstats["indexes"].get(pk_iid)
        if pk_stats is None or pk_stats["entry_count"] != 850 or pk_stats["ndv"] != 850:
            raise AssertionError(f"__pk_split_int_id 통계가 유일 키답지 않습니다: {pk_stats}")

        # Cross-check decoded row values directly against SQL SELECT output
        tmap = {t["name"]: t for t in parsed["tables"]}
        all_rows = {
            r["values"]["id"]: r["values"]
            for r in tmap["all_types"]["data"]["tuples"]
            if r["xmax"] == 0
        }
        if len(all_rows) != 2 or all_rows[-5]["u64"] is not None or all_rows[-5]["txt"] is not None:
            raise AssertionError(f"Unexpected NULL/row count in all_types: {all_rows}")
        if all_rows[10]["uid"] != "12345678-9abc-def0-1234-56789abcdef0":
            raise AssertionError(f"UUID byte-order mismatch: {all_rows[10]['uid']}")
        if all_rows[10]["ch"] != "hello CanonDB" or all_rows[-5]["ch"] != "utf8-한국어":
            raise AssertionError(f"CHAR(N) decode mismatch: {all_rows}")
        if all_rows[-5]["ts"]["timestamp_epoch_us"] >= 0:
            raise AssertionError(f"Pre-1970 TIMESTAMP should be negative: {all_rows[-5]['ts']}")
        if all_rows[10]["txt"]["bytes"] != len(big_clob.encode("utf-8")):
            raise AssertionError("CLOB byte_length mismatch")
        if all_rows[10]["bin"]["bytes"] != len(big_blob_hex) // 2:
            raise AssertionError("BLOB byte_length mismatch")

        # Step B: Exercise non-empty .cdb.wal with live BeginTxn + PageDelta + PageInit (LobData) + Checkpoint
        wal_db = os.path.join(tmp_dir, "wal_live.cdb")
        snap_db = os.path.join(tmp_dir, "wal_snap.cdb")
        snap_wal = os.path.join(tmp_dir, "wal_snap.cdb.wal")
        proc = subprocess.Popen(
            [cli_path, wal_db],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        assert proc.stdin is not None and proc.stdout is not None
        proc.stdin.write(b"CREATE TABLE wt (id INT32 PRIMARY KEY, v CHAR(16) NOT NULL, doc CLOB);\n")
        proc.stdin.write(b"BEGIN;\n")
        proc.stdin.write(b"INSERT INTO wt VALUES (1, 'one', CLOB 'wal-lob-payload'), (2, 'two', NULL);\n")
        proc.stdin.write(b"UPDATE wt SET v = 'ONE' WHERE id = 1;\n")
        proc.stdin.write(b".checkpoint\n")
        proc.stdin.flush()
        # Wait until "Checkpoint OK" appears on stdout
        deadline = time.time() + 10.0
        buf = b""
        while time.time() < deadline:
            chunk = proc.stdout.readline()
            if not chunk:
                break
            buf += chunk
            if b"Checkpoint OK" in buf:
                break
        if b"Checkpoint OK" not in buf:
            proc.kill()
            raise RuntimeError(f"Did not observe Checkpoint OK; stdout={buf!r}")

        shutil.copy2(wal_db, snap_db)
        shutil.copy2(f"{wal_db}.wal", snap_wal)
        proc.stdin.write(b"ROLLBACK;\n.quit\n")
        proc.stdin.flush()
        proc.wait(timeout=5)

        wal_parsed = parse_wal(snap_wal)
        if wal_parsed["frame_count"] == 0:
            raise AssertionError("Expected non-zero WAL frames during active uncommitted transaction checkpoint")
        types_seen = {fr["type"] for fr in wal_parsed["frames"]}
        # BTreeLeafInsert 와 SlotInsert 를 요구해 두면, 리프 삽입이나 힙 삽입이
        # 물리 델타로 되돌아가는 회귀를 이 검증기가 바로 잡습니다.
        for required_wt in ("BeginTxn", "PageDelta", "PageInit", "BTreeLeafInsert", "SlotInsert"):
            if required_wt not in types_seen:
                raise AssertionError(f"Expected {required_wt} in WAL, saw {types_seen}")

        print(
            f"SELF-TEST PASSED: all_types+split+free_pages={len(parsed['free_pages'])}, "
            f"__uniq_split_int_name nodes={parsed['indexes']['__uniq_split_int_name']['total_nodes']}, "
            f"persisted_stats tables={len(pstats['tables'])} indexes={len(pstats['indexes'])}, "
            f"WAL frames={wal_parsed['frame_count']} ({sorted(types_seen)}), "
            f"warnings={len(parsed['warnings'])}"
        )
        for w in parsed["warnings"]:
            print(f"  NOTE/WARNING: {w}")
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="Spec-driven binary format verifier for CanonDB")
    parser.add_argument("db_path", nargs="?", help="Path to .cdb database file")
    parser.add_argument("--wal", dest="wal_path", default=None, help="Path to .cdb.wal file (default: <db_path>.wal)")
    parser.add_argument("--compare-cli", dest="cli_path", default=None, help="Cross-check against canon_cli --inspect-json")
    parser.add_argument("--self-test", dest="self_test_cli", default=None, help="Generate fixture DB+WAL via canon_cli and verify end-to-end")
    parser.add_argument("--json", action="store_true", help="Print full parsed structure as JSON")
    args = parser.parse_args()

    if args.self_test_cli:
        run_self_test(args.self_test_cli)
        return 0
    if not args.db_path:
        parser.error("db_path is required unless --self-test is given")

    wal_path = args.wal_path if args.wal_path is not None else f"{args.db_path}.wal"
    summary = verify_db(args.db_path, wal_path)
    if args.cli_path:
        compare_with_inspector(summary, args.cli_path, args.db_path)

    if args.json:
        print(json.dumps(summary, indent=2, ensure_ascii=False))
    else:
        hdr = summary["file_header"]
        print(
            f"VERIFIED {args.db_path}: pages={hdr['page_count']}, "
            f"tables={len(summary['tables'])}, indexes={len(summary['indexes'])}, "
            f"free_pages={len(summary['free_pages'])}, crc_valid={hdr['crc_valid']}"
        )
        if "wal" in summary:
            print(f"VERIFIED WAL: bytes={summary['wal']['file_bytes']}, frames={summary['wal']['frame_count']}")
        if summary["warnings"]:
            print("WARNINGS:")
            for w in summary["warnings"]:
                print(f"  - {w}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
