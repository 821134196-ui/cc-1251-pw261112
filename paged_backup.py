#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
paged_backup.py — 页式表(paged table)的增量备份与恢复工具

设计要点
========
* 页身份 = (page_id, generation)。页被回收(free)后重新分配时 generation+1。
  恢复时只认页号会把旧世代的页镜像错误复活,因此备份页项与日志记录都携带
  generation,应用时旧世代镜像一律拒绝(stale skip)。
* 每次事务提交 = 一条原子 WAL 记录(单块、CRC 保护)。跨页更新要么整条可见、
  要么整条不可见 —— 写了一半的跨页事务永远不会成为可用恢复点。
* 全量备份复制所有存活页;增量备份只复制上次备份以来被修改/释放的页(dirty
  set)。备份是 fuzzy 的:拷贝途中可能有短事务提交,因此每个备份记录
  [begin_lsn, end_lsn] 窗口并内嵌该窗口的日志切片,恢复时重放切片把备份
  途中提交的事务补齐。
* 备份文件分块(HEADER/PAGES/LOGSLICE/END),逐块 CRC。只有读到 END 且全部
  校验通过的备份才是可用恢复点;中途损坏(含非末尾块)则整个备份作废。
* WAL 是前缀可用的:顺序截断/撕裂写只丢失截断点之后的记录。
* 恢复策略(增量链断裂时):
    - rollback : 跳过损坏增量,直接回退到上一完好备份的版本(不再重放 WAL);
    - replay   : 从上一完好版本出发继续重放主 WAL,直到 WAL 失效点。
  两者对比可给出确切的丢失窗口 (recovered_lsn, head_lsn]。LSN 是稠密提交
  序号(每个已提交事务 +1),因此窗口长度 = 丢失事务数,完全精确。
"""

from __future__ import annotations

import json
import os
import struct
import zlib
from dataclasses import dataclass, field
from pathlib import Path

PAGE_SIZE = 256

TABLE_MAGIC = b"PTBL"
WAL_MAGIC = b"WALB"
BAK_MAGIC = b"BKPB"

# 块头: magic(4) seq(8) payload_len(4) ; 块尾: crc32(4)
BLK_HDR = struct.Struct("<4sQI")
BLK_CRC = struct.Struct("<I")

# 事务记录头: txn_id(8) commit_lsn(8) n_ops(4)
TXN_HDR = struct.Struct("<QQI")
# 操作: kind(1) page_id(8) generation(8) data_len(4)
OP_HDR = struct.Struct("<BQQI")

OP_PUT = 0   # 写入/建立页 (page_id, generation, data)
OP_FREE = 1  # 释放页   (page_id, generation)

# 备份块类型
B_HEADER = 1
B_PAGES = 2
B_LOGSLICE = 3
B_END = 4


def crc32(b: bytes) -> int:
    return zlib.crc32(b) & 0xFFFFFFFF


# ---------------------------------------------------------------- 编解码

def encode_txn(txn_id: int, commit_lsn: int, ops: list[tuple]) -> bytes:
    """ops: [(kind, page_id, generation, data|None), ...]"""
    out = [TXN_HDR.pack(txn_id, commit_lsn, len(ops))]
    for kind, pid, gen, data in ops:
        d = data or b""
        out.append(OP_HDR.pack(kind, pid, gen, len(d)))
        out.append(d)
    return b"".join(out)


def decode_txn(buf: bytes, off: int = 0) -> tuple[tuple, int]:
    txn_id, lsn, n = TXN_HDR.unpack_from(buf, off)
    off += TXN_HDR.size
    ops = []
    for _ in range(n):
        kind, pid, gen, dlen = OP_HDR.unpack_from(buf, off)
        off += OP_HDR.size
        data = buf[off:off + dlen]
        off += dlen
        ops.append((kind, pid, gen, data))
    return (txn_id, lsn, ops), off


def _pack_block(magic: bytes, seq: int, payload: bytes) -> bytes:
    blk = BLK_HDR.pack(magic, seq, len(payload)) + payload
    return blk + BLK_CRC.pack(crc32(blk))


def block_offsets(path: Path, magic: bytes) -> list[tuple[int, int]]:
    """返回顺序有效的块 (offset, length) 列表,在第一个坏块/截断处停止。"""
    data = Path(path).read_bytes()
    out, off, seq = [], 0, 0
    while off + BLK_HDR.size + BLK_CRC.size <= len(data):
        m, s, plen = BLK_HDR.unpack_from(data, off)
        if m != magic or s != seq:
            break
        end = off + BLK_HDR.size + plen + BLK_CRC.size
        if end > len(data):
            break
        if crc32(data[off:end - 4]) != BLK_CRC.unpack_from(data, end - 4)[0]:
            break
        out.append((off, end - off))
        off, seq = end, seq + 1
    return out


# ---------------------------------------------------------------- WAL

@dataclass
class ScanStatus:
    reason: str       # ok | truncated_header | truncated_payload | bad_magic | crc_mismatch | seq_gap
    offset: int       # 失效点字节偏移
    blocks_ok: int    # 失效前完整块数


class Wal:
    """一个事务一个块,块级 CRC;顺序截断只影响尾部。"""

    def __init__(self, path: Path):
        self.path = Path(path)
        if not self.path.exists():
            self.path.write_bytes(b"")
        self._seq = len(block_offsets(self.path, WAL_MAGIC))

    def append_txn(self, txn_id: int, commit_lsn: int, ops: list[tuple]) -> None:
        payload = encode_txn(txn_id, commit_lsn, ops)
        with open(self.path, "ab") as f:
            f.write(_pack_block(WAL_MAGIC, self._seq, payload))
        self._seq += 1

    def scan(self) -> tuple[list[tuple], ScanStatus]:
        """顺序扫描,返回 (有效事务列表, 状态)。失效点之后的块一律不信。"""
        data = self.path.read_bytes()
        txns, off, seq = [], 0, 0
        while off < len(data):
            if len(data) - off < BLK_HDR.size + BLK_CRC.size:
                return txns, ScanStatus("truncated_header", off, seq)
            m, s, plen = BLK_HDR.unpack_from(data, off)
            if m != WAL_MAGIC:
                return txns, ScanStatus("bad_magic", off, seq)
            end = off + BLK_HDR.size + plen + BLK_CRC.size
            if end > len(data):
                return txns, ScanStatus("truncated_payload", off, seq)
            if crc32(data[off:end - 4]) != BLK_CRC.unpack_from(data, end - 4)[0]:
                return txns, ScanStatus("crc_mismatch", off, seq)
            if s != seq:
                return txns, ScanStatus("seq_gap", off, seq)
            txn, _ = decode_txn(data[off + BLK_HDR.size: end - BLK_CRC.size])
            txns.append(txn)
            off, seq = end, seq + 1
        return txns, ScanStatus("ok", off, seq)

    def txns_between(self, lo: int, hi: int) -> list[tuple]:
        """返回 commit_lsn ∈ (lo, hi] 的有效事务。"""
        txns, _ = self.scan()
        return [t for t in txns if lo < t[1] <= hi]


# ---------------------------------------------------------------- 清单 / 目录

class JsonFile:
    def __init__(self, path: Path, default: dict):
        self.path = Path(path)
        if self.path.exists():
            self.data = json.loads(self.path.read_text())
        else:
            self.data = dict(default)
            self.flush()

    def flush(self) -> None:
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp.write_text(json.dumps(self.data, indent=1, ensure_ascii=False))
        os.replace(tmp, self.path)


# ---------------------------------------------------------------- 页式表

class PagedTable:
    """定长页表。提交协议: 先写 WAL(原子单块), 再落表文件, 再记 dirty。"""

    def __init__(self, inst_dir: Path):
        self.dir = Path(inst_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.wal = Wal(self.dir / "table.wal")
        self.manifest = JsonFile(self.dir / "manifest.json",
                                 {"next_txn_id": 1, "next_lsn": 1, "last_commit_lsn": 0})
        self.dat_path = self.dir / "table.dat"
        # slots[pid] = {"gen": int, "live": bool, "data": bytes}
        self.slots: list[dict] = []
        self.dirty: dict[int, tuple] = {}   # pid -> 最新 op (kind, pid, gen, data)
        if self.dat_path.exists():
            self._load_dat()
        else:
            self._flush_dat()

    # -- table.dat: header(magic, n_slots) + 每槽 live(B) gen(Q) data(256) --
    SLOT = struct.Struct("<B7xQ")
    SLOT_STRIDE = SLOT.size + PAGE_SIZE

    def _flush_dat(self) -> None:
        with open(self.dat_path, "wb") as f:
            f.write(struct.pack("<4sQ", TABLE_MAGIC, len(self.slots)))
            for s in self.slots:
                f.write(self.SLOT.pack(1 if s["live"] else 0, s["gen"]))
                f.write(s["data"].ljust(PAGE_SIZE, b"\x00")[:PAGE_SIZE])

    def _load_dat(self) -> None:
        raw = self.dat_path.read_bytes()
        magic, n = struct.unpack_from("<4sQ", raw, 0)
        assert magic == TABLE_MAGIC
        off = 12
        for _ in range(n):
            live, gen = self.SLOT.unpack_from(raw, off)
            data = raw[off + self.SLOT.size: off + self.SLOT_STRIDE]
            self.slots.append({"gen": gen, "live": bool(live), "data": bytes(data)})
            off += self.SLOT_STRIDE

    def _write_slot(self, pid: int) -> None:
        s = self.slots[pid]
        with open(self.dat_path, "r+b") as f:
            f.seek(0)
            f.write(struct.pack("<4sQ", TABLE_MAGIC, len(self.slots)))
            f.seek(12 + pid * self.SLOT_STRIDE)
            f.write(self.SLOT.pack(1 if s["live"] else 0, s["gen"]))
            f.write(s["data"].ljust(PAGE_SIZE, b"\x00")[:PAGE_SIZE])

    def backup_manager(self) -> "BackupManager":
        if not hasattr(self, "_bm"):
            self._bm = BackupManager(self)
        return self._bm

    # -- 事务 --
    def begin(self) -> "Txn":
        return Txn(self)

    @property
    def last_commit_lsn(self) -> int:
        return self.manifest.data["last_commit_lsn"]

    def live_pages(self) -> list[tuple]:
        return [(OP_PUT, pid, s["gen"], s["data"])
                for pid, s in enumerate(self.slots) if s["live"]]


class Txn:
    def __init__(self, table: PagedTable):
        self.t = table
        self.ops: list[tuple] = []
        self._done = False

    def write(self, pid: int, data: bytes) -> None:
        s = self.t.slots[pid]
        assert s["live"], f"page {pid} 不存活"
        assert len(data) <= PAGE_SIZE
        self.ops.append((OP_PUT, pid, s["gen"], bytes(data)))

    def alloc(self, data: bytes) -> int:
        """优先复用死亡槽(generation+1),否则扩展新槽;需把本事务已暂存的分配算进去。"""
        assert len(data) <= PAGE_SIZE
        staged_pids = {op[1] for op in self.ops if op[0] == OP_PUT}
        staged_new = sum(1 for pid in staged_pids if pid >= len(self.t.slots))
        for pid, s in enumerate(self.t.slots):
            if not s["live"] and pid not in staged_pids:
                self.ops.append((OP_PUT, pid, s["gen"] + 1, bytes(data)))
                return pid
        pid = len(self.t.slots) + staged_new
        self.ops.append((OP_PUT, pid, 1, bytes(data)))
        return pid

    def free(self, pid: int) -> None:
        s = self.t.slots[pid]
        assert s["live"], f"page {pid} 不存活"
        self.ops.append((OP_FREE, pid, s["gen"], None))

    def commit(self) -> int:
        assert not self._done
        self._done = True
        m = self.t.manifest.data
        txn_id, lsn = m["next_txn_id"], m["next_lsn"]
        # 1) WAL 先行(单块原子)
        self.t.wal.append_txn(txn_id, lsn, self.ops)
        # 2) 落表文件 + 内存
        for kind, pid, gen, data in self.ops:
            while pid >= len(self.t.slots):
                self.t.slots.append({"gen": 0, "live": False, "data": b""})
            if kind == OP_PUT:
                self.t.slots[pid] = {"gen": gen, "live": True, "data": data}
            else:
                self.t.slots[pid]["live"] = False
            self.t._write_slot(pid)
            self.t.dirty[pid] = (kind, pid, gen, data)
        # 3) 清单
        m["next_txn_id"], m["next_lsn"], m["last_commit_lsn"] = txn_id + 1, lsn + 1, lsn
        self.t.manifest.flush()
        return lsn

    def abort(self) -> None:
        self._done = True
        self.ops.clear()


# ---------------------------------------------------------------- 备份

class BackupManager:
    def __init__(self, table: PagedTable):
        self.t = table
        self.bdir = table.dir / "backups"
        self.bdir.mkdir(exist_ok=True)
        self.catalog = JsonFile(self.bdir / "catalog.json", {"backups": []})

    def _backup(self, kind: str, interleave=None) -> dict:
        t = self.t
        begin_lsn = t.last_commit_lsn
        prev = self.catalog.data["backups"][-1] if self.catalog.data["backups"] else None
        if kind == "full":
            pages = t.live_pages()
            t.dirty.clear()
        else:
            assert prev is not None, "增量备份前必须已有全量备份"
            pages = list(t.dirty.values())   # 快照并清空 dirty set
            t.dirty.clear()
        # fuzzy 拷贝:逐页读取,途中允许短事务提交(interleave 钩子模拟)
        copied = []
        for i, op in enumerate(pages):
            kind_, pid, gen, _ = op
            if kind_ == OP_PUT:
                s = t.slots[pid]
                copied.append((OP_PUT, pid, s["gen"], bytes(s["data"])))
            else:
                copied.append(op)
            if interleave:
                interleave()
        end_lsn = t.last_commit_lsn
        slice_txns = t.wal.txns_between(begin_lsn, end_lsn)  # 补齐备份途中提交的事务

        bid = (prev["id"] + 1) if prev else 1
        entry = {"id": bid, "kind": kind, "file": f"{bid:04d}_{kind}.bak",
                 "base_id": prev["id"] if prev else 0,
                 "begin_lsn": begin_lsn, "end_lsn": end_lsn,
                 "n_pages": len(copied), "n_slice_txns": len(slice_txns)}
        header = dict(entry); header.pop("file")
        blocks = [_pack_block(BAK_MAGIC, 0, json.dumps(header).encode())]
        payload = struct.pack("<I", len(copied))
        for op in copied:
            payload += OP_HDR.pack(op[0], op[1], op[2], len(op[3] or b"")) + (op[3] or b"")
        blocks.append(_pack_block(BAK_MAGIC, 1, payload))
        sl = struct.pack("<I", len(slice_txns)) + b"".join(
            encode_txn(*tx) for tx in slice_txns)
        blocks.append(_pack_block(BAK_MAGIC, 2, sl))
        file_crc = crc32(b"".join(blocks))
        blocks.append(_pack_block(BAK_MAGIC, 3, struct.pack("<QI", end_lsn, file_crc)))
        (self.bdir / entry["file"]).write_bytes(b"".join(blocks))
        self.catalog.data["backups"].append(entry)
        self.catalog.flush()
        return entry


def full_backup(table: PagedTable, interleave=None) -> dict:
    return table.backup_manager()._backup("full", interleave)


def incr_backup(table: PagedTable, interleave=None) -> dict:
    return table.backup_manager()._backup("incr", interleave)


# ---------------------------------------------------------------- 备份文件校验

@dataclass
class BakValidation:
    complete: bool
    reason: str           # ok | truncated | crc_mismatch | bad_magic | seq_gap | bad_end_crc | no_end
    fail_offset: int
    blocks_ok: int
    header: dict | None = None
    pages: list = field(default_factory=list)
    slice_txns: list = field(default_factory=list)
    end_lsn: int = 0


def validate_backup(path: Path) -> BakValidation:
    """备份是整体恢复点: 任何非末尾损坏/截断都使整个备份作废。"""
    data = Path(path).read_bytes()
    off, seq, blocks = 0, 0, []
    while off < len(data):
        if len(data) - off < BLK_HDR.size + BLK_CRC.size:
            return BakValidation(False, "truncated", off, seq)
        m, s, plen = BLK_HDR.unpack_from(data, off)
        if m != BAK_MAGIC:
            return BakValidation(False, "bad_magic", off, seq)
        end = off + BLK_HDR.size + plen + BLK_CRC.size
        if end > len(data):
            return BakValidation(False, "truncated", off, seq)
        if crc32(data[off:end - 4]) != BLK_CRC.unpack_from(data, end - 4)[0]:
            return BakValidation(False, "crc_mismatch", off, seq)
        if s != seq:
            return BakValidation(False, "seq_gap", off, seq)
        blocks.append(data[off + BLK_HDR.size:end - BLK_CRC.size])
        off, seq = end, seq + 1
    if len(blocks) < 4:
        return BakValidation(False, "no_end", off, seq)
    end_lsn, file_crc = struct.unpack("<QI", blocks[-1][:12])
    # 重算前 3 块(HEADER/PAGES/LOGSLICE)的 crc —— 与写入端 file_crc 口径一致
    offs = block_offsets(path, BAK_MAGIC)
    if len(offs) != 4:
        return BakValidation(False, "no_end", off, seq)
    prefix = b"".join(data[o:o + l] for o, l in offs[:3])
    if crc32(prefix) != file_crc:
        return BakValidation(False, "bad_end_crc", off, seq)
    header = json.loads(blocks[0].decode())
    pages, poff = [], 0
    (n,) = struct.unpack_from("<I", blocks[1], 0); poff = 4
    for _ in range(n):
        kind, pid, gen, dlen = OP_HDR.unpack_from(blocks[1], poff); poff += OP_HDR.size
        d = blocks[1][poff:poff + dlen]; poff += dlen
        pages.append((kind, pid, gen, d if kind == OP_PUT else None))
    slice_txns, soff = [], 4
    (ns,) = struct.unpack_from("<I", blocks[2], 0)
    for _ in range(ns):
        txn, soff = decode_txn(blocks[2], soff)
        slice_txns.append(txn)
    return BakValidation(True, "ok", off, seq, header, pages, slice_txns, end_lsn)


# ---------------------------------------------------------------- 恢复

class ChainInconsistent(Exception):
    pass


@dataclass
class RecoveryResult:
    image: dict                 # pid -> (gen, data)
    recovered_lsn: int
    head_lsn: int
    strategy: str
    chain_log: list             # 每个备份文件的处理记录
    wal_status: str
    stale_skipped: int          # 被 generation 守卫拒绝的旧世代页项
    wal_replayed: int           # 从主 WAL 重放的事务数
    @property
    def loss_window(self) -> tuple[int, int]:
        """确切丢失窗口 (recovered_lsn, head_lsn];长度即丢失事务数。"""
        return (self.recovered_lsn, self.head_lsn)
    @property
    def lost_count(self) -> int:
        return max(0, self.head_lsn - self.recovered_lsn)


def _apply_snapshot_op(image: dict, op: tuple, use_gen: bool, stats: dict) -> None:
    """备份页项(快照语义): 世代更新者胜;旧世代拒绝。"""
    kind, pid, gen, data = op
    cur = image.get(pid)
    if not use_gen:
        if kind == OP_PUT:
            image[pid] = (gen, data)
        else:
            image.pop(pid, None)
        return
    if cur is not None and gen < cur[0]:
        stats["stale"] += 1
        return
    if kind == OP_PUT:
        image[pid] = (gen, data)
    else:
        image.pop(pid, None)


def _apply_log_txn(image: dict, txn: tuple, use_gen: bool, stats: dict) -> None:
    """日志记录(顺序语义): 世代必须衔接,否则视为损坏并停止。"""
    _txn_id, _lsn, ops = txn
    for kind, pid, gen, data in ops:
        cur = image.get(pid)
        if kind == OP_PUT:
            if use_gen and cur is not None and gen < cur[0]:
                stats["stale"] += 1
                continue
            if use_gen and cur is not None and gen > cur[0]:
                raise ChainInconsistent(f"page {pid}: 日志世代 {gen} 跳过当前 {cur[0]}")
            image[pid] = (gen, data)
        else:
            if cur is None:
                continue                      # 幂等: 已释放
            if use_gen and gen < cur[0]:
                stats["stale"] += 1           # 旧世代的 FREE,镜像已是更新世代
                continue
            if use_gen and gen > cur[0]:
                raise ChainInconsistent(f"page {pid}: FREE 世代 {gen} 跳过当前 {cur[0]}")
            del image[pid]


def recover(inst_dir: Path, strategy: str = "replay",
            use_generations: bool = True) -> RecoveryResult:
    """
    strategy:
      "rollback" — 增量链断裂时,跳过损坏增量及其后续,直接回退到上一完好版本;
      "replay"   — 从上一完好版本出发,继续重放主 WAL 直到失效点。
    链完好时两者相同: 链 + 主 WAL 尾部。
    """
    assert strategy in ("rollback", "replay")
    inst_dir = Path(inst_dir)
    manifest = json.loads((inst_dir / "manifest.json").read_text())
    head_lsn = manifest["last_commit_lsn"]
    catalog = json.loads((inst_dir / "backups" / "catalog.json").read_text())["backups"] \
        if (inst_dir / "backups" / "catalog.json").exists() else []

    image: dict[int, tuple] = {}
    stats = {"stale": 0}
    chain_log, covered, chain_broken = [], 0, False
    prev_id = 0
    for e in catalog:
        v = validate_backup(inst_dir / "backups" / e["file"])
        if not v.complete:
            chain_log.append({"file": e["file"], "status": f"INVALID({v.reason}@{v.fail_offset})"})
            chain_broken = True
            break
        if v.header["base_id"] != prev_id:
            chain_log.append({"file": e["file"], "status": "BASE_MISMATCH"})
            chain_broken = True
            break
        for op in v.pages:
            _apply_snapshot_op(image, op, use_generations, stats)
        for txn in v.slice_txns:
            if txn[1] <= covered:
                continue          # 已被先前备份覆盖的日志切片,去重跳过
            _apply_log_txn(image, txn, use_generations, stats)
        covered = max(covered, v.end_lsn)   # 覆盖窗口只前进不回退
        prev_id = v.header["id"]
        chain_log.append({"file": e["file"], "status": "ok", "covered_lsn": covered})

    wal_replayed, wal_status = 0, "not_used"
    if not chain_broken or strategy == "replay":
        wal = Wal(inst_dir / "table.wal")
        txns, st = wal.scan()
        wal_status = st.reason if st.reason != "ok" else "ok"
        for txn in txns:
            if txn[1] > covered:
                _apply_log_txn(image, txn, use_generations, stats)
                covered = txn[1]
                wal_replayed += 1
    return RecoveryResult(image, covered, head_lsn, strategy, chain_log,
                          wal_status, stats["stale"], wal_replayed)


# ---------------------------------------------------------------- 演示

if __name__ == "__main__":
    import shutil, tempfile
    d = Path(tempfile.mkdtemp(prefix="paged_demo_"))
    t = PagedTable(d)
    tx = t.begin(); p0 = tx.alloc(b"hello"); p1 = tx.alloc(b"world"); tx.commit()
    tx = t.begin(); tx.write(p0, b"hello v2"); tx.commit()
    full_backup(t)
    tx = t.begin(); tx.write(p1, b"world v2"); tx.commit()
    incr_backup(t)
    tx = t.begin(); tx.free(p0); tx.commit()          # 回收 p0
    tx = t.begin(); q = tx.alloc(b"reused"); tx.commit()  # 复用槽位, generation+1
    incr_backup(t)
    r = recover(d, strategy="replay")
    print(f"恢复到 lsn={r.recovered_lsn} (head={r.head_lsn}), 丢失 {r.lost_count} 事务")
    print("镜像:", {pid: (g, d.rstrip(b'\x00')) for pid, (g, d) in r.image.items()})
    shutil.rmtree(d)
