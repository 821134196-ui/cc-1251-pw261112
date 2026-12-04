#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
validate_recovery.py — paged_backup 的恢复正确性校验与丢失窗口对比

场景:
  S1  WAL 顺序截断:        截断点之后的事务丢失,之前的一个不少
  S2  增量备份非末尾块 CRC 失败: 对比 [跳过损坏增量直接回退] vs [前一完整版本+WAL重放]
  S3  页回收重用:          generation 守卫拒绝旧世代页镜像;只认页号会复活旧数据
  S4  跨页更新写了一半:     撕裂的 WAL 尾块不可见;fuzzy 备份的撕裂页由日志切片补齐
  S5  备份文件顺序截断:     部分写出的备份不是可用恢复点

不变式: 任何恢复结果都必须等于"提交历史在某个 LSN 处的前缀重放"(oracle),
即恢复点永远落在事务边界上,跨页事务从不出现一半。
"""
import json
import shutil
import struct
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import paged_backup as pb

WORKDIR = Path(tempfile.mkdtemp(prefix="paged_validate_"))
PIN = WORKDIR / "pristine"          # 原始实例(各场景从这里拷贝)
TXNS: list = []                     # pristine WAL 中的全部已提交事务(oracle 数据源)
FAILED = 0


def check(cond: bool, msg: str) -> None:
    global FAILED
    if not cond:
        FAILED += 1
    print(f"      {'✓' if cond else '✗'} {msg}")


def oracle(upto_lsn: int) -> dict:
    """把提交历史顺序重放到 upto_lsn —— 恢复结果的基准。"""
    img, stats = {}, {"stale": 0}
    for txn in TXNS:
        if txn[1] <= upto_lsn:
            pb._apply_log_txn(img, txn, True, stats)
    return img


def show(r: "pb.RecoveryResult", label: str) -> None:
    lo, hi = r.loss_window
    win = ("空(无丢失)" if r.lost_count == 0
           else f"({lo}, {hi}] = T{lo + 1}..T{hi} 共 {r.lost_count} 个事务")
    print(f"      {label}: 恢复到 lsn={r.recovered_lsn:<2} 丢失窗口 {win}")


def fresh(tag: str) -> Path:
    d = WORKDIR / tag
    shutil.copytree(PIN, d)
    return d


# ---------------------------------------------------------------- 构建实例

def build_instance(d: Path) -> None:
    """13 个事务(LSN 稠密 = 事务号),含跨页事务、页回收重用、fuzzy 增量备份。"""
    t = pb.PagedTable(d)
    tx = t.begin(); p0 = tx.alloc(b"p0@v1"); p1 = tx.alloc(b"p1@v1"); p2 = tx.alloc(b"p2@v1"); tx.commit()   # T1
    tx = t.begin(); tx.write(p0, b"p0@v2"); tx.write(p1, b"p1@v2"); tx.commit()                              # T2
    pb.full_backup(t)                                                        # F1  覆盖到 lsn=2
    tx = t.begin(); tx.write(p1, b"p1@v3"); tx.write(p2, b"p2@v3"); tx.commit()                              # T3 跨页
    tx = t.begin(); p3 = tx.alloc(b"p3@v1"); tx.write(p0, b"p0@v4"); tx.commit()                             # T4
    pb.incr_backup(t)                                                        # I1  覆盖到 lsn=4
    tx = t.begin(); tx.free(p1); tx.commit()                                  # T5 回收 p1
    tx = t.begin(); q = tx.alloc(b"p1@gen2"); assert q == p1                  # T6 复用槽位 gen->2
    tx.write(p2, b"p2@v6"); tx.commit()
    # I2 是 fuzzy 的: 拷贝第 1 页后,跨 3 页事务 T7 提交,再拷第 2 页
    fired = {"done": False}
    def interleave():
        if not fired["done"]:
            fired["done"] = True
            tx = t.begin()
            tx.write(p0, b"p0@v7"); tx.write(p2, b"p2@v7"); tx.write(p1, b"p1@gen2-v7")
            tx.commit()                                                      # T7 跨 3 页
    pb.incr_backup(t, interleave=interleave)                                 # I2  覆盖到 lsn=7, 切片=[T7]
    tx = t.begin(); tx.write(p3, b"p3@v8"); tx.commit()                       # T8
    tx = t.begin(); tx.free(p3); tx.commit()                                  # T9 回收 p3
    tx = t.begin(); q = tx.alloc(b"p3@gen2"); assert q == p3; tx.commit()     # T10 复用 gen->2
    pb.incr_backup(t)                                                        # I3  覆盖到 lsn=10
    tx = t.begin(); tx.write(p0, b"p0@v11"); tx.commit()                      # T11 ┐
    tx = t.begin(); tx.write(p1, b"p1@gen2-v12"); tx.write(p2, b"p2@v12"); tx.commit()  # T12 ┼ 只在 WAL
    tx = t.begin(); tx.write(p0, b"p0@v13"); tx.commit()                      # T13 ┘ head=13


# ---------------------------------------------------------------- 场景

def s1_wal_truncation() -> None:
    print("[S1] WAL 顺序截断 —— 前缀可用,截断点后的事务精确丢失")
    blocks = pb.block_offsets(PIN / "table.wal", pb.WAL_MAGIC)
    full_len = (PIN / "table.wal").stat().st_size
    cuts = [
        ("完整 WAL",          full_len),
        ("截断到 T12 块尾",   blocks[11][0] + blocks[11][1]),
        ("T11 块中间撕裂",    blocks[10][0] + 10),
        ("截断到 T10 块尾",   blocks[9][0] + blocks[9][1]),
        ("WAL 清空",          0),
    ]
    for name, cut in cuts:
        d = fresh("s1_" + name)
        walp = d / "table.wal"
        walp.write_bytes(walp.read_bytes()[:cut])
        r = pb.recover(d, "replay")
        k = len(pb.block_offsets(walp, pb.WAL_MAGIC))   # 完整事务块数
        expect = max(10, k)                              # 链已覆盖到 lsn=10
        check(r.recovered_lsn == expect and r.image == oracle(expect),
              f"{name:<12} recovered={r.recovered_lsn} (期望 {expect}), wal={r.wal_status}")
        show(r, f"  └ {name}")


def s2_incr_corruption() -> None:
    print("[S2] 增量备份 I2 非末尾块 CRC 失败 —— 两种恢复策略的丢失窗口对比")
    blocks = pb.block_offsets(PIN / "table.wal", pb.WAL_MAGIC)

    def corrupt_i2(d: Path) -> None:
        f = d / "backups" / "0003_incr.bak"
        offs = pb.block_offsets(f, pb.BAK_MAGIC)          # [HEADER, PAGES, LOGSLICE, END]
        data = bytearray(f.read_bytes())
        pos = offs[1][0] + pb.BLK_HDR.size + 5            # PAGES 块(非末尾)负载
        data[pos] ^= 0xFF
        f.write_bytes(bytes(data))

    d = fresh("s2")
    corrupt_i2(d)
    v = pb.validate_backup(d / "backups" / "0003_incr.bak")
    check(not v.complete and v.reason == "crc_mismatch",
          f"I2 非末尾块校验失败被检出 (reason={v.reason}, blocks_ok={v.blocks_ok})")
    ra = pb.recover(d, "rollback")     # A: 跳过损坏增量直接回退
    rb = pb.recover(d, "replay")       # B: 前一完整版本 + WAL 重放
    check(ra.recovered_lsn == 4 and ra.image == oracle(4), "策略A 回退到 I1 末尾(lsn=4)")
    check(rb.recovered_lsn == 13 and rb.image == oracle(13), "策略B 经 WAL 重放到 head(lsn=13)")
    print("      策略对比 (head_lsn=13):")
    show(ra, "A 跳过损坏增量直接回退")
    show(rb, "B 前一完整版本+WAL重放")

    d2 = fresh("s2b")
    corrupt_i2(d2)                     # 同样损坏 I2,且 WAL 也只幸存到 T12
    walp = d2 / "table.wal"
    walp.write_bytes(walp.read_bytes()[: blocks[11][0] + blocks[11][1]])
    ra2 = pb.recover(d2, "rollback")
    rb2 = pb.recover(d2, "replay")
    check(rb2.recovered_lsn == 12 and rb2.image == oracle(12), "WAL 截断时策略B 恢复到 lsn=12")
    print("      策略对比 (I2 损坏 且 WAL 截断到 T12, head_lsn=13):")
    show(ra2, "A 跳过损坏增量直接回退")
    show(rb2, "B 前一完整版本+WAL重放")


def _write_backup_file(path: Path, header: dict, pages: list, slice_txns: list, covered: int) -> None:
    pp = struct.pack("<I", len(pages))
    for kind, pid, gen, data in pages:
        d_ = data or b""
        pp += pb.OP_HDR.pack(kind, pid, gen, len(d_)) + d_
    sl = struct.pack("<I", len(slice_txns)) + b"".join(pb.encode_txn(*t) for t in slice_txns)
    blocks = [pb._pack_block(pb.BAK_MAGIC, 0, json.dumps(header).encode()),
              pb._pack_block(pb.BAK_MAGIC, 1, pp),
              pb._pack_block(pb.BAK_MAGIC, 2, sl)]
    fc = pb.crc32(b"".join(blocks))
    blocks.append(pb._pack_block(pb.BAK_MAGIC, 3, struct.pack("<QI", covered, fc)))
    path.write_bytes(b"".join(blocks))


def s3_page_reuse() -> None:
    print("[S3] 页回收重用 —— 恢复不能只认页号,generation 守卫拒绝旧世代镜像")
    r0 = pb.recover(PIN, "replay")
    check(r0.image == oracle(13) and r0.image[1][0] == 2 and r0.image[3][0] == 2,
          "正常恢复: p1/p3 均为复用后的 gen=2 镜像")

    d = fresh("s3")
    # 伪装成链尾新增量(元数据合法: base 指向 I3, 窗口 (10,10] 不含新事务),
    # 但页内容是旧世代镜像 —— 模拟错装/篡改的备份内容。
    # p3 在 T11..T13 中未被触及, 旧世代数据一旦误用会一直留到最终镜像里。
    stale_pages = [(pb.OP_PUT, 1, 1, b"p1@v1-STALE"), (pb.OP_PUT, 3, 1, b"p3@v1-STALE")]
    header = {"id": 5, "kind": "incr", "base_id": 4, "begin_lsn": 10, "end_lsn": 10,
              "n_pages": 2, "n_slice_txns": 0}
    _write_backup_file(d / "backups" / "0005_incr.bak", header, stale_pages, [], 10)
    cat_p = d / "backups" / "catalog.json"
    cat = json.loads(cat_p.read_text())
    cat["backups"].append(dict(header, file="0005_incr.bak"))
    cat_p.write_text(json.dumps(cat))

    r1 = pb.recover(d, "replay")                            # 世代守卫开
    check(r1.stale_skipped == 2 and r1.image == oracle(13),
          f"守卫开启: 2 个旧世代页项被拒绝 (stale_skipped={r1.stale_skipped}), 镜像正确")
    r2 = pb.recover(d, "replay", use_generations=False)     # 只认页号
    check(r2.image != oracle(13) and r2.image.get(3, (0, b""))[1] == b"p3@v1-STALE",
          "只认页号: p3 被旧世代镜像复活(gen1 旧数据顶替 gen2) —— 镜像损坏(对照组)")


def s4_torn_cross_page() -> None:
    print("[S4] 跨页更新写了一半 —— 不能成为可用恢复点")
    # (a) WAL 尾块撕裂: T14 跨 3 页,块只写出一半(崩溃)
    d = fresh("s4a")
    payload = pb.encode_txn(14, 14, [(pb.OP_PUT, 0, 1, b"p0@v14"),
                                     (pb.OP_PUT, 1, 2, b"p1@v14"),
                                     (pb.OP_PUT, 2, 1, b"p2@v14")])
    blk = pb._pack_block(pb.WAL_MAGIC, 13, payload)
    with open(d / "table.wal", "ab") as f:
        f.write(blk[: len(blk) // 2])
    r = pb.recover(d, "replay")
    check(r.wal_status == "truncated_payload", f"撕裂尾块被识别 ({r.wal_status})")
    check(r.recovered_lsn == 13 and r.image == oracle(13),
          "T14 整体不可见: 3 个页一个都没被应用,恢复点仍在 T13")

    # (b) fuzzy 备份撕裂: I2 的页镜像横跨 T7 提交点
    v = pb.validate_backup(PIN / "backups" / "0003_incr.bak")
    pages = {pid: (gen, data) for kind, pid, gen, data in v.pages if kind == pb.OP_PUT}
    check(pages[1][1] == b"p1@gen2" and pages[2][1] == b"p2@v7",
          "I2 页镜像撕裂: p1 取自 T7 提交前, p2 取自 T7 提交后")
    check(len(v.slice_txns) == 1 and v.slice_txns[0][1] == 7,
          "I2 内嵌日志切片恰好含 T7 (补齐备份途中提交的短事务)")
    img, stats = oracle(6), {"stale": 0}
    for op in v.pages:
        pb._apply_snapshot_op(img, op, True, stats)
    check(img != oracle(6) and img != oracle(7),
          "只用 I2 页镜像 = 撕裂状态, 不是一致恢复点")
    r = pb.recover(PIN, "replay")
    check(r.image == oracle(13), "页镜像+日志切片重放 = 一致状态, 撕裂从未暴露")


def s5_backup_truncation() -> None:
    print("[S5] 备份文件顺序截断 —— 部分写出的增量不是恢复点")
    rel = "backups/0003_incr.bak"
    offs = pb.block_offsets(PIN / rel, pb.BAK_MAGIC)
    full_len = (PIN / rel).stat().st_size
    cuts = [
        ("完整",            full_len,                        True),
        ("截到 LOGSLICE 后", offs[2][0] + offs[2][1],         False),
        ("截到 PAGES 后",    offs[1][0] + offs[1][1],         False),
        ("PAGES 块中间",     offs[1][0] + 8,                  False),
        ("截到 HEADER 后",   offs[0][0] + offs[0][1],         False),
    ]
    for name, cut, usable in cuts:
        d = fresh("s5_" + name)
        f = d / rel
        f.write_bytes(f.read_bytes()[:cut])
        v = pb.validate_backup(f)
        check(v.complete == usable, f"{name:<12} 备份可用性 = {usable}")
        ra, rb = pb.recover(d, "rollback"), pb.recover(d, "replay")
        if usable:
            check(ra.recovered_lsn == 13 and rb.recovered_lsn == 13, "  └ 两策略均恢复到 head")
        else:
            check(ra.recovered_lsn == 4 and ra.image == oracle(4), "  └ 策略A 回退到 lsn=4")
            check(rb.recovered_lsn == 13 and rb.image == oracle(13), "  └ 策略B 重放到 lsn=13")
            show(ra, f"  └ A({name})")
            show(rb, f"  └ B({name})")


# ---------------------------------------------------------------- main

def main() -> int:
    global TXNS
    build_instance(PIN)
    TXNS, st = pb.Wal(PIN / "table.wal").scan()
    assert st.reason == "ok" and len(TXNS) == 13
    print(f"工作目录: {WORKDIR}")
    print(f"实例: 13 个事务, 备份链 F1(lsn<=2) -> I1(4) -> I2(7) -> I3(10), head_lsn=13")
    r = pb.recover(PIN, "replay")
    check(r.recovered_lsn == 13 and r.image == oracle(13), "基线: 无损坏时全量+增量+WAL尾 恢复到 head")
    print()
    s1_wal_truncation();      print()
    s2_incr_corruption();     print()
    s3_page_reuse();          print()
    s4_torn_cross_page();     print()
    s5_backup_truncation();   print()
    if FAILED:
        print(f"失败: {FAILED} 项校验未通过")
        return 1
    print("全部校验通过 ✓")
    return 0


if __name__ == "__main__":
    sys.exit(main())
