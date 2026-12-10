"""WAL 预写日志恢复：扫描、tx 剔除、提交契约、断尾、回放与硬错误。"""

import io
import os
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import bson_codec as bson  # noqa: E402
from app import wal as wal_mod  # noqa: E402
from app.store import Store  # noqa: E402


def write_frame(tx, doc_id, rev, deleted=None, **extra):
    items = [("_id", doc_id), ("rev", bson.Int64(rev)), ("tx", tx)]
    if deleted is not None:
        items.append(("deleted", deleted))
    items.extend(extra.items())
    return bson.encode_document(items)


def commit_frame(tx, lsn):
    return bson.encode_document([("tx", tx), ("lsn", bson.Int64(lsn))])


def cold_doc(doc_id, rev, deleted=None, **extra):
    items = [("_id", doc_id), ("rev", bson.Int64(rev))]
    if deleted is not None:
        items.append(("deleted", deleted))
    items.extend(extra.items())
    return bson.encode_document(items)


class SlowStream:
    """伪装慢流：每次只吐小块，验证扫描器内部缓冲有界。"""

    def __init__(self, data, chunk=37):
        self._buf = data
        self._chunk = chunk

    def read(self, n=-1):
        n = min(n, self._chunk)
        out, self._buf = self._buf[:n], self._buf[n:]
        return out


class StripTxTests(unittest.TestCase):
    def test_strip_tx_removes_only_top_level_tx(self):
        frame = write_frame("t1", "a", 5, v="x", nested={"tx": "inner", "k": 1})
        out = wal_mod.strip_tx(frame)
        doc = bson.parse_document(out)
        self.assertIsNone(doc.get("tx"))
        self.assertEqual(doc.get("_id").value, "a")
        # 内层同名 tx 不受影响
        nested = doc.get("nested").value
        self.assertEqual(next(e for e in nested if e.name == "tx").value, "inner")
        # 外层长度前缀与实际一致（parse_document 已强制）
        self.assertEqual(int.from_bytes(out[:4], "little"), len(out))

    def test_strip_tx_preserves_other_bytes_and_order(self):
        frame = write_frame("t1", "a", 5, blob=bson.Binary(b"\xde\xad\xbe\xef", 7))
        out = wal_mod.strip_tx(frame)
        ref = cold_doc("a", 5, blob=bson.Binary(b"\xde\xad\xbe\xef", 7))
        self.assertEqual(out, ref)  # 其余元素逐字节、顺序一致

    def test_strip_tx_when_last_element(self):
        frame = write_frame("t1", "a", 5)  # tx 是最后一个元素
        out = wal_mod.strip_tx(frame)
        self.assertEqual(out, cold_doc("a", 5))


class ScannerTests(unittest.TestCase):
    def test_commit_frame_contract(self):
        report = wal_mod.scan_wal(io.BytesIO(commit_frame("t", 3)))
        self.assertTrue(report.ok)
        self.assertEqual(report.commit_frames, 1)
        # 只有提交帧、没有写帧 -> 提交事务零写帧，未提交为 0
        self.assertEqual(report.committed_txn_count, 1)
        self.assertEqual(report.applied_txn_count, 1)

    def test_tail_under_four_bytes_is_half_frame_not_error(self):
        data = write_frame("t", "a", 1) + commit_frame("t", 1) + b"\x10\x20\x30"
        report = wal_mod.scan_wal(io.BytesIO(data))
        self.assertTrue(report.ok)
        self.assertIsNotNone(report.half_frame)
        self.assertEqual(report.half_frame.byte_length, 3)
        self.assertIsNone(report.half_frame.declared_length)
        self.assertEqual(report.half_frame.offset, len(data) - 3)

    def test_legal_length_but_incomplete_body_is_half_frame(self):
        good = write_frame("t", "a", 1) + commit_frame("t", 1)
        half = (120).to_bytes(4, "little") + b"\x00" * 10
        report = wal_mod.scan_wal(io.BytesIO(good + half))
        self.assertTrue(report.ok)
        self.assertEqual(report.half_frame.declared_length, 120)
        self.assertEqual(report.half_frame.byte_length, 14)

    def test_illegal_length_hard_error(self):
        bad = (3).to_bytes(4, "little") + b"\x00" * 8
        report = wal_mod.scan_wal(io.BytesIO(write_frame("t", "a", 1) + bad))
        self.assertFalse(report.ok)
        self.assertTrue(any("长度字段非法" in e["reason"] for e in report.errors))
        self.assertIn("offset", report.errors[0])
        self.assertIn("doc_index", report.errors[0])

    def test_oversize_length_hard_error(self):
        huge = (bson.MAX_DOC_BYTES + 1).to_bytes(4, "little") + b"\x00" * 8
        report = wal_mod.scan_wal(io.BytesIO(huge))
        self.assertFalse(report.ok)
        self.assertTrue(any("超过单篇上限" in e["reason"] for e in report.errors))

    def test_corrupt_complete_frame_hard_error(self):
        frame = bytearray(write_frame("t", "a", 1))
        frame[4] = 0x11  # 非法类型
        report = wal_mod.scan_wal(io.BytesIO(bytes(frame)))
        self.assertFalse(report.ok)
        self.assertTrue(any("完整帧 BSON 有误" in e["reason"] for e in report.errors))

    def test_duplicate_commit_rejected(self):
        data = write_frame("t", "a", 1) + commit_frame("t", 1) + commit_frame("t", 2)
        report = wal_mod.scan_wal(io.BytesIO(data))
        self.assertTrue(any("重复提交" in e["reason"] for e in report.errors))

    def test_write_after_commit_rejected(self):
        data = write_frame("t", "a", 1) + commit_frame("t", 1) + write_frame("t", "a", 2)
        report = wal_mod.scan_wal(io.BytesIO(data))
        self.assertTrue(any("提交之后不允许续写" in e["reason"] for e in report.errors))

    def test_lsn_conflict_rejected(self):
        data = (
            write_frame("x", "a", 1)
            + write_frame("y", "b", 1)
            + commit_frame("x", 9)
            + commit_frame("y", 9)
        )
        report = wal_mod.scan_wal(io.BytesIO(data))
        self.assertTrue(any("lsn 冲突" in e["reason"] for e in report.errors))

    def test_commit_frame_extra_field_rejected(self):
        bad = bson.encode_document(
            [("tx", "z"), ("lsn", bson.Int64(1)), ("payload", "no")]
        )
        report = wal_mod.scan_wal(io.BytesIO(bad))
        self.assertTrue(any("多余字段" in e["reason"] for e in report.errors))

    def test_commit_negative_lsn_rejected(self):
        bad = bson.encode_document([("tx", "z"), ("lsn", bson.Int64(-1))])
        report = wal_mod.scan_wal(io.BytesIO(bad))
        self.assertTrue(any("非负" in e["reason"] for e in report.errors))

    def test_write_frame_empty_tx_rejected(self):
        bad = bson.encode_document(
            [("_id", "a"), ("rev", bson.Int64(1)), ("tx", "")]
        )
        report = wal_mod.scan_wal(io.BytesIO(bad))
        self.assertTrue(any("非空字符串" in e["reason"] for e in report.errors))

    def test_uncommitted_transaction_reported(self):
        data = (
            write_frame("open", "a", 1)
            + write_frame("done", "b", 1)
            + commit_frame("done", 1)
        )
        report = wal_mod.scan_wal(io.BytesIO(data))
        self.assertTrue(report.ok)
        self.assertEqual(report.uncommitted_txns, ["open"])
        # 未提交写帧不进入回放序列
        applied = [w.doc_id for w in wal_mod.iter_apply_writes(report)]
        self.assertEqual(applied, ["b"])

    def test_slow_stream_half_frame(self):
        data = write_frame("t", "a", 1) + commit_frame("t", 1) + b"\xab\xcd"
        report = wal_mod.scan_wal(SlowStream(data))
        self.assertTrue(report.ok)
        self.assertIsNotNone(report.half_frame)


class StoreRecoveryBase(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="wal-test-")
        self.store = Store(self.root)

    def tearDown(self):
        self.store.close()
        shutil.rmtree(self.root, ignore_errors=True)

    def recover(self, stream_or_blob, name="recover.bson", dry_run=False):
        stream = (
            stream_or_blob
            if hasattr(stream_or_blob, "read")
            else io.BytesIO(stream_or_blob)
        )
        return self.store.recover_wal_stream(stream, name, dry_run)


class RecoveryApplyTests(StoreRecoveryBase):
    def _interleaved_wal(self):
        return b"".join(
            [
                write_frame("tx-A", "doc-1", 1, v="a1"),
                write_frame("tx-B", "doc-2", 1, v="b1"),
                write_frame("tx-A", "doc-1", 2, v="a2"),
                write_frame("tx-C", "doc-4", 1),  # 未提交
                commit_frame("tx-B", 10),
                write_frame("tx-A", "doc-3", 5, v="a3"),
                commit_frame("tx-A", 20),
                (120).to_bytes(4, "little") + b"\x00" * 6,  # 断尾半帧
            ]
        )

    def test_recovery_applies_committed_in_lsn_order(self):
        info, stats, report = self.recover(self._interleaved_wal())
        self.assertEqual(info.kind, "wal")
        self.assertEqual(info.status, "active")
        # tx-B(lsn10) 与 tx-A(lsn20) 应用；tx-C 未提交舍弃
        self.assertEqual(info.wal_txn_count, 2)
        self.assertEqual(report["uncommitted_txns"], ["tx-C"])
        self.assertIsNotNone(report["half_frame"])
        # doc-1/doc-2/doc-3 入库，doc-4（未提交）不存在
        ids = {r["doc_id"] for r in self.store.list_records(100, 0, True)["items"]}
        self.assertEqual(ids, {"doc-1", "doc-2", "doc-3"})
        _, meta = self.store.get_record_frame("doc-1")
        self.assertEqual(meta["rev"], 2)  # 同 tx 内按帧序套到最后一帧
        # doc-1 同 _id 两次套用（2 次 upsert）+ doc-2 + doc-3
        self.assertEqual(stats.accepted, 4)
        self.assertEqual(stats.total, 4)

    def test_stripped_frame_has_no_tx_and_original_bytes_kept(self):
        blob = write_frame("tx-A", "doc-1", 7, blob=bson.Binary(b"\x01\x02\xff", 3))
        blob += commit_frame("tx-A", 1)
        self.recover(blob)
        frame, _ = self.store.get_record_frame("doc-1")
        doc = bson.parse_document(frame)
        self.assertIsNone(doc.get("tx"))
        self.assertEqual(doc.get("blob").value["data"], b"\x01\x02\xff")
        self.assertEqual(doc.get("_id").value, "doc-1")

    def test_idempotent_same_tx_lsn_skipped(self):
        self.recover(self._interleaved_wal())
        # 同 tx-A@20 重放，外加新事务 tx-D@30
        replay = (
            write_frame("tx-A", "doc-1", 99, v="should-skip")
            + commit_frame("tx-A", 20)
            + write_frame("tx-D", "doc-5", 1)
            + commit_frame("tx-D", 30)
        )
        info, stats, report = self.recover(replay)
        self.assertEqual(info.wal_skipped_count, 1)
        self.assertEqual(report["skipped_txn_count"], 1)
        self.assertEqual(report["applied_txn_count"], 1)
        _, meta = self.store.get_record_frame("doc-1")
        self.assertEqual(meta["rev"], 2)  # 跳过，未被 99 覆盖
        self.assertIsNotNone(self.store.get_record_frame("doc-5"))

    def test_same_tx_different_lsn_conflicts_and_whole_file_rejected(self):
        self.recover(write_frame("tx-A", "a", 1) + commit_frame("tx-A", 20))
        bad = write_frame("tx-A", "a", 2) + commit_frame("tx-A", 21)
        with self.assertRaises(wal_mod.WALRejected) as ctx:
            self.recover(bad)
        self.assertTrue(any("冲突" in e["reason"] for e in ctx.exception.errors))
        _, meta = self.store.get_record_frame("a")
        self.assertEqual(meta["rev"], 1)  # 现库不改
        self.assertEqual(self.store.stats()["wal_txn_total"], 1)

    def test_rev_and_tombstone_rules_apply_during_replay(self):
        # 先放 rev=10 的可见记录，再用独立批次放 rev=20 墓碑（同批 _id 须唯一）
        self.store.ingest_stream(io.BytesIO(cold_doc("a", 10, v="old")), "v10.bson")
        self.store.ingest_stream(io.BytesIO(cold_doc("a", 20, deleted=True)), "tomb.bson")
        wal = b"".join(
            [
                write_frame("t", "a", 15, v="low-revive"),   # 被墓碑拦截
                write_frame("t", "a", 25, v="higher"),        # 更高 rev 覆盖
                commit_frame("t", 1),
            ]
        )
        _, stats, _ = self.recover(wal)
        self.assertEqual(stats.revived_blocked, 1)
        self.assertEqual(stats.accepted, 1)
        _, meta = self.store.get_record_frame("a")
        self.assertEqual(meta["rev"], 25)
        self.assertFalse(meta["hidden"])

    def test_wal_round_pushed_onto_lifo_stack_and_withdraw_restores(self):
        info1, _, _ = self.recover(write_frame("t1", "a", 1) + commit_frame("t1", 1))
        info2, _, _ = self.recover(write_frame("t2", "a", 2) + commit_frame("t2", 2))
        # 两个 WAL 轮次都在批次栈上，LIFO：不能先撤回第一个
        with self.assertRaises(ValueError):
            self.store.withdraw_batch(info1.id)
        self.store.withdraw_batch(info2.id)
        _, meta = self.store.get_record_frame("a")
        self.assertEqual(meta["rev"], 1)
        # 撤回注销 wal_txns，tx 命名空间还原
        self.assertEqual(
            [r["tx"] for r in self.store.list_wal_txns()], ["t1"]
        )
        # t2 撤回后可以同 tx/lsn 再次应用（不再判冲突）
        self.recover(write_frame("t2", "a", 3) + commit_frame("t2", 2))
        _, meta2 = self.store.get_record_frame("a")
        self.assertEqual(meta2["rev"], 3)

    def test_withdraw_restores_absent(self):
        info, _, _ = self.recover(write_frame("t", "solo", 1) + commit_frame("t", 1))
        self.store.withdraw_batch(info.id)
        with self.assertRaises(KeyError):
            self.store.get_record_frame("solo")

    def test_hard_error_rejects_whole_file_and_keeps_store_alive(self):
        good_before = write_frame("g", "keep", 1) + commit_frame("g", 1)
        self.recover(good_before)
        bad = (
            write_frame("x", "a", 1)
            + commit_frame("x", 1)
            + write_frame("y", "b", 1)
            + commit_frame("y", 1)  # lsn 冲突
        )
        with self.assertRaises(wal_mod.WALRejected):
            self.recover(bad)
        # 服务存活、现库不改、无批次文件残留、临时目录清空
        self.assertEqual(self.store.stats()["wal_txn_total"], 1)
        self.assertEqual(os.listdir(os.path.join(self.root, "tmp")), [])
        self.assertEqual(
            len(os.listdir(os.path.join(self.root, "batches"))),
            self.store.stats()["active_batches"],
        )

    def test_dry_run_does_not_modify_store(self):
        self.recover(self._interleaved_wal())
        before = self.store.stats()
        replay = (
            write_frame("tx-A", "doc-1", 99) + commit_frame("tx-A", 20)  # 跳过
            + write_frame("tx-Z", "new", 1) + commit_frame("tx-Z", 99)
        )
        info, stats, report = self.recover(replay, dry_run=True)
        self.assertIsNone(info)
        self.assertEqual(stats.accepted, 1)       # 仅 tx-Z 的新写
        self.assertEqual(report["skipped_txn_count"], 1)
        after = self.store.stats()
        self.assertEqual(before, after)           # 现库完全不变
        self.assertEqual(os.listdir(os.path.join(self.root, "tmp")), [])

    def test_wal_txn_table_lsn_unique_and_listing(self):
        self.recover(
            write_frame("t", "a", 1) + write_frame("t", "b", 1) + commit_frame("t", 5)
        )
        rows = self.store.list_wal_txns()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["tx"], "t")
        self.assertEqual(rows[0]["lsn"], 5)
        self.assertEqual(rows[0]["write_count"], 2)

    def test_cross_stream_lsn_conflict_rejected(self):
        self.recover(write_frame("a", "d1", 1) + commit_frame("a", 7))
        # 不同 tx 复用库中已占用的 lsn=7 -> 整份退回
        with self.assertRaises(wal_mod.WALRejected) as ctx:
            self.recover(write_frame("b", "d2", 1) + commit_frame("b", 7))
        self.assertTrue(any("lsn 冲突" in e["reason"] for e in ctx.exception.errors))
        self.assertEqual(self.store.stats()["wal_txn_total"], 1)

    def test_empty_wal_rejected(self):
        with self.assertRaises(wal_mod.WALRejected):
            self.recover(b"")
        self.assertEqual(self.store.stats()["wal_txn_total"], 0)

    def test_half_frame_only_creates_empty_wal_batch(self):
        info, stats, report = self.recover(b"\x01\x02\x03")
        self.assertEqual(info.doc_count, 0)
        self.assertEqual(info.kind, "wal")
        self.assertIsNotNone(report["half_frame"])

    def test_lsn_zero_accepted_and_apply_order_is_lsn_ascending(self):
        # B(lsn=1) 的帧先出现，A(lsn=0) 后出现；回放文档序必须按 lsn 升序
        blob = (
            write_frame("B", "b", 1) + commit_frame("B", 1)
            + write_frame("A", "a", 1) + commit_frame("A", 0)
        )
        info, _, _ = self.recover(blob)
        rows = self.store._conn.execute(
            "SELECT doc_id, doc_index FROM documents WHERE batch_id=? ORDER BY doc_index",
            (info.id,),
        ).fetchall()
        self.assertEqual([r["doc_id"] for r in rows], ["a", "b"])


class MemoryBoundTests(StoreRecoveryBase):
    def _measure_growth(self, blob, slow=False):
        import tracemalloc

        stream = SlowStream(blob, 64) if slow else io.BytesIO(blob)
        tracemalloc.start()
        baseline = tracemalloc.take_snapshot()
        self.store.recover_wal_stream(stream, "mem.bson")
        peak = tracemalloc.take_snapshot().compare_to(baseline, "lineno")
        tracemalloc.stop()
        return sum(s.size_diff for s in peak if s.size_diff > 0)

    def test_recovery_memory_independent_of_payload_size(self):
        # 固定事务/帧数，仅把单帧负载从 128B 提升到 8 KiB（日志增大约 60 倍）。
        # 有界实现（帧字节落盘、只留元数据）的内存增量不应随负载同步膨胀。
        def build(pad_n):
            parts = []
            for i in range(120):
                tx = f"tx-{i}"
                parts.append(write_frame(tx, f"doc-{i}", i, pad="x" * pad_n))
                parts.append(commit_frame(tx, i))
            return b"".join(parts)

        small, large = build(128), build(8192)
        g_small = self._measure_growth(small, slow=True)
        g_large = self._measure_growth(large, slow=True)
        # 负载差约 120*8064B ≈ 0.93 MiB；内存增量差必须远小于该负载差
        self.assertLess(
            g_large - g_small,
            (len(large) - len(small)) // 4,
            "WAL 恢复内存随帧负载（日志字节量）增长",
        )

    def test_recovery_spool_and_tmp_do_not_accumulate(self):
        parts = []
        for i in range(120):
            parts.append(write_frame(f"tx-{i}", f"doc-{i}", i))
            parts.append(commit_frame(f"tx-{i}", i))
        self.recover(b"".join(parts))
        # spool/批次临时文件已清理，只剩正式批次文件
        self.assertEqual(os.listdir(os.path.join(self.root, "tmp")), [])

    def test_uncommitted_and_halfframe_do_not_leave_residue(self):
        parts = [write_frame(f"open-{i}", f"doc-{i}", 1) for i in range(150)]
        blob = b"".join(parts) + b"\x01\x02"  # 全部未提交 + 末尾半帧
        info, stats, report = self.recover(io.BytesIO(blob))
        self.assertEqual(report["uncommitted_txn_count"], 150)
        self.assertIsNotNone(report["half_frame"])
        self.assertEqual(info.doc_count, 0)  # 无提交 -> 批次内零文档
        # 未提交帧不产生任何当前记录，临时目录无残留
        self.assertEqual(self.store.stats()["current_total"], 0)
        self.assertEqual(os.listdir(os.path.join(self.root, "tmp")), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
