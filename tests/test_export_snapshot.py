"""慢导出快照隔离：并发合入/撤回不中断、不串版，批次文件延迟回收。"""

import io
import os
import shutil
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import bson_codec as bson  # noqa: E402
from app.store import Store  # noqa: E402


def doc(doc_id, rev, deleted=None, **extra):
    items = [("_id", doc_id), ("rev", bson.Int64(rev))]
    if deleted is not None:
        items.append(("deleted", deleted))
    items.extend(extra.items())
    return bson.encode_document(items)


class BlockingGenerator:
    """导出第一帧后阻塞，直到 event 置位，用来模拟慢导出窗口。"""

    def __init__(self, store, event):
        self.frames = store.export_frames()
        self.event = event
        self.it = iter(self.frames)

    def run(self, sink):
        first = next(self.it)
        sink.append(first)
        self.event.wait(5)
        for f in self.it:
            sink.append(f)


class ExportSnapshotTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="export-snap-")
        self.store = Store(self.root)

    def tearDown(self):
        self.store.close()
        shutil.rmtree(self.root, ignore_errors=True)

    def test_concurrent_ingest_does_not_mix_versions(self):
        # 起始快照：仅 doc-a
        self.store.ingest_stream(io.BytesIO(doc("doc-a", 1)), "a.bson")
        event = threading.Event()
        bg = BlockingGenerator(self.store, event)
        sink: list[bytes] = []
        t = threading.Thread(target=bg.run, args=(sink,))
        t.start()
        # 等第一帧产出（快照已捕获）
        while not sink:
            pass
        try:
            # 导出进行中并发合入新批次
            self.store.ingest_stream(io.BytesIO(doc("doc-b", 1)), "b.bson")
            self.store.ingest_stream(io.BytesIO(doc("doc-c", 1)), "c.bson")
        finally:
            event.set()
            t.join(timeout=5)
        # 导出严格等于起始快照，只有 doc-a，不串版
        ids = [bson.parse_document(f).get("_id").value for f in sink]
        self.assertEqual(ids, ["doc-a"])
        # 但现库已包含新合入
        self.assertEqual(self.store.stats()["current_total"], 3)

    def test_concurrent_withdraw_defers_file_delete_until_export_ends(self):
        info, _ = self.store.ingest_stream(
            io.BytesIO(doc("doc-a", 1) + doc("doc-b", 2)), "batch.bson"
        )
        batch_file = self.store._batch_path(info.id)
        event = threading.Event()
        bg = BlockingGenerator(self.store, event)
        sink: list[bytes] = []
        t = threading.Thread(target=bg.run, args=(sink,))
        t.start()
        while not sink:
            pass
        try:
            # 导出期间撤回：DB 还原，但文件因受保护而延迟删除
            self.store.withdraw_latest()
            self.assertTrue(
                os.path.exists(batch_file),
                "慢导出期间批次文件不应被删除",
            )
            self.assertEqual(self.store.stats()["current_total"], 0)
        finally:
            event.set()
            t.join(timeout=5)
        # 导出结束后文件被回收
        self.assertFalse(os.path.exists(batch_file), "导出结束后应回收批次文件")
        # 导出仍完整读到了快照中的两帧
        self.assertEqual(len(sink), 2)

    def test_pending_delete_swept_on_restart(self):
        # 模拟进程中断留下的无引用批次文件与 tmp 残件，重启 Store 自动回收
        info, _ = self.store.ingest_stream(io.BytesIO(doc("a", 1)), "a.bson")
        path = self.store._batch_path(info.id)
        orphan = os.path.join(self.root, "batches", "000000999.bson")
        tmp_residue = os.path.join(self.root, "tmp", "upload-x.bson")
        with open(orphan, "wb") as f:
            f.write(b"\x00" * 10)
        with open(tmp_residue, "wb") as f:
            f.write(b"\x00" * 10)
        self.store.close()
        Store(self.root)  # 重启即清扫
        self.assertFalse(os.path.exists(orphan))
        self.assertFalse(os.path.exists(tmp_residue))
        self.assertTrue(os.path.exists(path))  # 有引用的保留

    def test_export_withdraw_then_reingest_no_cross_version(self):
        self.store.ingest_stream(io.BytesIO(doc("a", 1)), "a.bson")
        event = threading.Event()
        bg = BlockingGenerator(self.store, event)
        sink: list[bytes] = []
        t = threading.Thread(target=bg.run, args=(sink,))
        t.start()
        while not sink:
            pass
        try:
            self.store.withdraw_latest()
            # 撤回后立刻重新合入更高 rev
            self.store.ingest_stream(io.BytesIO(doc("a", 2)), "a2.bson")
        finally:
            event.set()
            t.join(timeout=5)
        # 慢导出保持旧快照 rev=1
        self.assertEqual(bson.parse_document(sink[0]).get("rev").value, 1)
        _, meta = self.store.get_record_frame("a")
        self.assertEqual(meta["rev"], 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
