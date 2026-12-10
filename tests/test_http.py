"""HTTP 端到端：上传、拒收、撤回、记录、导出、样本接口。"""

import io
import os
import shutil
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.parse
import urllib.request
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import bson_codec as bson  # noqa: E402
from app import samples  # noqa: E402
from app import wal as wal_mod  # noqa: E402
from app.server import make_handler  # noqa: E402
from app.store import Store  # noqa: E402


def doc(doc_id, rev, deleted=None, **extra):
    items = [("_id", doc_id), ("rev", bson.Int64(rev))]
    if deleted is not None:
        items.append(("deleted", deleted))
    items.extend(extra.items())
    return bson.encode_document(items)


def wframe(tx, doc_id, rev, **extra):
    items = [("_id", doc_id), ("rev", bson.Int64(rev)), ("tx", tx)]
    items.extend(extra.items())
    return bson.encode_document(items)


def cframe(tx, lsn):
    return bson.encode_document([("tx", tx), ("lsn", bson.Int64(lsn))])


class HttpTestBase(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="bench-http-")
        self.store = Store(self.root)
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(self.store))
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.port}"

    def tearDown(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.store.close()
        self.thread.join(timeout=5)
        shutil.rmtree(self.root, ignore_errors=True)

    def get(self, path):
        with urllib.request.urlopen(self.base + path, timeout=10) as r:
            return r.status, r.read(), dict(r.headers)

    def post(self, path, body, ctype="application/octet-stream"):
        req = urllib.request.Request(
            self.base + path, data=body, method="POST",
            headers={"Content-Type": ctype},
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                return r.status, r.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()

    def post_json(self, path, obj):
        import json
        return self.post(path, json.dumps(obj).encode(), "application/json")


class HttpTests(HttpTestBase):
    def test_health_and_index(self):
        status, body, _ = self.get("/api/health")
        self.assertEqual(status, 200)
        status, html, _ = self.get("/")
        self.assertEqual(status, 200)
        self.assertIn("BSON".encode(), html)

    def test_upload_valid_batch(self):
        payload = doc("a", 1) + doc("b", 2)
        status, body = self.post("/api/batches?filename=t.bson", payload)
        self.assertEqual(status, 201)
        import json
        d = json.loads(body)
        self.assertTrue(d["accepted"])
        self.assertEqual(d["stats"]["total"], 2)

    def test_upload_malformed_returns_422_with_structured_errors(self):
        cut = doc("a", 1) + doc("b", 2)[:-5]
        status, body = self.post("/api/batches?filename=bad.bson", cut)
        self.assertEqual(status, 422)
        import json
        d = json.loads(body)
        self.assertTrue(d["rejected"])
        self.assertTrue(d["errors"])
        self.assertIn("offset", d["errors"][0])
        # 现库不变
        s, raw, _ = self.get("/api/stats")
        self.assertEqual(json.loads(raw)["current_total"], 0)

    def test_full_workflow_and_withdraw(self):
        import json
        self.post("/api/batches?filename=b1.bson", doc("a", 10, v="old"))
        self.post("/api/batches?filename=b2.bson",
                  doc("a", 20, v="new") + doc("b", 1))
        _, raw, _ = self.get("/api/records?limit=10")
        records = json.loads(raw)
        self.assertEqual(records["total"], 2)

        status, body = self.post_json("/api/batches/withdraw", {})
        self.assertEqual(status, 200)
        _, raw, _ = self.get("/api/records?limit=10")
        records = json.loads(raw)
        self.assertEqual(records["total"], 1)
        self.assertEqual(records["items"][0]["doc_id"], "a")

    def test_tombstone_hidden_from_default_records_and_export(self):
        import json
        self.post("/api/batches", doc("a", 10) + doc("b", 5, deleted=True))
        _, raw, _ = self.get("/api/records?include_hidden=0")
        self.assertEqual(json.loads(raw)["total"], 1)
        _, raw, _ = self.get("/api/records?include_hidden=1")
        self.assertEqual(json.loads(raw)["total"], 2)
        status, export_bytes, _ = self.get("/api/export")
        self.assertEqual(status, 200)
        # 导出流仅含可见文档 a
        frames = list(bson.FrameReader(io.BytesIO(export_bytes)).frames())
        self.assertEqual(len(frames), 1)
        self.assertEqual(bson.parse_document(frames[0].data).get("_id").value, "a")

    def test_export_with_exclude_and_reserved_protection(self):
        self.post(
            "/api/batches",
            doc("a", 10, profile={"city": "x", "keep": 1}),
        )
        status, body, _ = self.get(
            "/api/export?exclude=" + urllib.parse.quote("profile.city")
        )
        self.assertEqual(status, 200)
        p = bson.parse_document(body)
        self.assertEqual([e.name for e in p.get("profile").value], ["keep"])

        req = urllib.request.Request(self.base + "/api/export?exclude=rev")
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            urllib.request.urlopen(req, timeout=10)
        self.assertEqual(ctx.exception.code, 400)

    def test_samples_endpoints(self):
        import json
        status, body, _ = self.get("/api/samples")
        listing = json.loads(body)
        self.assertTrue(any(s["kind"] == "malformed" for s in listing))
        key = listing[0]["key"]
        status, sample_bytes, _ = self.get(f"/api/samples/download?key={key}")
        self.assertEqual(status, 200)
        self.assertTrue(sample_bytes)

    def test_every_malformed_sample_is_rejected(self):
        import json
        for s in samples.list_samples():
            if s["kind"] != "malformed":
                continue
            _, blob, _ = self.get(f"/api/samples/download?key={s['key']}")
            status, body = self.post("/api/batches?filename=s.bson", blob)
            self.assertEqual(status, 422, f"样本 {s['key']} 应当被拒收")
            d = json.loads(body)
            self.assertTrue(d["errors"], f"样本 {s['key']} 缺少结构化错误")

    def test_oversize_sample_rejected_without_crash(self):
        # 只取超限样本前 8 KiB（长度头已足够触发拒绝）
        status, blob, _ = self.get("/api/samples/oversize")
        head = blob[:8192]
        code, body = self.post("/api/batches?filename=oversize.bson", head)
        self.assertEqual(code, 422)

    def test_record_tree_and_raw(self):
        self.post("/api/batches", doc("a", 10, profile={"k": True}))
        status, raw, _ = self.get("/api/records/raw?view=tree&doc_id=a")
        self.assertEqual(status, 200)
        import json
        d = json.loads(raw)
        self.assertEqual(d["meta"]["doc_id"], "a")
        status, frame, _ = self.get("/api/records/raw?doc_id=a")
        self.assertEqual(status, 200)
        bson.parse_document(frame)


class WalHttpTests(HttpTestBase):
    def _wal(self):
        return b"".join(
            [
                wframe("tx-A", "d1", 1, v="a"),
                wframe("tx-B", "d2", 1, v="b"),
                wframe("tx-OPEN", "d3", 1),       # 未提交
                cframe("tx-B", 10),
                cframe("tx-A", 20),
                (120).to_bytes(4, "little") + b"\x00" * 5,  # 断尾半帧
            ]
        )

    def test_dry_run_returns_report_without_changing_store(self):
        import json
        status, body = self.post(
            "/api/wal/recover?dry_run=1&filename=t.bson", self._wal()
        )
        self.assertEqual(status, 200)
        d = json.loads(body)
        self.assertTrue(d["dry_run"])
        self.assertFalse(d["accepted"])
        self.assertEqual(d["report"]["committed_txn_count"], 2)
        self.assertEqual(d["report"]["uncommitted_txns"], ["tx-OPEN"])
        self.assertIsNotNone(d["report"]["half_frame"])
        # 现库未改动
        s, raw, _ = self.get("/api/stats")
        self.assertEqual(json.loads(raw)["current_total"], 0)

    def test_apply_creates_wal_batch_and_records(self):
        import json
        status, body = self.post("/api/wal/recover?filename=wal.bson", self._wal())
        self.assertEqual(status, 201)
        d = json.loads(body)
        self.assertTrue(d["accepted"])
        self.assertEqual(d["batch"]["kind"], "wal")
        self.assertEqual(d["batch"]["wal_txn_count"], 2)
        s, raw, _ = self.get("/api/records?limit=10&include_hidden=1")
        records = json.loads(raw)
        self.assertEqual(records["total"], 2)  # d1, d2；d3 未提交舍弃
        # txns 列表接口
        s, raw, _ = self.get("/api/wal/txns")
        txns = json.loads(raw)
        self.assertEqual({t["tx"] for t in txns}, {"tx-A", "tx-B"})

    def test_hard_error_returns_422_and_store_unchanged(self):
        import json
        bad = wframe("x", "a", 1) + cframe("x", 1) + cframe("x", 2)
        status, body = self.post("/api/wal/recover?filename=bad.bson", bad)
        self.assertEqual(status, 422)
        d = json.loads(body)
        self.assertTrue(d["rejected"])
        self.assertTrue(any("重复提交" in e["reason"] for e in d["errors"]))
        s, raw, _ = self.get("/api/stats")
        self.assertEqual(json.loads(raw)["wal_txn_total"], 0)

    def test_idempotent_replay_via_http_skips_tx(self):
        import json
        self.post("/api/wal/recover", self._wal())
        replay = wframe("tx-A", "d1", 99) + cframe("tx-A", 20)
        status, body = self.post("/api/wal/recover?filename=r.bson", replay)
        self.assertEqual(status, 201)
        d = json.loads(body)
        self.assertEqual(d["batch"]["wal_skipped_count"], 1)
        _, raw, _ = self.get("/api/records/raw?view=tree&doc_id=d1")
        # d1 仍为 rev=1（重放跳过，未被 99 覆盖）
        self.assertEqual(json.loads(raw)["meta"]["rev"], 1)

    def test_wal_samples_valid_apply_malformed_reject(self):
        import json
        listing = json.loads(self.get("/api/samples")[1])
        wal_samples = [s for s in listing if s["filename"].startswith("wal_")]
        self.assertTrue(wal_samples)
        for s in wal_samples:
            _, blob, _ = self.get(f"/api/samples/download?key={s['key']}")
            status, body = self.post(f"/api/wal/recover?filename={s['filename']}", blob)
            if s["kind"] == "valid":
                self.assertEqual(
                    status, 201, f"样本 {s['key']} 应可恢复: {body[:200]}"
                )
                # 撤回该 WAL 轮次，保持库干净，避免样本间 tx/lsn 命名冲突
                self.post_json("/api/batches/withdraw", {})
            else:
                self.assertEqual(status, 422, f"样本 {s['key']} 应被整份退回")
                self.assertTrue(json.loads(body)["errors"])

    def test_wal_batch_appears_in_batches_and_withdrawable(self):
        import json
        self.post("/api/wal/recover", self._wal())
        s, raw, _ = self.get("/api/batches")
        batches = json.loads(raw)
        self.assertEqual(batches[0]["kind"], "wal")
        status, body = self.post_json("/api/batches/withdraw", {})
        self.assertEqual(status, 200)
        s, raw, _ = self.get("/api/stats")
        self.assertEqual(json.loads(raw)["current_total"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
