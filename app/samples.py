"""合法与畸形 BSON 冷备样本生成。

样本全部按需生成（不预置大文件），其中超限样本通过流式生成器产出，
内存占用保持有界，可直接演示“虚报/真实超限不爆内存”。
"""

from __future__ import annotations

from dataclasses import dataclass

from . import bson_codec as bson


@dataclass(frozen=True)
class Sample:
    key: str
    filename: str
    kind: str  # valid | malformed
    description: str
    expect: str


SAMPLES = [
    Sample(
        "valid_basic",
        "valid_basic.bson",
        "valid",
        "合法样本：两篇文档，覆盖字符串/文档/数组/二进制/布尔/空值/int32/int64",
        "整批接受，2 篇有效文档",
    ),
    Sample(
        "valid_conflict",
        "valid_conflict.bson",
        "valid",
        "合法样本：两篇不同 _id 的配置文档；把该文件上传两次即可观察跨批 rev 归并与陈旧计数",
        "整批接受；重复上传后低 rev 文档计陈旧",
    ),
    Sample(
        "valid_tombstone",
        "valid_tombstone.bson",
        "valid",
        "合法样本：deleted=true 墓碑文档与普通文档混合",
        "墓碑文档隐藏，低 rev 复活被拦截",
    ),
    Sample(
        "bad_type",
        "bad_type_0x11.bson",
        "malformed",
        "畸形：使用未收录的 0x11 (Timestamp) 类型",
        "整批拒收，报文档号/字节偏移/原因",
    ),
    Sample(
        "bad_inner_bounds",
        "bad_inner_overflow.bson",
        "malformed",
        "畸形：内层文档声明长度越出父边界",
        "整批拒收：内层越出父边界",
    ),
    Sample(
        "bad_dup_key",
        "bad_duplicate_key.bson",
        "malformed",
        "畸形：同层重名键",
        "整批拒收：同层重名键",
    ),
    Sample(
        "bad_truncated",
        "bad_truncated.bson",
        "malformed",
        "畸形：流在文档中途被截断",
        "整批拒收：截断",
    ),
    Sample(
        "bad_top_level",
        "bad_missing_rev.bson",
        "malformed",
        "畸形：缺少必填 rev / rev 为负 / _id 为空串等语义错误",
        "整批拒收：必填不符",
    ),
    Sample(
        "bad_dup_id",
        "bad_duplicate_id.bson",
        "malformed",
        "畸形：同一批次内 _id 重复",
        "整批拒收：同批 _id 唯一",
    ),
    Sample(
        "bad_utf8",
        "bad_utf8.bson",
        "malformed",
        "畸形：字符串含非法 UTF-8 字节",
        "整批拒收：编码非法",
    ),
    Sample(
        "wal_valid_recovery",
        "wal_valid_recovery.bson",
        "valid",
        "WAL 正例：交错两事务、乱序提交（tx 顺序与 lsn 不一致）、未提交事务、流尾断尾半帧",
        "可恢复：半帧与未提交事务舍弃并报偏移，已提交事务按 lsn 升序回放",
    ),
    Sample(
        "wal_idempotent_replay",
        "wal_idempotent_replay.bson",
        "valid",
        "WAL 正例：先恢复 wal_valid_recovery 后再试跑/上传本流，含库中已存在的同 (tx, lsn) 事务",
        "同 tx、lsn 重放整体跳过，不重复套用",
    ),
    Sample(
        "wal_bad_dup_commit",
        "wal_bad_dup_commit.bson",
        "malformed",
        "WAL 反例：同一 tx 出现两个提交帧（重复提交）",
        "整份退回：tx 重复提交，现库不改",
    ),
    Sample(
        "wal_bad_write_after_commit",
        "wal_bad_write_after_commit.bson",
        "malformed",
        "WAL 反例：某 tx 提交帧之后又出现该 tx 的写帧",
        "整份退回：提交后续写",
    ),
    Sample(
        "wal_bad_lsn_conflict",
        "wal_bad_lsn_conflict.bson",
        "malformed",
        "WAL 反例：两个不同 tx 的提交帧使用相同 lsn",
        "整份退回：lsn 冲突",
    ),
    Sample(
        "wal_bad_illegal_length",
        "wal_bad_illegal_length.bson",
        "malformed",
        "WAL 反例：中间帧长度头非法（< 5）",
        "整份退回：帧长非法",
    ),
    Sample(
        "wal_bad_corrupt_frame",
        "wal_bad_corrupt_frame.bson",
        "malformed",
        "WAL 反例：完整帧被破坏（类型字节非法）",
        "整份退回：完整帧有误",
    ),
    Sample(
        "wal_bad_contract",
        "wal_bad_contract.bson",
        "malformed",
        "WAL 反例：提交帧含多余字段 / 写帧 tx 为空串等契约错误",
        "整份退回：契约不符",
    ),
    Sample(
        "wal_tail_halfframe",
        "wal_tail_halfframe.bson",
        "valid",
        "WAL 边界：合法事务后跟流尾 3 字节残片（不足长度头）",
        "可恢复：残片作为半帧报偏移并舍弃",
    ),
]


def list_samples() -> list[dict]:
    return [
        {
            "key": s.key,
            "filename": s.filename,
            "kind": s.kind,
            "description": s.description,
            "expect": s.expect,
        }
        for s in SAMPLES
    ]


def _valid_basic() -> bytes:
    doc1 = bson.encode_document(
        [
            ("_id", "user-1001"),
            ("rev", bson.Int64(7)),
            ("name", "张三"),
            ("profile", {"city": "北京", "score": bson.Int64(9_000_000_000), "vip": True}),
            ("tags", ["backup", "cold", None]),
            ("avatar", bson.Binary(b"\x89PNG\r\n\x1a\n-binary-", subtype=0)),
            ("age", 32),  # int32
            ("deleted", False),
        ]
    )
    doc2 = bson.encode_document(
        [
            ("_id", "user-1002"),
            ("rev", bson.Int64(1)),
            ("name", "李四"),
            ("profile", {"city": "上海", "score": bson.Int64(42), "vip": False}),
            ("tags", []),
            ("avatar", bson.Binary(b"", subtype=0)),
            ("age", 28),
        ]
    )
    return doc1 + doc2


def _valid_conflict() -> bytes:
    # 两篇不同 _id；上传两次即可在跨批场景看到陈旧计数
    a = bson.encode_document(
        [("_id", "cfg-A"), ("rev", bson.Int64(100)), ("value", "v100"), ("n", 100)]
    )
    b = bson.encode_document(
        [("_id", "cfg-B"), ("rev", bson.Int64(50)), ("value", "v50"), ("n", 50)]
    )
    return a + b


def _valid_tombstone() -> bytes:
    alive = bson.encode_document(
        [("_id", "rec-1"), ("rev", bson.Int64(3)), ("payload", "visible")]
    )
    tomb = bson.encode_document(
        [("_id", "rec-2"), ("rev", bson.Int64(9)), ("deleted", True), ("payload", "gone")]
    )
    low_rev_revive = bson.encode_document(
        [("_id", "rec-2"), ("rev", bson.Int64(2)), ("payload", "revive-attempt")]
    )
    return alive + tomb + low_rev_revive


def _bad_type() -> bytes:
    good = bson.encode_document([("_id", "ok-1"), ("rev", bson.Int64(1))])
    # 手工构造：类型 0x11 (Timestamp) + 键 "x" + 8 字节负载，外层长度正确
    body = bytearray()
    body.append(0x11)
    body.extend(b"x\x00")
    body.extend(b"\x00" * 8)
    # 必填字段也带上，确保错误首先来自类型而非语义
    body.extend(b"\x02_id\x00" + b"\x04\x00\x00\x00z\x00\x00")
    body.extend(b"\x12rev\x00" + (1).to_bytes(8, "little", signed=True))
    body.append(0)
    bad = (len(body) + 4).to_bytes(4, "little", signed=True) + bytes(body)
    return good + bad


def _bad_inner_bounds() -> bytes:
    # 合法外壳，内层文档 length 被改成远超父边界
    good_inner = bson.encode_document([("a", 1)])
    inflated = (len(good_inner) + 200).to_bytes(4, "little", signed=True) + good_inner[4:]
    body = bytearray()
    body.append(0x03)
    body.extend(b"inner\x00")
    body.extend(inflated)
    body.extend(b"\x02_id\x00" + b"\x04\x00\x00\x00z\x00\x00")
    body.extend(b"\x12rev\x00" + (1).to_bytes(8, "little", signed=True))
    body.append(0)
    return (len(body) + 4).to_bytes(4, "little", signed=True) + bytes(body)


def _bad_dup_key() -> bytes:
    # 手工构造同层两个 "k"
    body = bytearray()
    for v in (1, 2):
        body.append(0x10)
        body.extend(b"k\x00")
        body.extend(v.to_bytes(4, "little", signed=True))
    body.extend(b"\x02_id\x00" + b"\x04\x00\x00\x00z\x00\x00")
    body.extend(b"\x12rev\x00" + (1).to_bytes(8, "little", signed=True))
    body.append(0)
    return (len(body) + 4).to_bytes(4, "little", signed=True) + bytes(body)


def _bad_truncated() -> bytes:
    good = bson.encode_document(
        [("_id", "ok-9"), ("rev", bson.Int64(2)), ("note", "完整")]
    )
    cut = bson.encode_document(
        [("_id", "cut-9"), ("rev", bson.Int64(2)), ("note", "被截断")]
    )
    return good + cut[: len(cut) - 7]  # 去掉尾巴，保留其 length 头


def _bad_top_level() -> bytes:
    # 文档1：rev 用 int32（类型不符）；文档2：_id 为空串
    d1 = bson.encode_document([("_id", "sem-1"), ("rev", 5)])
    d2 = bson.encode_document([("_id", ""), ("rev", bson.Int64(5))])
    return d1 + d2


def _bad_dup_id() -> bytes:
    d1 = bson.encode_document([("_id", "dup-x"), ("rev", bson.Int64(1)), ("v", "a")])
    d2 = bson.encode_document([("_id", "dup-x"), ("rev", bson.Int64(2)), ("v", "b")])
    return d1 + d2


def _bad_utf8() -> bytes:
    # 手工构造含 0xFF 非法字节的字符串
    payload = b"\xff\xfe\x00"  # 长度 3 含 NUL
    body = bytearray()
    body.append(0x02)
    body.extend(b"name\x00")
    body.extend(len(payload).to_bytes(4, "little", signed=True))
    body.extend(payload)
    body.extend(b"\x02_id\x00" + b"\x04\x00\x00\x00z\x00\x00")
    body.extend(b"\x12rev\x00" + (1).to_bytes(8, "little", signed=True))
    body.append(0)
    return (len(body) + 4).to_bytes(4, "little", signed=True) + bytes(body)


_BUILDERS = {
    "valid_basic": _valid_basic,
    "valid_conflict": _valid_conflict,
    "valid_tombstone": _valid_tombstone,
    "bad_type": _bad_type,
    "bad_inner_bounds": _bad_inner_bounds,
    "bad_dup_key": _bad_dup_key,
    "bad_truncated": _bad_truncated,
    "bad_top_level": _bad_top_level,
    "bad_dup_id": _bad_dup_id,
    "bad_utf8": _bad_utf8,
}


# ---------------------------------------------------------------------------
# WAL 预写日志样本（写帧 = 冷备契约 + 顶层 tx；提交帧仅 tx + 非负 int64 lsn）
# ---------------------------------------------------------------------------
def _write(tx: str, doc_id: str, rev: int, deleted=None, **extra) -> bytes:
    items = [("_id", doc_id), ("rev", bson.Int64(rev)), ("tx", tx)]
    if deleted is not None:
        items.append(("deleted", deleted))
    items.extend(extra.items())
    return bson.encode_document(items)


def _commit(tx: str, lsn: int) -> bytes:
    return bson.encode_document([("tx", tx), ("lsn", bson.Int64(lsn))])


def _wal_valid_recovery() -> bytes:
    # 事务 tx-A 与 tx-B 交错；提交顺序乱序（tx-B 的 lsn=10 先提交，
    # tx-A 的 lsn=20 后提交），回放必须按 lsn 升序。
    # tx-C 只写不提交（模拟掉电），末尾再放一个断尾半帧。
    out = b"".join(
        [
            _write("tx-A", "doc-1", 1, v="a1"),
            _write("tx-B", "doc-2", 1, v="b1"),
            _write("tx-A", "doc-1", 2, v="a2"),
            _write("tx-C", "doc-4", 1, v="uncommitted"),
            _commit("tx-B", 10),
            _write("tx-A", "doc-3", 5, v="a3"),
            _commit("tx-A", 20),
            # tx-C 没有提交帧 -> 未提交事务舍弃
        ]
    )
    # 断尾半帧：合法长度头（声明 120 字节）但只给少量字节
    half = (120).to_bytes(4, "little") + b"\x02_id\x00" + b"\x05\x00\x00\x00z\x00"
    return out + half


def _wal_idempotent_replay() -> bytes:
    # 与 wal_valid_recovery 中 tx-A 同 (tx, lsn) 的重放（整体跳过），
    # 外加一个全新事务 tx-D（lsn=30），验证跳过与新应用并存。
    return b"".join(
        [
            _write("tx-A", "doc-1", 99, v="replayed-should-skip"),
            _commit("tx-A", 20),  # 库中已有 tx-A@20 -> 跳过
            _write("tx-D", "doc-5", 1, v="new"),
            _commit("tx-D", 30),
        ]
    )


def _wal_bad_dup_commit() -> bytes:
    return b"".join(
        [
            _write("tx-X", "d1", 1),
            _commit("tx-X", 1),
            _commit("tx-X", 2),  # 重复提交
        ]
    )


def _wal_bad_write_after_commit() -> bytes:
    return b"".join(
        [
            _write("tx-X", "d1", 1),
            _commit("tx-X", 1),
            _write("tx-X", "d1", 2),  # 提交后续写
        ]
    )


def _wal_bad_lsn_conflict() -> bytes:
    return b"".join(
        [
            _write("tx-X", "d1", 1),
            _write("tx-Y", "d2", 1),
            _commit("tx-X", 7),
            _commit("tx-Y", 7),  # lsn 冲突
        ]
    )


def _wal_bad_illegal_length() -> bytes:
    good = _write("tx-X", "d1", 1) + _commit("tx-X", 1)
    # 中间插入一个长度头为 3（< 5）的非法帧，再补若干字节
    bad = (3).to_bytes(4, "little") + b"\x00" * 16
    return good + bad


def _wal_bad_corrupt_frame() -> bytes:
    frame = bytearray(_write("tx-X", "d1", 1))
    # 破坏写帧内某个元素类型字节（首个元素的类型位置在偏移 4）
    frame[4] = 0x11  # Timestamp，不在白名单
    return bytes(frame) + _commit("tx-X", 1)


def _wal_bad_contract() -> bytes:
    # 提交帧带多余字段 payload
    bad_commit = bson.encode_document(
        [("tx", "tx-Z"), ("lsn", bson.Int64(1)), ("payload", "not-allowed")]
    )
    # 写帧 tx 为空串
    bad_write = bson.encode_document(
        [("_id", "d9"), ("rev", bson.Int64(1)), ("tx", "")]
    )
    return bad_commit + bad_write


def _wal_tail_halfframe() -> bytes:
    good = _write("tx-Q", "d1", 1, v="ok") + _commit("tx-Q", 1)
    # 流尾 3 字节残片，不足长度头
    return good + b"\x10\x20\x30"


_WAL_BUILDERS = {
    "wal_valid_recovery": _wal_valid_recovery,
    "wal_idempotent_replay": _wal_idempotent_replay,
    "wal_bad_dup_commit": _wal_bad_dup_commit,
    "wal_bad_write_after_commit": _wal_bad_write_after_commit,
    "wal_bad_lsn_conflict": _wal_bad_lsn_conflict,
    "wal_bad_illegal_length": _wal_bad_illegal_length,
    "wal_bad_corrupt_frame": _wal_bad_corrupt_frame,
    "wal_bad_contract": _wal_bad_contract,
    "wal_tail_halfframe": _wal_tail_halfframe,
}
_BUILDERS.update(_WAL_BUILDERS)


def generate_sample(key: str) -> bytes:
    if key not in _BUILDERS:
        raise KeyError(key)
    return _BUILDERS[key]()


def generate_oversize_chunks():
    """流式生成超过 16 MiB 的单篇文档（字符串元素撑大），分块产出。

    用于验证：面对真实超限文档，分帧器在读到长度头后立即拒绝，
    且不会按虚报/真实长度预分配内存。
    """
    # 先给一个声明超过 MAX_DOC_BYTES 的长度头
    fake_len = bson.MAX_DOC_BYTES + 1024
    header = fake_len.to_bytes(4, "little", signed=True)
    yield header
    # 再继续产出任意填充字节（服务端在读完 4 字节头时即已拒绝）
    block = b"\x00" * 65536
    for _ in range(300):
        yield block
