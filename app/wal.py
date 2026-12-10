"""掉电 ``.bson`` 预写日志（WAL）的流式扫描、契约校验与 tx 剔除。

日志帧仍然是标准 BSON 文档（受同一套 BSON v1.1 子集与单篇 16 MiB
上限约束），按顶层字段分为两类：

写帧（write）
    顶层契约 = 冷备文档契约（非空串 ``_id``、非负 int64 ``rev``、
    可选 bool ``deleted``）**外带**一个非空字符串字段 ``tx``。
    合入库时剔除顶层 ``tx`` 元素，其余元素**逐字节、按原顺序保留**，
    仅重算外层文档长度。

提交帧（commit）
    顶层**仅含**两个字段：非空串 ``tx`` 与非负 int64 ``lsn``。

掉电容忍
========
* 流尾不足 4 字节、或长度头合法但帧体未收齐的**断尾半帧**不作为错误：
  连同所有未提交事务一起舍弃，并在报告中给出半帧的文档号与字节偏移。
* 帧长非法（< 5 或 > 16 MiB）、完整帧 BSON 结构有误、契约不符、
  tx 重复提交、提交后续写、lsn 冲突等属于**硬错误**，整份退回。

内存
====
扫描器只维护单帧有界缓冲（块大小 64 KiB，单帧上限 16 MiB），
原始字节可顺带落盘到 sink；内存中只保留每帧轻量元数据，
不随日志长度、未提交事务数或虚报长度增长。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import BinaryIO

from . import bson_codec as bson

#: 写帧 / 提交帧的事务标识字段
TX_FIELD = "tx"
#: 提交帧的日志序号字段
LSN_FIELD = "lsn"


class WALRejected(Exception):
    """整份 WAL 硬错误退回：携带结构化错误（文档号/偏移/原因）。"""

    def __init__(self, errors: list[dict]):
        self.errors = errors
        super().__init__(f"整份 WAL 退回，共 {len(errors)} 个错误")


@dataclass
class HalfFrame:
    """流尾断尾半帧（不足一帧的残留字节）。"""

    frame_index: int
    offset: int
    byte_length: int
    declared_length: int | None  # 读到长度头时为声明值，否则 None
    reason: str


@dataclass
class WriteMeta:
    """一帧写帧的轻量元数据（帧字节不驻留内存，按需从落盘 spool 回读）。"""

    frame_index: int
    offset: int
    length: int
    tx: str
    doc_id: str
    rev: int
    deleted: bool | None
    seq: int  # 全流帧序（含提交帧），用于同事务内稳定排序


@dataclass
class CommitMeta:
    frame_index: int
    offset: int
    tx: str
    lsn: int
    seq: int


@dataclass
class TxnState:
    tx: str
    committed: bool = False
    lsn: int | None = None
    commit_frame_index: int = -1
    commit_offset: int = -1
    writes: list[WriteMeta] = field(default_factory=list)


@dataclass
class ScanReport:
    total_frames: int = 0
    write_frames: int = 0
    commit_frames: int = 0
    committed_txn_count: int = 0
    uncommitted_txn_count: int = 0
    #: 库中已存在同 (tx, lsn)，整事务跳过
    skipped_txn_count: int = 0
    applied_txn_count: int = 0
    uncommitted_txns: list[str] = field(default_factory=list)
    skipped_txns: list[dict] = field(default_factory=list)
    half_frame: HalfFrame | None = None
    errors: list[dict] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors


def _err(frame_index: int, offset: int, reason: str) -> dict:
    return {"doc_index": frame_index, "offset": offset, "reason": reason}


# ---------------------------------------------------------------------------
# 流式帧扫描：与 FrameReader 同样的有界缓冲策略，但断尾返回半帧而非抛错
# ---------------------------------------------------------------------------
class _RawFrame:
    __slots__ = ("data", "offset", "index")

    def __init__(self, data: bytes, offset: int, index: int):
        self.data = data
        self.offset = offset
        self.index = index


def scan_raw_frames(stream: BinaryIO, sink: BinaryIO | None = None):
    """逐帧产出 :class:`_RawFrame`；流尾断尾时最后产出 :class:`HalfFrame`。

    硬错误（帧长 < 5、声明长度超 16 MiB）抛 :class:`bson.BSONValidationError`。
    缓冲为有界 ``bytearray``，绝不按声明长度预分配。
    """
    buf = bytearray()
    abs_off = 0
    index = 0
    while True:
        # 读到至少 4 字节长度头
        while len(buf) < 4:
            chunk = stream.read(bson.CHUNK_SIZE)
            if not chunk:
                if buf:  # 流尾残留 1~3 字节：半帧
                    yield HalfFrame(
                        frame_index=index,
                        offset=abs_off,
                        byte_length=len(buf),
                        declared_length=None,
                        reason=(
                            f"流尾残留 {len(buf)} 字节，不足 4 字节长度头，"
                            "按断尾半帧舍弃"
                        ),
                    )
                return
            if sink is not None:
                sink.write(chunk)
            buf.extend(chunk)

        declared = int.from_bytes(buf[:4], "little", signed=True)
        if declared < 5:
            raise bson.BSONValidationError(
                f"帧长度字段非法: {declared}（最小为 5）", index, abs_off
            )
        if declared > bson.MAX_DOC_BYTES:
            raise bson.BSONValidationError(
                f"帧声明长度 {declared} 字节超过单篇上限 "
                f"{bson.MAX_DOC_BYTES} 字节 (16 MiB)",
                index,
                abs_off,
            )

        # 读到整帧
        while len(buf) < declared:
            chunk = stream.read(bson.CHUNK_SIZE)
            if not chunk:
                yield HalfFrame(
                    frame_index=index,
                    offset=abs_off,
                    byte_length=len(buf),
                    declared_length=declared,
                    reason=(
                        f"合法帧长声明 {declared} 字节，流在 {len(buf)} 字节处"
                        "结束（断尾半帧），未收齐部分随未提交事务舍弃"
                    ),
                )
                return
            if sink is not None:
                sink.write(chunk)
            buf.extend(chunk)

        data = bytes(buf[:declared])
        frame_offset = abs_off
        del buf[:declared]
        abs_off += declared
        yield _RawFrame(data=data, offset=frame_offset, index=index)
        index += 1


# ---------------------------------------------------------------------------
# tx 剔除：仅删顶层 tx 元素，其余字节与顺序原样保留，重算外层长度
# ---------------------------------------------------------------------------
def strip_tx(frame: bytes) -> bytes:
    """剔除写帧顶层 ``tx`` 元素，返回合入用的标准冷备文档字节。

    内层文档/数组即便存在同名字段也不动；除被删元素外逐字节保留，
    仅外层文档长度前缀按新长度重算。
    """
    parsed = bson.parse_document(frame)
    tx_el = parsed.get(TX_FIELD)
    if tx_el is None:
        raise bson.BSONValidationError(
            f"写帧缺少顶层非空字符串字段 {TX_FIELD!r}",
            parsed.doc_index,
            parsed.stream_offset,
        )
    start, end = tx_el.start, tx_el.end
    # 新帧 = 新长度头(4) + 原 body 去掉 tx 元素区间
    new_len = len(frame) - (end - start)
    return (
        new_len.to_bytes(4, "little", signed=True)
        + frame[4:start]
        + frame[end:]
    )


# ---------------------------------------------------------------------------
# 全量扫描 + 契约/事务校验（不触碰现库写入；existing 由 store 注入）
# ---------------------------------------------------------------------------
def scan_wal(
    stream: BinaryIO,
    sink: BinaryIO | None = None,
    existing_txns: dict[str, int] | None = None,
    existing_lsns: dict[int, str] | None = None,
) -> ScanReport:
    """扫描整条 WAL，返回 :class:`ScanReport`。

    :param existing_txns: 库中已应用事务 ``{tx: lsn}``，用于幂等跳过与
        同 tx 不同 lsn 的冲突判定。
    :param existing_lsns: 库中已占用的 ``{lsn: tx}``，用于拦截跨流 lsn 冲突。
    硬错误累计在 ``report.errors``（不在首个错误处中断，尽量多报），
    调用方据此决定整份退回。
    """
    existing_txns = existing_txns or {}
    existing_lsns = existing_lsns or {}
    report = ScanReport()
    txns: dict[str, TxnState] = {}
    lsn_owner: dict[int, str] = {}  # 本流内新提交 lsn -> tx
    seq = 0

    def state_for(tx: str) -> TxnState:
        st = txns.get(tx)
        if st is None:
            st = TxnState(tx=tx)
            txns[tx] = st
        return st

    try:
        for item in scan_raw_frames(stream, sink):
            if isinstance(item, HalfFrame):
                report.half_frame = item
                break

            frame_index, offset, frame = item.index, item.offset, item.data
            try:
                doc = bson.parse_document(
                    frame, doc_index=frame_index, stream_offset=offset
                )
            except bson.BSONValidationError as exc:
                report.errors.append(
                    _err(exc.doc_index, exc.offset, f"完整帧 BSON 有误: {exc.reason}")
                )
                continue

            names = [el.name for el in doc.elements]
            has_commit_marker = LSN_FIELD in names
            has_id = "_id" in names

            if has_commit_marker and has_id:
                report.errors.append(
                    _err(
                        frame_index,
                        offset,
                        "帧同时携带提交字段 lsn 与写帧字段 _id，"
                        "写帧与提交帧契约不可混用",
                    )
                )
                continue

            if has_commit_marker:
                report.commit_frames += 1
                # 提交帧：仅含 tx 与非负 int64 lsn
                extra = [n for n in names if n not in (TX_FIELD, LSN_FIELD)]
                if extra:
                    report.errors.append(
                        _err(
                            frame_index,
                            offset,
                            f"提交帧只能含 {TX_FIELD!r} 与 {LSN_FIELD!r}，"
                            f"出现多余字段 {extra}",
                        )
                    )
                    continue
                tx_el = doc.get(TX_FIELD)
                lsn_el = doc.get(LSN_FIELD)
                if tx_el is None or tx_el.type_code != bson.TYPE_STRING or not tx_el.value:
                    report.errors.append(
                        _err(frame_index, offset, "提交帧 tx 必须为非空字符串")
                    )
                    continue
                if lsn_el is None or lsn_el.type_code != bson.TYPE_INT64:
                    report.errors.append(
                        _err(frame_index, offset, "提交帧 lsn 必须为 int64")
                    )
                    continue
                if lsn_el.value < 0:
                    report.errors.append(
                        _err(
                            frame_index,
                            offset,
                            f"提交帧 lsn 必须为非负整数，实际 {lsn_el.value}",
                        )
                    )
                    continue

                tx, lsn = tx_el.value, int(lsn_el.value)
                st = state_for(tx)
                if st.committed:
                    report.errors.append(
                        _err(
                            frame_index,
                            offset,
                            f"tx {tx!r} 重复提交：已在文档 "
                            f"{st.commit_frame_index} 提交过",
                        )
                    )
                    continue
                owner = lsn_owner.get(lsn)
                if owner is not None and owner != tx:
                    report.errors.append(
                        _err(
                            frame_index,
                            offset,
                            f"lsn 冲突: lsn={lsn} 已被 tx {owner!r} 提交，"
                            f"tx {tx!r} 不得复用",
                        )
                    )
                    continue
                existing_lsn = existing_txns.get(tx)
                if existing_lsn is not None:
                    if existing_lsn != lsn:
                        report.errors.append(
                            _err(
                                frame_index,
                                offset,
                                f"tx {tx!r} 已在库中以 lsn={existing_lsn} 应用，"
                                f"本流提交 lsn={lsn} 与之冲突",
                            )
                        )
                        continue
                    # 同 (tx, lsn) 重放：整事务跳过，不参与 lsn 占用
                    st.committed = True
                    st.lsn = lsn
                    st.commit_frame_index = frame_index
                    st.commit_offset = offset
                    report.skipped_txns.append(
                        {"tx": tx, "lsn": lsn, "frame_index": frame_index}
                    )
                    continue
                # 跨流 lsn 冲突：该 lsn 已被库中另一个 tx 占用
                db_owner = existing_lsns.get(lsn)
                if db_owner is not None:
                    report.errors.append(
                        _err(
                            frame_index,
                            offset,
                            f"lsn 冲突: lsn={lsn} 已在库中归属于 tx {db_owner!r}，"
                            f"tx {tx!r} 不得复用",
                        )
                    )
                    continue
                lsn_owner[lsn] = tx
                st.committed = True
                st.lsn = lsn
                st.commit_frame_index = frame_index
                st.commit_offset = offset
                continue

            # ---- 写帧 ----
            report.write_frames += 1
            tx_el = doc.get(TX_FIELD)
            if tx_el is None or tx_el.type_code != bson.TYPE_STRING or not tx_el.value:
                report.errors.append(
                    _err(frame_index, offset, f"写帧必须带非空字符串字段 {TX_FIELD!r}")
                )
                continue
            tx = tx_el.value
            st = state_for(tx)
            if st.committed:
                report.errors.append(
                    _err(
                        frame_index,
                        offset,
                        f"tx {tx!r} 已在文档 {st.commit_frame_index} 提交，"
                        "提交之后不允许续写",
                    )
                )
                continue
            try:
                stripped = strip_tx(frame)
                std_doc = bson.parse_document(
                    stripped, doc_index=frame_index, stream_offset=offset
                )
                doc_id, rev, deleted = bson.validate_top_level(std_doc)
            except bson.BSONValidationError as exc:
                report.errors.append(
                    _err(frame_index, offset, f"写帧契约不符: {exc.reason}")
                )
                continue
            st.writes.append(
                WriteMeta(
                    frame_index=frame_index,
                    offset=offset,
                    length=len(frame),
                    tx=tx,
                    doc_id=doc_id,
                    rev=rev,
                    deleted=deleted,
                    seq=seq,
                )
            )
            seq += 1

    except bson.BSONValidationError as exc:  # 分帧级硬错误（非法/超限长度）
        report.errors.append(_err(exc.doc_index, exc.offset, exc.reason))

    report.total_frames = report.write_frames + report.commit_frames

    # 未提交事务（出现过写帧但没有提交帧）
    uncommitted = [tx for tx, st in txns.items() if not st.committed and st.writes]
    report.uncommitted_txns = sorted(uncommitted)
    report.uncommitted_txn_count = len(report.uncommitted_txns)
    report.committed_txn_count = sum(1 for st in txns.values() if st.committed)
    report.skipped_txn_count = len(report.skipped_txns)

    # 提交事务按 lsn 升序排列（同 tx 内写帧按帧序），供回放使用
    committed = [st for st in txns.values() if st.committed]
    committed.sort(key=lambda st: (st.lsn, st.commit_frame_index))
    report._committed = committed  # type: ignore[attr-defined]
    report._txns = txns  # type: ignore[attr-defined]
    report.applied_txn_count = sum(
        1 for st in committed if not _is_skipped(st, report)
    )
    return report


def _is_skipped(st: TxnState, report: ScanReport) -> bool:
    return any(s["tx"] == st.tx for s in report.skipped_txns)


def iter_apply_writes(report: ScanReport):
    """按 ``lsn 升序、同事务帧序`` 产出待套用的 :class:`WriteMeta`。

    库中已存在的同 (tx, lsn) 事务整体跳过；未提交事务的写帧不产出。
    """
    skipped = {s["tx"] for s in report.skipped_txns}
    for st in report._committed:  # type: ignore[attr-defined]
        if st.tx in skipped:
            continue
        for w in sorted(st.writes, key=lambda w: w.seq):
            yield w
