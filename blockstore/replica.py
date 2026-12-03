"""副本状态机。

职责:
1. 维护块数据 (version/value/digest), 以及生命周期状态
   ONLINE / DOWN / QUARANTINED, RANGE 策略下还有按坏块范围的封锁集合。
2. *顺序 apply*: 日志条目严格按全局 seq 进入每副本的有序队列,
   正常写与修复写走同一条队列、同一套接受规则, 不存在旁路。
3. 异步 scrub: 周期性逐块复算版本绑定散列, 发现静默腐坏后上报,
   检测与写入路径解耦 (坏块检测按副本异步完成)。
4. 读: 返回本地版本与复算散列, 是否可信由协调者对照锚点裁决,
   副本自身不具备"可信"话语权。
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from enum import Enum

from .hashing import version_bound_digest, corrupt_bytes
from .journal import JournalEntry, EntryKind


class ReplicaState(Enum):
    ONLINE = "ONLINE"
    DOWN = "DOWN"           # 掉盘: 消息不可达
    QUARANTINED = "QUAR"    # 整盘隔离: 不服务客户端流量, 只接受修复写


class ApplyStatus(Enum):
    APPLIED = "APPLIED"
    DUPLICATE = "DUPLICATE"
    STALE = "STALE"                       # 陈旧正常写 (迟到的旧版本)
    STALE_REPAIR = "STALE_REPAIR"         # 修复快照已被更新的提交覆盖
    REJECTED_DOWN = "REJECTED_DOWN"
    REJECTED_QUARANTINED = "REJECTED_QUARANTINED"
    REJECTED_BLOCKED = "REJECTED_BLOCKED"
    CORRUPTION_DETECTED = "CORRUPTION_DETECTED"


class ReadStatus(Enum):
    OK = "OK"
    UNAVAILABLE = "UNAVAILABLE"   # 掉盘 / 隔离 / 范围封锁
    MISSING = "MISSING"
    BAD_DIGEST = "BAD_DIGEST"     # 本地复算散列与记录不符 (静默腐坏)


@dataclass
class BlockRecord:
    version: int
    value: bytes
    digest: str
    # 静默腐坏标记: 字节与声明散列不符但尚未被 scrub/读检测。
    # 对账不处理这类块 (检测权属于异步 scrub), 只追版本落后/缺失。
    silent_corrupt: bool = False

    def recompute_digest(self, block_id: int) -> str:
        return version_bound_digest(block_id, self.version, self.value)


@dataclass
class ApplyResult:
    entry: JournalEntry
    status: ApplyStatus
    detail: str = ""


def extent_for(block_id: int, extent_size: int) -> tuple[int, int]:
    """块号 -> 所属范围 [lo, hi)。"""
    base = (block_id // extent_size) * extent_size
    return base, base + extent_size


class Replica:
    def __init__(
        self,
        rid: int,
        n_blocks: int,
        extent_size: int,
        scrub_period: float,
        scrub_batch: int = 8,
    ) -> None:
        self.rid = rid
        self.n_blocks = n_blocks
        self.extent_size = extent_size
        self.scrub_period = scrub_period
        self.scrub_batch = scrub_batch

        self.state: ReplicaState = ReplicaState.ONLINE
        self.blocks: dict[int, BlockRecord] = {}

        # 每副本独立的 *应用序号* (不同于全局日志 seq):
        # 只对实际投递给本副本的条目计数。单播给其它副本的修复写
        # 不会在本副本形成序号空洞, 因此不会造成队首阻塞。
        self._pending: dict[int, JournalEntry] = {}
        self._next_apply_index: int = 1
        self.applied_seq: int = 0          # 已处理的本副本条目数
        # 全局日志 seq -> 本副本应用序号 (重复投递判定)
        self._seen_global_seqs: set[int] = set()

        # RANGE 策略的封锁范围 (lo, hi); 范围内拒绝正常写/读, 放行修复写
        self.blocked_ranges: set[tuple[int, int]] = set()
        # 已检测确认的坏块
        self.bad_blocks: set[int] = set()
        # 已注入但尚未被 scrub/读发现的静默腐坏块
        self.corruption_pending: set[int] = set()

        # 下一次 scrub 的虚拟时间与逐块扫描游标
        self.next_scrub_at: float = 0.0
        self._scrub_cursor: int = 0

    # ------------------------------------------------------------ 生命周期
    def inject_down(self) -> None:
        self.state = ReplicaState.DOWN

    def bring_up(self) -> None:
        assert self.state is ReplicaState.DOWN
        self.state = ReplicaState.ONLINE

    def quarantine(self) -> None:
        assert self.state is ReplicaState.ONLINE
        self.state = ReplicaState.QUARANTINED

    def unquarantine(self) -> None:
        assert self.state is ReplicaState.QUARANTINED
        self.state = ReplicaState.ONLINE
        self.blocked_ranges.clear()

    def block_extent(self, block_id: int) -> tuple[int, int]:
        lo, hi = extent_for(block_id, self.extent_size)
        self.blocked_ranges.add((lo, hi))
        return lo, hi

    def release_extent(self, lo: int, hi: int) -> None:
        self.blocked_ranges.discard((lo, hi))
        for b in range(lo, min(hi, self.n_blocks)):
            self.bad_blocks.discard(b)
            self.corruption_pending.discard(b)

    def is_blocked(self, block_id: int) -> bool:
        return any(lo <= block_id < hi for lo, hi in self.blocked_ranges)

    def blocked_block_count(self) -> int:
        return sum(
            min(hi, self.n_blocks) - lo for lo, hi in self.blocked_ranges
        )

    def can_serve(self, block_id: int) -> bool:
        """读路径可用性 (不代表数据正确, 正确性由锚点散列裁决)。"""
        if self.state is not ReplicaState.ONLINE:
            return False
        return not self.is_blocked(block_id)

    # ------------------------------------------------------------ 故障注入
    def corrupt_stored_block(self, block_id: int, rng) -> bool:
        """位腐坏: 原地翻转字节, 记录的声明散列不变, 等待异步 scrub 发现。"""
        record = self.blocks.get(block_id)
        if record is None:
            return False
        record.value = corrupt_bytes(rng, record.value)
        record.silent_corrupt = True
        self.corruption_pending.add(block_id)
        return True

    def mark_phantom_corruption(self, block_id: int) -> None:
        """幻影 ACK: 已"成功"写入的块实际上字节是坏的。"""
        self.corruption_pending.add(block_id)
        record = self.blocks.get(block_id)
        if record is not None:
            record.silent_corrupt = True

    # ------------------------------------------------------------ 顺序 apply
    def enqueue(self, entry: JournalEntry) -> bool:
        """条目进入本副本有序队列。

        以全局日志 seq 去重 (重复/重投), 以本副本独立的应用序号保序。
        """
        if entry.seq in self._seen_global_seqs:
            return False
        self._seen_global_seqs.add(entry.seq)
        index = self._next_apply_index
        self._next_apply_index += 1
        self._pending[index] = entry
        return True

    def has_seen(self, global_seq: int) -> bool:
        return global_seq in self._seen_global_seqs

    def head_ready(self) -> bool:
        return (self.applied_seq + 1) in self._pending

    def try_apply(self) -> list[ApplyResult]:
        """按本副本应用序号顺序处理全部已排队条目。

        拒绝 (掉盘/隔离/封锁/陈旧) 同样消耗应用序号, 保证顺序不跳过。
        """
        results: list[ApplyResult] = []
        while (self.applied_seq + 1) in self._pending:
            index = self.applied_seq + 1
            entry = self._pending.pop(index)
            self.applied_seq = index
            results.append(self._apply_one(entry))
        return results

    def _apply_one(self, entry: JournalEntry) -> ApplyResult:
        bid = entry.block_id

        if self.state is ReplicaState.DOWN:
            return ApplyResult(entry, ApplyStatus.REJECTED_DOWN)

        if entry.kind is EntryKind.REPAIR_WRITE:
            return self._apply_repair(entry)

        # 正常客户端写
        if self.state is ReplicaState.QUARANTINED:
            return ApplyResult(entry, ApplyStatus.REJECTED_QUARANTINED)
        if self.is_blocked(bid):
            return ApplyResult(entry, ApplyStatus.REJECTED_BLOCKED)

        current = self.blocks.get(bid)
        if current is not None and current.version >= entry.version:
            # 迟到的旧写: 新版本已落地, 绝不允许旧值回卷
            return ApplyResult(
                entry,
                ApplyStatus.STALE,
                f"have v{current.version} got v{entry.version}",
            )

        self.blocks[bid] = BlockRecord(entry.version, entry.value, entry.digest)
        if bid in self.corruption_pending:
            # 注入的幻影写: ACK 照常返回, 但落盘字节被破坏
            record = self.blocks[bid]
            record.value = corrupt_bytes(random.Random(entry.seq), record.value)
            record.silent_corrupt = True
        return ApplyResult(entry, ApplyStatus.APPLIED)

    def _apply_repair(self, entry: JournalEntry) -> ApplyResult:
        bid = entry.block_id
        # 隔离盘与封锁范围都 *放行* 修复写 —— 这是它们恢复的唯一通道
        current = self.blocks.get(bid)
        if current is not None:
            if current.version > entry.version:
                # 追赶副本的块值在修复前已被新提交覆盖:
                # 修复快照陈旧, 拒绝回卷, 交协调者按当前锚点重排
                return ApplyResult(
                    entry,
                    ApplyStatus.STALE_REPAIR,
                    f"have v{current.version} repair v{entry.version}",
                )
            if current.version == entry.version:
                if current.digest == entry.digest \
                        and current.recompute_digest(bid) == entry.digest:
                    return ApplyResult(entry, ApplyStatus.DUPLICATE)
                # 版本相同但字节腐坏 (散列不符): 正是修复要纠正的情形,
                # 用绑定散列的正确快照覆盖
                # 落到下方统一写入

        self.blocks[bid] = BlockRecord(entry.version, entry.value, entry.digest)
        # 修复落地后复算校验, 确认与版本绑定散列一致
        if self.blocks[bid].recompute_digest(bid) != entry.digest:
            return ApplyResult(entry, ApplyStatus.CORRUPTION_DETECTED)
        self.corruption_pending.discard(bid)
        self.bad_blocks.discard(bid)
        return ApplyResult(entry, ApplyStatus.APPLIED)

    # ------------------------------------------------------------ 异步 scrub
    def schedule_scrub(self, rng, now: float) -> float:
        """安排下一次 scrub 起始时间 (带抖动, 三副本错开)。"""
        jitter = rng.uniform(0.0, 0.2 * self.scrub_period)
        self.next_scrub_at = now + self.scrub_period + jitter
        return self.next_scrub_at

    def scrub_round(self) -> list[tuple[int, str]]:
        """一次异步 scrub 轮次: 扫描一个小批次的块。

        全副本异步逐块扫描, 检测与客户端写入路径完全解耦;
        返回本轮发现的全部 (block_id, 原因)。
        """
        findings: list[tuple[int, str]] = []
        if self.state is ReplicaState.DOWN:
            return findings
        span = max(self.n_blocks, 1)
        for _ in range(self.scrub_batch):
            bid = self._scrub_cursor % span
            self._scrub_cursor += 1
            record = self.blocks.get(bid)
            if record is None:
                continue
            if record.recompute_digest(bid) != record.digest:
                self.corruption_pending.discard(bid)
                self.bad_blocks.add(bid)
                findings.append((bid, "digest_mismatch"))
        return findings

    def scrub_step(self) -> tuple[int, str] | None:
        """扫描游标处的一个块 (单步接口, 测试用)。"""
        if self.state is ReplicaState.DOWN:
            return None
        bid = self._scrub_cursor % max(self.n_blocks, 1)
        self._scrub_cursor += 1
        record = self.blocks.get(bid)
        if record is None:
            return None
        if record.recompute_digest(bid) != record.digest:
            self.corruption_pending.discard(bid)
            self.bad_blocks.add(bid)
            return bid, "digest_mismatch"
        return None

    # ------------------------------------------------------------ 读
    def read(self, block_id: int) -> tuple[ReadStatus, int, str, bytes | None]:
        if not self.can_serve(block_id):
            return ReadStatus.UNAVAILABLE, 0, "", None
        record = self.blocks.get(block_id)
        if record is None:
            return ReadStatus.MISSING, 0, "", None
        recomputed = record.recompute_digest(block_id)
        if recomputed != record.digest:
            return ReadStatus.BAD_DIGEST, record.version, recomputed, record.value
        return ReadStatus.OK, record.version, record.digest, record.value

    def latest_version(self, block_id: int) -> int:
        record = self.blocks.get(block_id)
        return record.version if record else 0

    def has_block(self, block_id: int) -> bool:
        return block_id in self.blocks
