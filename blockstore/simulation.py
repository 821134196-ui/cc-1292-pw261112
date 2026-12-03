"""确定性离散事件运行时。

- 单进程、虚拟时间、堆调度, 全部随机量来自同一个带种子的 Random,
  两种修复策略在 *完全相同* 的工作负载与故障序列下对照。
- 正常写与修复写统一走 EVENT_DELIVER -> 副本顺序队列 -> EVENT_APPLY,
  故障注入 (掉盘/位腐坏/幻影 ACK/延迟重复 ACK) 只改变副本状态与
  网络行为, 不改写定序与提交规则。
"""

from __future__ import annotations

import heapq
import random
from dataclasses import dataclass, field

from . import events as ev
from .coordinator import Coordinator, RepairPolicy
from .journal import Journal, EntryKind
from .metrics import Metrics, FaultTrace
from .replica import Replica, ReplicaState, ApplyStatus, ReadStatus


@dataclass
class SimConfig:
    n_blocks: int = 128
    extent_size: int = 8
    block_size: int = 4096              # 字节, 仅用于修复传输量换算
    scrub_period: float = 120.0
    scrub_batch: int = 8
    net_delay: float = 4.0
    net_jitter: float = 1.5
    apply_delay: float = 1.0
    write_timeout: float = 90.0
    retry_backoff: float = 15.0
    max_write_retries: int = 5
    read_deadline: float = 30.0
    repair_pump_period: float = 0.25
    transfer_delay_base: float = 12.0
    reconcile_period: float = 30.0
    sample_period: float = 25.0
    max_time: float = 20000.0


@dataclass
class WorkloadOp:
    at: float
    kind: str               # "write" | "read"
    block_id: int
    value: bytes | None = None
    tag: str = ""


@dataclass
class FaultInjection:
    at: float
    kind: str               # disk_down / disk_up / bitrot / phantom_ack
    replica: int
    block_id: int | None = None
    down_until: float | None = None
    fault_id: str = ""


class Simulation:
    def __init__(
        self,
        policy: RepairPolicy,
        config: SimConfig | None = None,
        seed: int = 1292,
        workload: list[WorkloadOp] | None = None,
        faults: list[FaultInjection] | None = None,
    ) -> None:
        self.cfg = config or SimConfig()
        self.policy = policy
        self.rng = random.Random(seed)
        self.workload = list(workload or [])
        self.faults = list(faults or [])

        self.journal = Journal()
        self.metrics = Metrics(n_replicas=3, quorum=2)
        self.replicas = [
            Replica(
                rid=i,
                n_blocks=self.cfg.n_blocks,
                extent_size=self.cfg.extent_size,
                scrub_period=self.cfg.scrub_period,
                scrub_batch=self.cfg.scrub_batch,
            )
            for i in range(3)
        ]
        self.coord = Coordinator(
            self.journal, self.replicas, policy, self.cfg, self.metrics
        )
        self.coord.attach(self)

        self.now: float = 0.0
        self._heap: list[tuple[float, int, str, object]] = []
        self._event_id = 0
        self._cancelled: set[int] = set()
        # seq -> 客户端提交时刻 (写延迟统计)
        self.write_submit_time: dict[int, float] = {}
        # 每副本 apply 串行化占用到的时刻 (顺序机制的物理表达)
        self._replica_busy_until: list[float] = [0.0, 0.0, 0.0]
        # 每副本修复接收带宽水位: 修复传输严格串行, 下一个传输的最早
        # 开始时刻 = max(now, 水位)。恢复窗口因此随修复块数线性增长。
        self._repair_busy_until: list[float] = [0.0, 0.0, 0.0]
        self._degraded_open: float | None = None
        self._stop_scheduled = False

    # ============================================================ 调度
    def schedule(self, delay: float, event: str, payload) -> int:
        self._event_id += 1
        eid = self._event_id
        heapq.heappush(self._heap, (self.now + max(0.0, delay), eid, event, payload))
        return eid

    def cancel(self, eid: int | None) -> None:
        if eid is not None:
            self._cancelled.add(eid)

    def schedule_repair_transfer(self, rid: int, n_bytes: int,
                                 payload) -> float:
        """修复传输在目标副本侧严格按带宽串行, 返回传输完成的绝对时刻。

        协调者据此把泵的下一拍对齐到当前传输完成, 使 N 个修复块的总
        恢复时间 ≈ N × 单块传输成本; 与正常写共享同一个事件堆
        (同一套顺序机制), 仅占用独立的修复接收水位。
        """
        delay = self.cfg.transfer_delay_base * n_bytes / self.cfg.block_size
        start = max(self.now, self._repair_busy_until[rid])
        finish = start + delay
        self._repair_busy_until[rid] = finish
        self.schedule(finish - self.now, ev.EVENT_DELIVER, payload)
        return finish

    # ============================================================ trace
    def trace_fault(self, fault: FaultInjection) -> None:
        self.metrics.faults[fault.fault_id] = FaultTrace(
            fault_id=fault.fault_id,
            kind=fault.kind,
            replica=fault.replica,
            block_id=fault.block_id,
            injected_at=fault.at,
        )

    def _match_fault(self, kind_prefix: str, rid: int,
                     block_id: int | None) -> FaultTrace | None:
        candidates = [
            t for t in self.metrics.faults.values()
            if t.kind.startswith(kind_prefix)
            and t.replica == rid
            and t.injected_at <= self.now
        ]
        if block_id is not None:
            exact = [t for t in candidates if t.block_id == block_id]
            if exact:
                return exact[0]
        return candidates[0] if candidates else None

    def trace_detect(self, at: float, rid: int, block_id: int) -> None:
        trace = self._match_fault("bitrot", rid, block_id) \
            or self._match_fault("phantom", rid, block_id)
        if trace is not None and trace.detected_at is None:
            trace.detected_at = at

    def trace_isolate(self, at: float, rid: int, isolation_kind: str) -> None:
        # 只挂到故障已注入、且尚未登记隔离动作的 trace 上
        for trace in self.metrics.faults.values():
            if (trace.replica == rid and trace.isolated_at is None
                    and trace.injected_at <= at):
                trace.isolated_at = at
                trace.isolation_kind = isolation_kind
                return

    def trace_recovery(self, at: float, rid: int) -> None:
        for trace in self.metrics.faults.values():
            if trace.replica == rid and trace.recovered_at is None:
                trace.recovered_at = at

    def fault_kind(self, rid: int, block_id: int) -> str | None:
        trace = self._match_fault("bitrot", rid, block_id) \
            or self._match_fault("phantom", rid, block_id)
        return trace.kind if trace else None

    # ============================================================ 初始化
    def _bootstrap(self) -> None:
        for op in self.workload:
            self.schedule(op.at - 0.0, ev.EVENT_WRITE if op.kind == "write"
                          else ev.EVENT_READ, op)
        for fault in self.faults:
            self.trace_fault(fault)
            self.schedule(fault.at, ev.EVENT_FAULT, fault)
        for replica in self.replicas:
            replica.schedule_scrub(self.rng, self.now)
            self.schedule(replica.next_scrub_at, ev.EVENT_SCRUB, replica.rid)
        self.schedule(self.cfg.reconcile_period, ev.EVENT_RECONCILE, None)
        self.schedule(self.cfg.sample_period, ev.EVENT_SAMPLE, None)
        self.schedule(self.cfg.max_time, ev.EVENT_STOP, None)

    # ============================================================ 主循环
    def run(self) -> Metrics:
        self._bootstrap()
        while self._heap:
            ts, eid, event, payload = heapq.heappop(self._heap)
            if eid in self._cancelled:
                continue
            self.now = ts
            handler = getattr(self, f"_on_{event}", None)
            if handler is None:
                raise RuntimeError(f"未知事件 {event}")
            handler(payload)
        self._finalize_metrics()
        return self.metrics

    # ------------------------------------------------------------ 工作负载
    def _on_write(self, op: WorkloadOp) -> None:
        seq = self.journal.peek_next_seq()
        self.write_submit_time[seq] = self.now
        self.coord.submit_write(op.block_id, op.value or b"")

    def _on_read(self, op: WorkloadOp) -> None:
        self.coord.submit_read(op.block_id)

    # ------------------------------------------------------------ 故障注入
    def _on_fault(self, fault: FaultInjection) -> None:
        replica = self.replicas[fault.replica]
        if fault.kind == "disk_down":
            # 掉盘外部可见即检测 (投递失败/心跳缺失), 检测时刻即注入时刻
            trace = self.metrics.faults.get(fault.fault_id)
            if trace is not None and trace.detected_at is None:
                trace.detected_at = fault.at
            self.coord.on_disk_down(fault.replica)
            if fault.down_until is not None:
                # 掉盘期间的投递在 _on_deliver 里被丢弃; 安排旧副本回归
                self.schedule(
                    fault.down_until - fault.at,
                    ev.EVENT_FAULT,
                    FaultInjection(
                        at=fault.down_until,
                        kind="disk_up",
                        replica=fault.replica,
                        fault_id=fault.fault_id,
                    ),
                )
        elif fault.kind == "disk_up":
            self.coord.on_disk_up(fault.replica)
            self._drain_after_rejoin(fault.replica)
        elif fault.kind == "bitrot":
            assert fault.block_id is not None
            replica.corrupt_stored_block(fault.block_id, self.rng)
        elif fault.kind == "phantom_ack":
            assert fault.block_id is not None
            replica.mark_phantom_corruption(fault.block_id)
        else:
            raise AssertionError(f"未知故障类型 {fault.kind}")

    # ------------------------------------------------------------ 投递 / apply
    def _drain_after_rejoin(self, rid: int) -> None:
        """旧副本回归: 立即按序排空回归后已投递、排队中的条目。

        副本用独立应用序号, 掉盘期缺失的全局条目不构成空洞;
        真正缺的块由协调者对账/修复泵补齐。
        """
        replica = self.replicas[rid]
        results = replica.try_apply()
        for result in results:
            self.coord.on_apply_result(
                rid, result.entry, result.status, result.detail
            )
    def _on_deliver(self, payload: tuple[int, int]) -> None:
        seq, rid = payload
        entry = self.journal.get(seq)
        replica = self.replicas[rid]
        if entry is None:
            return
        # 掉盘: 消息不可达。正常写不扇出到 DOWN 副本; 迟到在途消息
        # 直接丢弃即可 —— 副本用独立应用序号, 不存在全局序号空洞问题
        if replica.state is ReplicaState.DOWN:
            return
        # 修复写只投目标副本
        if entry.is_repair() and entry.target_replica != rid:
            return
        queued = replica.enqueue(entry)
        if not queued:
            self._redeliver_already_seen(rid, entry)
            return
        # 顺序机制的物理表达: 同一副本上的 apply 串行占用
        start = max(self.now, self._replica_busy_until[rid])
        self._replica_busy_until[rid] = start + self.cfg.apply_delay
        self.schedule(
            max(0.0, start - self.now) + self.cfg.apply_delay,
            ev.EVENT_APPLY,
            (seq, rid),
        )

    def _redeliver_already_seen(self, rid: int, entry) -> None:
        """重复/重投到一个本副本已处理过的条目。

        不能静默丢弃: 协调者的重投正等着这次确认。按本地实际落地
        结果补回一个幂等 ACK (已落地 -> DUPLICATE 等价确认;
        旧版本 -> STALE; 修复同版本 -> DUPLICATE)。
        """
        replica = self.replicas[rid]
        record = replica.blocks.get(entry.block_id)
        if entry.is_repair():
            if record is not None and record.version >= entry.version:
                self.coord.on_apply_result(
                    rid, entry, ApplyStatus.DUPLICATE, "redelivery"
                )
            return
        # 客户端写 (duplicate_acks 由协调者统一计数)
        if record is not None and record.version < entry.version:
            # 曾因旧状态拒绝, 现状仍落后: 重走拒绝语义由协调者忽略
            self.coord.on_apply_result(
                rid, entry, ApplyStatus.STALE, "redelivery-stale"
            )
        else:
            self.coord.on_apply_result(
                rid, entry, ApplyStatus.DUPLICATE, "redelivery"
            )

    def _on_apply(self, payload: tuple[int, int]) -> None:
        seq, rid = payload
        replica = self.replicas[rid]
        # 队列严格按 seq 出队; 若队首之前还有阻塞条目, 本次一并处理
        results = replica.try_apply()
        for result in results:
            self.coord.on_apply_result(
                rid, result.entry, result.status, result.detail
            )

    # ------------------------------------------------------------ 读响应
    def _on_read_resp(self, payload: tuple[int, int, int]) -> None:
        cid, rid, block_id = payload
        replica = self.replicas[rid]
        status, version, digest, _value = replica.read(block_id)
        self.coord.on_read_response(
            rid, cid, block_id, status, version, digest
        )

    def _on_read_deadline(self, cid: int) -> None:
        self.coord.on_read_deadline(cid)

    def _on_write_timeout(self, seq: int) -> None:
        self.coord.on_write_timeout(seq)

    # ------------------------------------------------------------ scrub
    def _on_scrub(self, rid: int) -> None:
        replica = self.replicas[rid]
        for block_id, reason in replica.scrub_round():
            self.coord.on_scrub_finding(rid, block_id, reason)
        nxt = replica.schedule_scrub(self.rng, self.now)
        self.schedule(nxt - self.now, ev.EVENT_SCRUB, rid)

    # ------------------------------------------------------------ 修复/对账
    def _on_repair_pump(self, rid: int) -> None:
        self.coord.on_repair_pump(rid)

    def _on_reconcile(self, _payload) -> None:
        self.coord.on_reconcile()
        self.schedule(self.cfg.reconcile_period, ev.EVENT_RECONCILE, None)

    # ------------------------------------------------------------ 采样
    def _on_sample(self, _payload) -> None:
        lagging = 0
        bad = 0
        blocked = 0
        quarantined = 0
        for replica in self.replicas:
            if replica.state is ReplicaState.QUARANTINED:
                quarantined += 1
            if replica.state is ReplicaState.DOWN:
                lagging += 1
            bad += len(replica.bad_blocks) + len(replica.corruption_pending)
            blocked += replica.blocked_block_count()
            if replica.state is ReplicaState.ONLINE:
                for bid in range(replica.n_blocks):
                    anchor = self.journal.anchor(bid)
                    if anchor is None:
                        continue
                    record = replica.blocks.get(bid)
                    if record is None or record.version != anchor.version \
                            or record.digest != anchor.digest:
                        lagging += 1
                        break
        self.metrics.convergence_samples.append(
            (self.now, lagging, bad, blocked, quarantined)
        )

        degraded = lagging > 0 or bad > 0 or blocked > 0 or quarantined > 0
        if degraded and self._degraded_open is None:
            self._degraded_open = self.now
        elif not degraded and self._degraded_open is not None:
            self.metrics.degraded_windows.append(
                (self._degraded_open, self.now)
            )
            self._degraded_open = None

        if self.metrics.convergence_time is None and self.coord.cluster_healthy():
            self.metrics.convergence_time = self.now
        self.schedule(self.cfg.sample_period, ev.EVENT_SAMPLE, None)

    def _on_stop(self, _payload) -> None:
        self._heap.clear()

    # ============================================================ 收尾
    def _finalize_metrics(self) -> None:
        # 未闭合的降级窗口
        if self._degraded_open is not None:
            self.metrics.degraded_windows.append(
                (self._degraded_open, self.now)
            )
        # 恢复时刻: 未由解封路径登记的, 用当前健康状态补齐
        for trace in self.metrics.faults.values():
            if trace.recovered_at is None and self.coord.replica_healthy(
                trace.replica
            ):
                trace.recovered_at = self.now
