"""协调者: 多数派提交、版本绑定读校验、修复策略与统一顺序机制。

设计要点:
1. 正常写与修复写 *共用同一个 Journal 定序器*。修复写是带
   target_replica 的普通日志条目, 与客户端写走同样的网络投递、
   同样的副本顺序 apply 队列, 没有第二条写通道。
2. 提交只数 APPLIED 多数; REJECTED/STALE/DUPLICATE 均不算数。
   迟到的旧 ACK (写已提交或已超时) 一律忽略并计数。
3. 读校验只信 Journal 锚点上绑定版本的散列; 副本版本落后或散列
   不符都判负, 并对问题副本触发异步修复。
4. 两种修复策略:
   - WHOLE_DISK: 检测到坏块/回归即隔离整盘, 修复全部锚点块后解封;
   - RANGE: 只封锁坏块所在范围, 其余块继续服务, 仅修复受影响范围。
   追赶副本的修复快照可能在落地前被更新的提交覆盖 -> STALE_REPAIR,
   协调者按当前锚点重排, 绝不允许旧值回卷。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from . import events as ev
from .hashing import version_bound_digest
from .journal import Journal, JournalEntry, EntryKind
from .metrics import Metrics
from .replica import Replica, ReplicaState, ApplyStatus, ReadStatus, extent_for


class RepairPolicy(Enum):
    WHOLE_DISK = "whole_disk"   # 先隔离整盘, 全量修复后回归
    RANGE = "range"             # 仅封锁坏范围, 其余继续服务


@dataclass
class InflightWrite:
    client_id: int
    entry: JournalEntry
    acks: set[int] = field(default_factory=set)
    committed: bool = False
    attempts: int = 0
    deadline_event: object | None = None


@dataclass
class InflightRead:
    client_id: int
    block_id: int
    responses: dict[int, tuple[str, int, str]] = field(default_factory=dict)
    good_replica: int | None = None
    served: bool = False
    deadline_event: object | None = None


@dataclass
class RepairTask:
    rid: int
    block_id: int
    reason: str
    enqueued_at: float
    attempts: int = 0
    verify: bool = False     # 整盘回归的强制校验型任务 (即使一致也重传)


class Coordinator:
    def __init__(
        self,
        journal: Journal,
        replicas: list[Replica],
        policy: RepairPolicy,
        config,
        metrics: Metrics,
    ) -> None:
        self.journal = journal
        self.replicas = replicas
        self.policy = policy
        self.cfg = config
        self.metrics = metrics
        self.quorum = metrics.quorum
        self.sim = None  # attach() 注入运行时, 避免循环导入

        self.inflight_writes: dict[int, InflightWrite] = {}
        self.inflight_reads: dict[int, InflightRead] = {}
        self.repair_queue: dict[int, list[RepairTask]] = {
            r.rid: [] for r in replicas
        }
        self.repair_inflight: set[tuple[int, int]] = set()
        # 因热点持续写入而反复陈旧的 (rid,bid) -> 已尝试次数, 退避到对账期
        self._stale_backoff: dict[tuple[int, int], int] = {}
        # 校验型修复的全局日志 seq (整盘回归 verify-and-resync)
        self._verify_seqs: set[int] = set()
        self._pump_running: set[int] = set()
        # RANGE 策略下回归、待追平的副本: 完全对齐时登记恢复窗口闭合
        self._awaiting_recovery: set[int] = set()
        # 耗尽重试仍未达多数的客户端写: 其领先值已落在少数副本,
        # 记录下来由对账在故障恢复后传播, 避免悬空高版本阻塞收敛
        self._uncommitted_writes: dict[int, InflightWrite] = {}
        self._next_client_id = 1

    # ------------------------------------------------------------ 运行时
    def attach(self, sim) -> None:
        self.sim = sim

    @property
    def now(self) -> float:
        return self.sim.now

    def _schedule(self, delay: float, event: str, payload) -> object:
        return self.sim.schedule(delay, event, payload)

    def _net_delay(self) -> float:
        c = self.cfg
        return max(0.0, c.net_delay + self.sim.rng.uniform(-c.net_jitter, c.net_jitter))

    # ============================================================ 写路径
    def submit_write(self, block_id: int, value: bytes) -> int:
        """客户端写: 定版本 -> 入全局日志 -> 扇出 -> 等多数 APPLIED。"""
        cid = self._next_client_id
        self._next_client_id += 1
        # 版本在定序时单调分配: 并发写同一块也不会撞版本
        version = self.journal.next_version_for(block_id)
        entry = self.journal.append(
            EntryKind.CLIENT_WRITE,
            block_id=block_id,
            version=version,
            value=value,
            origin=f"client-w{cid}",
        )
        self.metrics.writes_submitted += 1
        inflight = InflightWrite(client_id=cid, entry=entry)
        self.inflight_writes[entry.seq] = inflight
        self._fanout_write(inflight)
        inflight.deadline_event = self._schedule(
            self.cfg.write_timeout, ev.EVENT_WRITE_TIMEOUT, entry.seq
        )
        return cid

    def _eligible_writers(self, entry: JournalEntry) -> list[Replica]:
        """能接收客户端写的副本: ONLINE。隔离盘不接客户端流量,
        掉盘不可达; ONLINE 但封锁该块的副本仍投递 (由其顺序 apply 拒绝),
        以真实暴露 REJECTED_BLOCKED。"""
        return [r for r in self.replicas if r.state is ReplicaState.ONLINE]

    def _fanout_write(self, inflight: InflightWrite) -> None:
        inflight.attempts += 1
        for replica in self._eligible_writers(inflight.entry):
            self._schedule(
                self._net_delay(),
                ev.EVENT_DELIVER,
                (inflight.entry.seq, replica.rid),
            )

    def on_apply_result(self, rid: int, entry: JournalEntry, status: ApplyStatus,
                        detail: str) -> None:
        self.metrics.record_apply(status.value)
        if entry.kind is EntryKind.CLIENT_WRITE:
            self._on_client_ack(rid, entry, status)
        else:
            self._on_repair_result(rid, entry, status, detail)

    def _on_client_ack(self, rid: int, entry: JournalEntry,
                       status: ApplyStatus) -> None:
        inflight = self.inflight_writes.get(entry.seq)
        if inflight is None or inflight.committed:
            # 错误副本的延迟确认: 写已提交/超时, ACK 已无意义
            if status is ApplyStatus.APPLIED or status is ApplyStatus.DUPLICATE:
                self.metrics.late_acks_ignored += 1
            return

        if status is ApplyStatus.APPLIED:
            inflight.acks.add(rid)
            if len(inflight.acks) >= self.quorum and not inflight.committed:
                self._commit_write(inflight)
            return
        if status is ApplyStatus.DUPLICATE:
            self.metrics.duplicate_acks += 1
            # 幂等重投: 该副本等价于已确认
            inflight.acks.add(rid)
            if len(inflight.acks) >= self.quorum and not inflight.committed:
                self._commit_write(inflight)
            return
        if status is ApplyStatus.STALE:
            # 旧副本迟到的旧写确认, 拒绝计数
            self.metrics.late_acks_ignored += 1
            return
        # REJECTED_DOWN / REJECTED_QUARANTINED / REJECTED_BLOCKED:
        # 不贡献多数, 等待其余副本; 超时机制兜底

    def _commit_write(self, inflight: InflightWrite) -> None:
        inflight.committed = True
        entry = inflight.entry
        current_anchor = self.journal.anchor(entry.block_id)
        # 旧写迟到: 它悬空期间块已被后续提交推进到更高版本。
        # 仍算一次有效提交关闭 (其值确实被多数副本持有过), 但锚点不回卷。
        is_stale_commit = (
            current_anchor is not None
            and entry.version < current_anchor.version
        )
        self.journal.commit_client_write(entry)
        self.metrics.writes_committed += 1
        if is_stale_commit:
            self.metrics.stale_commits += 1
        submitted_at = self.sim.write_submit_time[entry.seq]
        self.metrics.write_latencies.append(self.now - submitted_at)
        if inflight.deadline_event is not None:
            self.sim.cancel(inflight.deadline_event)
        self.inflight_writes.pop(entry.seq, None)

    def on_write_timeout(self, seq: int) -> None:
        inflight = self.inflight_writes.get(seq)
        if inflight is None or inflight.committed:
            return
        self.metrics.write_timeouts += 1
        if inflight.attempts >= self.cfg.max_write_retries + 1:
            # 多数派不可达 (多副本同时故障时可能发生)。不丢数据:
            # 登记为未提交领先写, 等故障副本恢复后由对账传播其值。
            self.inflight_writes.pop(seq, None)
            self._uncommitted_writes[seq] = inflight
            if inflight.deadline_event is not None:
                self.sim.cancel(inflight.deadline_event)
            return
        self.metrics.write_retries += 1
        self._fanout_write(inflight)
        inflight.deadline_event = self._schedule(
            self.cfg.retry_backoff, ev.EVENT_WRITE_TIMEOUT, seq
        )

    # ============================================================ 读路径
    def submit_read(self, block_id: int) -> int:
        cid = self._next_client_id
        self._next_client_id += 1
        self.metrics.reads_submitted += 1
        inflight = InflightRead(client_id=cid, block_id=block_id)
        self.inflight_reads[cid] = inflight
        targets = [r for r in self.replicas if r.can_serve(block_id)]
        for replica in targets:
            self._schedule(
                self._net_delay(), ev.EVENT_READ_RESP,
                (cid, replica.rid, block_id)
            )
        inflight.deadline_event = self._schedule(
            self.cfg.read_deadline, ev.EVENT_READ_DEADLINE, cid
        )
        return cid

    def on_read_response(self, rid: int, cid: int, block_id: int,
                         status: ReadStatus, version: int, digest: str) -> None:
        inflight = self.inflight_reads.get(cid)
        if inflight is None or inflight.served:
            return
        inflight.responses[rid] = (status.value, version, digest)

        anchor = self.journal.anchor(block_id)
        if status is ReadStatus.OK and self.journal.verify_against_anchor(
            block_id, version, digest
        ):
            # 唯一可信情形: 版本与锚点一致且版本绑定散列通过
            self._serve_read(cid, rid)
            return
        if status is ReadStatus.MISSING and anchor is None:
            # 块从未提交: 空读是合法结果, 不构成故障
            self._serve_read(cid, rid)
            return
        if status is ReadStatus.UNAVAILABLE:
            # 投递途中被隔离/封锁: 不视为散列拒绝, 仅消耗一次响应
            return

        # 旧版本值 / 腐坏值 / 本地已察觉的坏散列 / 有锚点却 MISSING
        # —— 读校验拒绝, 只信锚点
        self.metrics.read_rejected_digest += 1
        self._handle_bad_read(rid, block_id, status)

    def _serve_read(self, cid: int, rid: int) -> None:
        inflight = self.inflight_reads.pop(cid, None)
        if inflight is None:
            return
        inflight.served = True
        inflight.good_replica = rid
        self.metrics.reads_served += 1
        self.sim.cancel(inflight.deadline_event)

    def on_read_deadline(self, cid: int) -> None:
        inflight = self.inflight_reads.pop(cid, None)
        if inflight is None or inflight.served:
            return
        # 截止前没有任何通过锚点校验的响应
        self.metrics.read_unavailable += 1

    def _handle_bad_read(self, rid: int, block_id: int,
                         status: ReadStatus) -> None:
        """读校验拒绝后的处置。

        关键区分:
        - BAD_DIGEST: 字节确实腐坏 (版本绑定散列对不上) -> 立即修复/隔离;
        - OK 但版本旧 / 有锚点却 MISSING: 副本只是 *暂时落后*, 这在
          异步复制下是常态, 其余副本仍能给出可信读。不做即时读修复
          (否则热点块会引发"修复->被新提交覆盖->重排"的风暴), 交给
          周期性对账异步追平。
        """
        replica = self.replicas[rid]
        if status is ReadStatus.BAD_DIGEST:
            self.metrics.read_repairs_triggered += 1
            self._on_corruption_found(rid, block_id, "read_digest_mismatch")
            return
        # 版本落后 / 掉队: 仅在整盘策略下, 若副本被标记为已回归却仍漂移,
        # 才升级隔离; 普通在线落后不打断, 由 reconcile 兜底
        if self.policy is RepairPolicy.WHOLE_DISK \
                and replica.state is ReplicaState.ONLINE \
                and self._replica_known_drifting(rid):
            self._quarantine_replica(rid, reason=f"stale-read-b{block_id}")

    def _replica_known_drifting(self, rid: int) -> bool:
        """是否为已进入恢复流程却仍漂移的副本 (区别于普通在线落后)。"""
        replica = self.replicas[rid]
        return bool(
            replica.bad_blocks
            or replica.corruption_pending
            or replica.blocked_ranges
        )

    # ============================================================ 检测/隔离
    def on_scrub_finding(self, rid: int, block_id: int, reason: str) -> None:
        self._on_corruption_found(rid, block_id, reason)

    def _on_corruption_found(self, rid: int, block_id: int, reason: str) -> None:
        self.sim.trace_detect(self.now, rid, block_id)
        if self.sim.fault_kind(rid, block_id) == "phantom_ack":
            self.metrics.phantom_acks += 1
        replica = self.replicas[rid]

        if self.policy is RepairPolicy.WHOLE_DISK:
            if replica.state is ReplicaState.ONLINE:
                self._quarantine_replica(rid, reason=reason)
            # 已隔离则修复泵自会覆盖该块
            return

        # RANGE: 只封锁坏块所在范围
        if not replica.is_blocked(block_id):
            lo, hi = replica.block_extent(block_id)
            self.sim.trace_isolate(
                self.now, rid, f"range[{lo},{hi})"
            )
            for bid in range(lo, min(hi, replica.n_blocks)):
                if self.journal.anchor(bid) is not None:
                    self._enqueue_repair(rid, bid, reason=f"scrub:{reason}")

    def _quarantine_replica(self, rid: int, reason: str) -> None:
        replica = self.replicas[rid]
        replica.quarantine()
        self.sim.trace_isolate(self.now, rid, "whole_disk")
        # 整盘隔离的回归代价: 对全盘 *每个已提交块* 强制重新校验并再同步,
        # 即使该块字节本来正确也要走一遍校验传输 (verify-and-resync)。
        # force 绕过去重/退避, 保证全量覆盖; 这是与 RANGE 增量修复的核心区别。
        for bid in range(replica.n_blocks):
            if self.journal.anchor(bid) is not None:
                self.repair_inflight.discard((rid, bid))
                self._stale_backoff.pop((rid, bid), None)
                self._enqueue_repair(
                    rid, bid, reason=f"quarantine:{reason}",
                    force=True, verify=True,
                )
        self._ensure_pump(rid)

    # ============================================================ 修复
    def _enqueue_repair(self, rid: int, block_id: int, reason: str,
                        force: bool = False, verify: bool = False) -> bool:
        """登记一个修复需求。不在这里拷贝快照: 快照在泵 *派发时刻*
        才按最新锚点取, 避免等待期间块被新提交覆盖而立刻陈旧。

        force=True 时绕过退避抑制 (对账周期用, 保证最终收敛);
        verify=True 表示整盘回归的强制校验型任务, 即使已对齐也重传。
        """
        key = (rid, block_id)
        if key in self.repair_inflight:
            return False
        if not force and key in self._stale_backoff:
            # 热点块正在被持续覆盖: 本泵周期内退避, 交对账期重试
            return False
        if self.journal.anchor(block_id) is None:
            return False
        attempts = self._stale_backoff.pop(key, 0) if force else 0
        self.repair_queue[rid].append(
            RepairTask(
                rid=rid,
                block_id=block_id,
                reason=reason,
                enqueued_at=self.now,
                attempts=attempts,
                verify=verify,
            )
        )
        self.repair_inflight.add(key)
        self.metrics.repairs_issued += 1
        self._ensure_pump(rid)
        return True

    def _ensure_pump(self, rid: int) -> None:
        if rid not in self._pump_running:
            self._pump_running.add(rid)
            self._schedule(
                self.cfg.repair_pump_period, ev.EVENT_REPAIR_PUMP, rid
            )

    def on_repair_pump(self, rid: int) -> None:
        queue = self.repair_queue.get(rid)
        if queue is None:
            self._pump_running.discard(rid)
            return
        if not queue:
            # 队列排空: 若副本仍需修复 (对账会再入队), 保留低速泵;
            # 否则停泵, 由对账/新发现重新拉起
            if self._replica_needs_work(rid):
                self._schedule(
                    self.cfg.repair_pump_period, ev.EVENT_REPAIR_PUMP, rid
                )
            else:
                self._pump_running.discard(rid)
            return

        task = queue.pop(0)
        rid = task.rid
        bid = task.block_id
        # 派发前复检: 副本可能已被后续正常写/对账追平。
        # 普通修复此时可跳过; 整盘回归的 verify 任务即使一致也必须重传。
        if not task.verify and not self._replica_block_still_behind(rid, bid):
            self.repair_inflight.discard((rid, bid))
            self._schedule(
                self.cfg.repair_pump_period, ev.EVENT_REPAIR_PUMP, rid
            )
            return
        # 快照在 *派发时刻* 按最新锚点取, 而非入队时刻
        anchor = self.journal.anchor(bid)
        if anchor is None:
            self.repair_inflight.discard((rid, bid))
            self._schedule(
                self.cfg.repair_pump_period, ev.EVENT_REPAIR_PUMP, rid
            )
            return
        snapshot = self.journal.value_for_version(bid, anchor.version)
        if snapshot is None:
            self.repair_inflight.discard((rid, bid))
            self._schedule(
                self.cfg.repair_pump_period, ev.EVENT_REPAIR_PUMP, rid
            )
            return
        value, digest = snapshot
        # 修复写进入 *同一个* 全局日志与同一条副本顺序 apply 队列
        entry = self.journal.append(
            EntryKind.REPAIR_WRITE,
            block_id=bid,
            version=anchor.version,
            value=value,
            digest=digest,
            target_replica=rid,            origin=f"repair:r{rid}-b{bid}:{task.reason}",
        )
        if task.verify:
            self._verify_seqs.add(entry.seq)
        # 修复传输在目标副本侧按带宽严格串行, 取回传输完成的绝对时刻
        finish_at = self.sim.schedule_repair_transfer(
            rid, len(value), (entry.seq, rid)
        )
        # 泵下一拍对齐到传输完成时刻 (而非固定周期), 保证修复块串行
        # 占用副本接收带宽, 恢复窗口随块数线性累加
        self._schedule(
            max(0.0, finish_at - self.now),
            ev.EVENT_REPAIR_PUMP, rid,
        )

    def _on_repair_result(self, rid: int, entry: JournalEntry,
                          status: ApplyStatus, detail: str) -> None:
        bid = entry.block_id
        is_verify = entry.seq in self._verify_seqs
        if status in (ApplyStatus.APPLIED, ApplyStatus.DUPLICATE):
            self.repair_inflight.discard((rid, bid))
            self._verify_seqs.discard(entry.seq)
            if is_verify:
                # 整盘回归的强制校验工作量, 无论是否实际改写都计入
                self.metrics.verify_blocks += 1
                self.metrics.verify_bytes += len(entry.value)
            if status is ApplyStatus.APPLIED:
                self.metrics.repairs_applied += 1
                self.metrics.blocks_repaired += 1
                self.metrics.bytes_repaired += len(entry.value)
            self._after_repair_step(rid, bid)
            return
        if status is ApplyStatus.STALE_REPAIR:
            # 追赶副本的块值在修复前已被新提交覆盖: 旧快照拒绝落地。
            # 不做点对点重试 —— 热点块在写入平息前重试多少次都会再被覆盖,
            # 只产生噪声。块保留在退避集合中, 由周期性对账在写入间隙
            # 统一按最新锚点重投 (force), 因此陈旧次数 = 真实覆盖次数,
            # 有界且可解释, 同时保证最终收敛。
            self.repair_inflight.discard((rid, bid))
            self._verify_seqs.discard(entry.seq)
            self.metrics.stale_repairs += 1
            if self._replica_block_still_behind(rid, bid):
                self._stale_backoff[(rid, bid)] = (
                    self._stale_backoff.get((rid, bid), 0) + 1
                )
            return
        if status is ApplyStatus.CORRUPTION_DETECTED:
            self.repair_inflight.discard((rid, bid))
            self._verify_seqs.discard(entry.seq)
            self._enqueue_repair(rid, bid, reason="repair-corruption-retry")
            return
        # DOWN / QUARANTINED 拒绝: 等状态恢复后对账兜底
        self.repair_inflight.discard((rid, bid))
        self._verify_seqs.discard(entry.seq)

    def _after_repair_step(self, rid: int, block_id: int) -> None:
        replica = self.replicas[rid]
        # RANGE: 整个封锁范围都对齐后解封
        if (replica.state is ReplicaState.ONLINE
                and replica.is_blocked(block_id)):
            lo, hi = extent_for(block_id, replica.extent_size)
            if self._extent_clean(rid, lo, hi):
                replica.release_extent(lo, hi)
                self.sim.trace_recovery(self.now, rid)
        # WHOLE: 全量对齐后解除隔离
        if replica.state is ReplicaState.QUARANTINED:
            if self._replica_fully_aligned(rid):
                replica.unquarantine()
                self.sim.trace_recovery(self.now, rid)

    def _block_aligned(self, replica: Replica, bid: int) -> bool:
        """块是否与锚点完全对齐: 版本、声明散列、复算字节散列三者一致。"""
        anchor = self.journal.anchor(bid)
        record = replica.blocks.get(bid)
        if anchor is None:
            return record is None
        if record is None:
            return False
        if record.version != anchor.version or record.digest != anchor.digest:
            return False
        return record.recompute_digest(bid) == anchor.digest

    def _extent_clean(self, rid: int, lo: int, hi: int) -> bool:
        replica = self.replicas[rid]
        for bid in range(lo, min(hi, replica.n_blocks)):
            if self.journal.anchor(bid) is None:
                continue
            if not self._block_aligned(replica, bid):
                return False
        return True

    # ============================================================ 对账/回归
    def on_disk_down(self, rid: int) -> None:
        self.replicas[rid].inject_down()

    def on_disk_up(self, rid: int) -> None:
        replica = self.replicas[rid]
        replica.bring_up()
        if self.policy is RepairPolicy.WHOLE_DISK:
            # 旧副本回归: 先隔离整盘, 全量对齐后才允许服务
            # (_quarantine_replica 内部已登记隔离 trace)
            self._quarantine_replica(rid, reason="disk-return-stale")
        else:
            # RANGE: 直接回群, 版本落后由读校验挡下, 对账异步追平
            self.sim.trace_isolate(self.now, rid, "range:none(rejoin)")
            self._awaiting_recovery.add(rid)
        self._ensure_pump(rid)

    def on_reconcile(self) -> None:
        """周期性对账: 兜住丢消息、掉队块与未提交领先写。"""
        # 先重试此前因多数派不可达而悬空的客户端写: 一旦有足够
        # ONLINE 副本, 重新扇出, 达成多数后正常提交并推进锚点。
        # 按 (块, 版本) 升序处理, 保证同块锚点沿版本号单调前进,
        # 中间版本不会因处理顺序倒置而被误判为陈旧提交。
        pending = sorted(
            self._uncommitted_writes.values(),
            key=lambda w: (w.entry.block_id, w.entry.version),
        )
        for inflight in pending:
            seq = inflight.entry.seq
            online = [
                r for r in self.replicas
                if r.state is ReplicaState.ONLINE and not r.is_blocked(
                    inflight.entry.block_id
                )
            ]
            if len(online) >= self.quorum:
                self._uncommitted_writes.pop(seq, None)
                inflight.acks = {
                    r.rid for r in online
                    if r.latest_version(inflight.entry.block_id)
                    >= inflight.entry.version
                }
                self.inflight_writes[seq] = inflight
                if len(inflight.acks) >= self.quorum:
                    self._commit_write(inflight)
                else:
                    self._fanout_write(inflight)
                    inflight.deadline_event = self._schedule(
                        self.cfg.write_timeout,
                        ev.EVENT_WRITE_TIMEOUT, seq,
                    )

        # 先清理已被正常写追平的陈旧退避标记 (热点块写入平息后自愈)
        for key in list(self._stale_backoff.keys()):
            rid, bid = key
            if not self._replica_block_still_behind(rid, bid):
                self._stale_backoff.pop(key, None)

        for replica in self.replicas:
            if replica.state is ReplicaState.DOWN:
                continue
            for bid in range(replica.n_blocks):
                anchor = self.journal.anchor(bid)
                if anchor is None:
                    continue
                record = replica.blocks.get(bid)
                in_recovery = (
                    replica.state is ReplicaState.QUARANTINED
                    or replica.is_blocked(bid)
                )
                # 静默腐坏的检测权属于异步 scrub/读:
                #  - 仍 ONLINE 且未封锁: 对账不抢, 留给 scrub 发现;
                #  - 已隔离/封锁: 检测流程已走完, 坏块确认, 必须强制修。
                if (record is not None and record.silent_corrupt
                        and not in_recovery):
                    continue
                if self._block_aligned(replica, bid):
                    continue
                if replica.state is ReplicaState.QUARANTINED:
                    self._enqueue_repair(
                        replica.rid, bid, reason="reconcile-quarantine",
                        force=True, verify=True,
                    )
                elif replica.state is ReplicaState.ONLINE:
                    if replica.is_blocked(bid):
                        self._enqueue_repair(
                            replica.rid, bid, reason="reconcile-blocked",
                            force=True,
                        )
                    else:
                        # ONLINE 副本版本落后是异步复制常态, 只修复 *不* 隔离。
                        # 整盘隔离仅由确凿腐坏 (scrub/读散列不符) 触发,
                        # 否则一次普通滞后就会把健康副本隔离、瓦解多数派。
                        self._enqueue_repair(
                            replica.rid, bid, reason="reconcile-stale",
                            force=True,
                        )

        # RANGE 回归副本追平: 登记恢复窗口闭合
        for rid in list(self._awaiting_recovery):
            if self.replica_healthy(rid):
                self._awaiting_recovery.discard(rid)
                self.sim.trace_recovery(self.now, rid)

    # ------------------------------------------------------------ 健康判定
    def _replica_block_still_behind(self, rid: int, block_id: int) -> bool:
        replica = self.replicas[rid]
        anchor = self.journal.anchor(block_id)
        if anchor is None:
            return False
        record = replica.blocks.get(block_id)
        if record is None:
            return True
        if record.version != anchor.version or record.digest != anchor.digest:
            return True
        # 版本与声明散列一致仍可能是静默腐坏: 必须复算实际字节散列
        if record.recompute_digest(block_id) != anchor.digest:
            return True
        return False

    def _replica_fully_aligned(self, rid: int) -> bool:
        replica = self.replicas[rid]
        for bid in range(replica.n_blocks):
            if not self._block_aligned(replica, bid):
                return False
        return not replica.bad_blocks and not replica.corruption_pending

    def _replica_needs_work(self, rid: int) -> bool:
        replica = self.replicas[rid]
        if replica.state is ReplicaState.DOWN:
            return False
        # 还有排队/在途/退避中的修复任务, 泵不能停
        if self.repair_queue[rid] or any(
            k[0] == rid for k in self.repair_inflight
        ) or any(k[0] == rid for k in self._stale_backoff):
            return True
        if replica.state is ReplicaState.QUARANTINED:
            return not self._replica_fully_aligned(rid)
        if replica.blocked_ranges or replica.bad_blocks \
                or replica.corruption_pending:
            return True
        # 抽查前若干锚点块控制成本
        for bid in range(replica.n_blocks):
            if self._replica_block_still_behind(rid, bid):
                return True
        return False

    def replica_healthy(self, rid: int) -> bool:
        """恢复完成判据: ONLINE、无封锁/坏块、全部锚点块对齐。"""
        replica = self.replicas[rid]
        if replica.state is not ReplicaState.ONLINE:
            return False
        if replica.blocked_ranges or replica.bad_blocks \
                or replica.corruption_pending:
            return False
        return self._replica_fully_aligned(rid)

    def cluster_healthy(self) -> bool:
        return all(self.replica_healthy(r.rid) for r in self.replicas)
