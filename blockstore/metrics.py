"""模拟器度量。

核心量:
- recovery_window: 恢复窗口 = 故障注入 -> 全部副本在锚点上重新收敛
- detection_latency: 坏块检测延迟 (注入 -> 首个副本异步 scrub/读发现)
- isolation_latency: 隔离/封锁动作延迟 (注入 -> 策略动作生效)
- stale_repairs: 修复快照被新提交覆盖的次数 (追赶副本语义的关键观测)
- read_rejected / read_unavailable: 读校验拒绝与无可用副本
- write_latency: 正常写端到端延迟分布
- repairs_issued / bytes_repaired: 修复流量 (两种策略的核心差异)
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class FaultTrace:
    fault_id: str
    kind: str
    replica: int
    block_id: int | None
    injected_at: float
    detected_at: float | None = None
    isolated_at: float | None = None
    isolation_kind: str = ""
    recovered_at: float | None = None

    @property
    def detection_latency(self) -> float | None:
        if self.detected_at is None:
            return None
        return self.detected_at - self.injected_at

    @property
    def isolation_latency(self) -> float | None:
        if self.isolated_at is None:
            return None
        return self.isolated_at - self.injected_at

    @property
    def recovery_window(self) -> float | None:
        if self.recovered_at is None:
            return None
        return self.recovered_at - self.injected_at


@dataclass
class Metrics:
    n_replicas: int = 3
    quorum: int = 2

    writes_submitted: int = 0
    writes_committed: int = 0
    write_timeouts: int = 0
    write_retries: int = 0
    # 凑够确认时锚点已被后续提交超越的旧写: 正常关闭但不推进锚点 (无回卷)
    stale_commits: int = 0
    write_latencies: list[float] = field(default_factory=list)

    reads_submitted: int = 0
    reads_served: int = 0
    read_rejected_digest: int = 0          # 散列/版本不符, 读校验拒绝
    read_unavailable: int = 0
    read_repairs_triggered: int = 0

    # apply 结果计数
    apply_status: dict[str, int] = field(default_factory=dict)
    late_acks_ignored: int = 0             # 错误副本的延迟确认 (陈旧 ACK)
    duplicate_acks: int = 0
    phantom_acks: int = 0

    repairs_issued: int = 0
    repairs_applied: int = 0
    stale_repairs: int = 0
    blocks_repaired: int = 0
    bytes_repaired: int = 0
    # 整盘回归的强制校验型工作量 (块本来一致, 但仍重传校验)
    verify_blocks: int = 0
    verify_bytes: int = 0

    faults: dict[str, FaultTrace] = field(default_factory=dict)
    # 收敛采样: (time, 落后副本数, 坏块总数, 封锁块数, 隔离盘数)
    convergence_samples: list[tuple[float, int, int, int, int]] = field(
        default_factory=list
    )
    degraded_windows: list[tuple[float, float]] = field(default_factory=list)
    convergence_time: float | None = None   # 首次全局收敛时刻

    def record_apply(self, status: str) -> None:
        self.apply_status[status] = self.apply_status.get(status, 0) + 1

    def latency_summary(self) -> dict[str, float]:
        if not self.write_latencies:
            return {"min": 0.0, "p50": 0.0, "p95": 0.0, "max": 0.0, "mean": 0.0}
        xs = sorted(self.write_latencies)

        def pct(p: float) -> float:
            return xs[min(len(xs) - 1, int(p * len(xs)))]

        return {
            "min": xs[0],
            "p50": pct(0.50),
            "p95": pct(0.95),
            "max": xs[-1],
            "mean": sum(xs) / len(xs),
        }

    def as_dict(self) -> dict:
        return {
            "writes": {
                "submitted": self.writes_submitted,
                "committed": self.writes_committed,
                "timeouts": self.write_timeouts,
                "retries": self.write_retries,
                "stale_commits": self.stale_commits,
                "latency": self.latency_summary(),
            },
            "reads": {
                "submitted": self.reads_submitted,
                "served": self.reads_served,
                "rejected_digest": self.read_rejected_digest,
                "unavailable": self.read_unavailable,
                "repairs_triggered": self.read_repairs_triggered,
            },
            "applies": dict(self.apply_status),
            "acks": {
                "late_ignored": self.late_acks_ignored,
                "duplicate": self.duplicate_acks,
                "phantom": self.phantom_acks,
            },
            "repairs": {
                "issued": self.repairs_issued,
                "applied": self.repairs_applied,
                "stale": self.stale_repairs,
                "blocks": self.blocks_repaired,
                "bytes": self.bytes_repaired,
                "verify_blocks": self.verify_blocks,
                "verify_bytes": self.verify_bytes,
            },
            "faults": {
                fid: {
                    "kind": t.kind,
                    "replica": t.replica,
                    "block_id": t.block_id,
                    "injected_at": t.injected_at,
                    "detected_at": t.detected_at,
                    "isolated_at": t.isolated_at,
                    "isolation_kind": t.isolation_kind,
                    "recovered_at": t.recovered_at,
                    "detection_latency": t.detection_latency,
                    "isolation_latency": t.isolation_latency,
                    "recovery_window": t.recovery_window,
                }
                for fid, t in self.faults.items()
            },
            "convergence_time": self.convergence_time,
            "degraded_duration": sum(
                b - a for a, b in self.degraded_windows
            ),
        }
