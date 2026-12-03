"""确定性工作负载与故障场景。

回放三类故障语义 (两种修复策略共用完全相同的输入):
1. disk_outage      掉盘 + 旧副本回归 (隔离窗口内新提交持续覆盖块值)
2. silent_bitrot    静默位腐坏, 依赖副本异步 scrub 检测
3. phantom_ack      错误副本的延迟/幻影确认, 读校验用版本散列拆穿
"""

from __future__ import annotations

import random

from .simulation import SimConfig, WorkloadOp, FaultInjection


def make_value(seed: int, size: int = 4096) -> bytes:
    # 全尺寸块: 让单块修复传输成本真实等于 transfer_delay_base
    return random.Random(seed).randbytes(size)


def build_workload(
    cfg: SimConfig,
    seed: int,
    writes: int = 420,
    reads: int = 360,
    hot_blocks: tuple[int, ...] = (3, 17, 42, 99),
    end_pad: float = 4000.0,
    write_horizon_frac: float = 0.55,
) -> list[WorkloadOp]:
    """混合工作负载。

    - 写集中在前 55% 时间窗 (默认), 使一次掉盘回归时已有大量已提交块
      待追赶, 放大"整盘全量修复"与"局部封锁修复"的数据量差异;
    - 热点块持续被新提交覆盖, 制造"追赶副本的块值在修复前已被覆盖"
      的陈旧修复前提; 读穿插全程。
    """
    rng = random.Random(seed * 7 + 11)
    ops: list[WorkloadOp] = []
    write_horizon = (cfg.max_time - end_pad) * write_horizon_frac
    read_horizon = cfg.max_time - end_pad
    write_times = sorted(
        rng.uniform(0.0, write_horizon) for _ in range(writes)
    )
    read_times = sorted(
        rng.uniform(0.0, read_horizon) for _ in range(reads)
    )

    seq_seed = seed * 1009
    for i, at in enumerate(write_times):
        if rng.random() < 0.55:
            block_id = rng.choice(hot_blocks)       # 热点: 版本快速前进
        else:
            block_id = rng.randrange(cfg.n_blocks)
        ops.append(
            WorkloadOp(
                at=at,
                kind="write",
                block_id=block_id,
                value=make_value(seq_seed + i, cfg.block_size),
                tag=f"w{i}",
            )
        )
    for i, at in enumerate(read_times):
        if rng.random() < 0.6:
            block_id = rng.choice(hot_blocks)
        else:
            block_id = rng.randrange(cfg.n_blocks)
        ops.append(
            WorkloadOp(at=at, kind="read", block_id=block_id, tag=f"r{i}")
        )
    ops.sort(key=lambda o: o.at)
    return ops


# ------------------------------------------------------------ 故障场景
def scenario_disk_outage(
    cfg: SimConfig, replica: int = 2, down_at: float = 4000.0,
    outage: float = 2500.0,
) -> list[FaultInjection]:
    """掉盘 -> 窗口内提交继续 -> 旧副本带着旧值回归。

    故障落在写入高峰之后: 回归时隔离策略必须对齐大量已提交块,
    而 RANGE 只需补实际掉队/腐坏的局部范围。
    """
    return [
        FaultInjection(
            at=down_at,
            kind="disk_down",
            replica=replica,
            down_until=down_at + outage,
            fault_id="F1-disk-outage",
        )
    ]


def scenario_bitrot(
    cfg: SimConfig, replica: int = 1, block_id: int = 17,
    at: float = 1800.0,
) -> list[FaultInjection]:
    """静默位腐坏: 写早已确认, 只有异步 scrub/读能发现。"""
    return [
        FaultInjection(
            at=at, kind="bitrot", replica=replica,
            block_id=block_id, fault_id="F2-bitrot",
        )
    ]


def scenario_phantom_ack(
    cfg: SimConfig, replica: int = 0, block_id: int = 42,
    at: float = 1200.0,
) -> list[FaultInjection]:
    """幻影确认: 副本对下一次该块写入回 ACK, 实际落盘字节腐坏,
    之后还可能迟到重复确认 —— 读校验只信锚点版本散列。"""
    return [
        FaultInjection(
            at=at, kind="phantom_ack", replica=replica,
            block_id=block_id, fault_id="F3-phantom",
        )
    ]


def scenario_combined(cfg: SimConfig) -> list[FaultInjection]:
    """组合回放: 一台掉盘回归 + 另一台静默腐坏 + 第三台幻影确认。"""
    return [
        FaultInjection(
            at=1200.0, kind="disk_down", replica=2,
            down_until=4200.0, fault_id="F1-disk-outage",
        ),
        FaultInjection(
            at=2200.0, kind="bitrot", replica=1,
            block_id=17, fault_id="F2-bitrot",
        ),
        FaultInjection(
            at=1600.0, kind="phantom_ack", replica=0,
            block_id=42, fault_id="F3-phantom",
        ),
    ]


SCENARIOS = {
    "disk_outage": scenario_disk_outage,
    "bitrot": scenario_bitrot,
    "phantom_ack": scenario_phantom_ack,
    "combined": scenario_combined,
}
