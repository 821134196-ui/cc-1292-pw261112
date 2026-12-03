"""文本报告: 策略对照表、故障恢复窗口分解、ASCII 时间线。"""

from __future__ import annotations

from .metrics import Metrics


def _fmt(x, width: int = 12) -> str:
    if x is None:
        return "-".rjust(width)
    if isinstance(x, float):
        return f"{x:,.1f}".rjust(width)
    return str(x).rjust(width)


def policy_comparison_table(results: dict[str, Metrics]) -> str:
    """两种修复策略并排对照。"""
    headers = [
        "指标",
        "整盘隔离 WHOLE_DISK",
        "仅封锁坏范围 RANGE",
    ]
    lines = ["", "=" * 62, f"{headers[0]:<28}{headers[1]:>17}{headers[2]:>17}",
             "=" * 62]

    def row(label: str, key_path: tuple) -> None:
        vals = []
        for m in results.values():
            d = m.as_dict()
            for key in key_path:
                d = d[key]
            vals.append(d)
        lines.append(f"{label:<28}" + "".join(_fmt(v, 17) for v in vals))

    row("写提交数", ("writes", "committed"))
    row("写超时", ("writes", "timeouts"))
    row("写重试", ("writes", "retries"))
    row("写延迟 p50", ("writes", "latency", "p50"))
    row("写延迟 p95", ("writes", "latency", "p95"))
    row("读服务成功", ("reads", "served"))
    row("读校验拒绝(版本/散列)", ("reads", "rejected_digest"))
    row("读不可用", ("reads", "unavailable"))
    row("读触发修复", ("reads", "repairs_triggered"))
    row("修复任务下发", ("repairs", "issued"))
    row("修复落地块数", ("repairs", "blocks"))
    row("修复传输字节", ("repairs", "bytes"))
    row("整盘强制校验块数", ("repairs", "verify_blocks"))
    row("整盘强制校验字节", ("repairs", "verify_bytes"))
    row("陈旧修复重排", ("repairs", "stale"))
    row("迟到 ACK 忽略", ("acks", "late_ignored"))
    row("重复 ACK", ("acks", "duplicate"))
    row("幻影 ACK", ("acks", "phantom"))
    row("降级持续时长", ("degraded_duration",))
    row("首次全局收敛时刻", ("convergence_time",))
    lines.append("=" * 62)
    return "\n".join(lines)


def fault_window_table(results: dict[str, Metrics]) -> str:
    """逐故障的 检测 -> 隔离 -> 恢复 窗口分解。"""
    lines = ["", "恢复窗口分解 (虚拟时间单位)", "-" * 78]
    header = (
        f"{'策略':<11}{'故障':<16}{'检测延迟':>12}{'隔离延迟':>12}"
        f"{'恢复窗口':>12}{'隔离方式':>14}"
    )
    lines.append(header)
    lines.append("-" * 78)
    for policy_name, metrics in results.items():
        for trace in metrics.faults.values():
            lines.append(
                f"{policy_name:<11}"
                f"{trace.fault_id:<16}"
                f"{_fmt(trace.detection_latency)}"
                f"{_fmt(trace.isolation_latency)}"
                f"{_fmt(trace.recovery_window)}"
                f"{trace.isolation_kind.rjust(14)}"
            )
    lines.append("-" * 78)
    lines.append(
        "注: disk_outage 的检测延迟指掉盘发生时刻 (外部可见即检测);\n"
        "    bitrot/phantom 的检测延迟 = 注入到异步 scrub/读发现的时间。"
    )
    return "\n".join(lines)


def apply_breakdown_table(results: dict[str, Metrics]) -> str:
    lines = ["", "副本 apply 结果计数", "-" * 58]
    statuses = sorted({
        s for m in results.values() for s in m.apply_status
    })
    lines.append(f"{'状态':<26}" + "".join(
        name.rjust(16) for name in results
    ))
    lines.append("-" * 58)
    for status in statuses:
        lines.append(
            f"{status:<26}"
            + "".join(
                _fmt(m.apply_status.get(status, 0), 16)
                for m in results.values()
            )
        )
    lines.append("-" * 58)
    return "\n".join(lines)


def ascii_timeline(metrics: Metrics, title: str, max_width: int = 64) -> str:
    """收敛采样时间线: L=落后副本 B=坏块 X=封锁/隔离 .=健康。"""
    samples = metrics.convergence_samples
    if not samples:
        return f"\n[{title}] 无采样数据"
    t_end = samples[-1][0] or 1.0
    lines = [f"\n[{title}] 收敛时间线 (每格 ~{t_end / max_width:.0f} 时间单位)"]
    prev_bucket = -1
    row_state = []
    for t, lagging, bad, blocked, quarantined in samples:
        bucket = int(t / t_end * max_width)
        if bucket != prev_bucket:
            if row_state:
                ch = row_state[-1]
                lines.append(ch * max(1, bucket - prev_bucket))
            prev_bucket = bucket
            row_state = []
        if lagging:
            row_state.append("L")
        elif bad:
            row_state.append("B")
        elif blocked or quarantined:
            row_state.append("X")
        else:
            row_state.append(".")
    if row_state:
        lines.append(row_state[-1] * max(1, max_width - prev_bucket))
    lines.append("图例: L=副本掉队  B=坏块未消  X=封锁/隔离中  .=全健康")
    return "\n".join(lines)


def full_report(results: dict[str, Metrics]) -> str:
    parts = [
        "三副本块存储模拟器 —— 修复策略对照报告",
        policy_comparison_table(results),
        fault_window_table(results),
        apply_breakdown_table(results),
    ]
    for name, metrics in results.items():
        parts.append(ascii_timeline(metrics, name))
    return "\n".join(parts)
