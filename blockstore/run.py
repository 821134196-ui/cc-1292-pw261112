"""实验入口: 同一工作负载/故障序列下对照两种修复策略。

用法:
    python -m blockstore.run                 # 全部场景
    python -m blockstore.run combined        # 单场景
    python -m blockstore.run --json out.json # 同时导出机器可读结果
"""

from __future__ import annotations

import argparse
import json
import os

from .coordinator import RepairPolicy
from .report import full_report
from .scenarios import SCENARIOS, build_workload
from .simulation import SimConfig, Simulation

POLICIES = (
    ("whole_disk", RepairPolicy.WHOLE_DISK),
    ("range", RepairPolicy.RANGE),
)


def run_pair(
    scenario_name: str,
    cfg: SimConfig | None = None,
    seed: int = 1292,
) -> dict[str, object]:
    cfg = cfg or SimConfig()
    workload = build_workload(cfg, seed=seed)
    faults = SCENARIOS[scenario_name](cfg)

    results: dict[str, object] = {}
    for label, policy in POLICIES:
        sim = Simulation(
            policy=policy,
            config=cfg,
            seed=seed,
            workload=workload,
            faults=faults,
        )
        metrics = sim.run()
        results[label] = {
            "metrics": metrics,
            "invariants": verify_invariants(sim),
        }
    return results


def verify_invariants(sim: Simulation) -> dict[str, bool]:
    """回放结束后的正确性不变量。"""
    m = sim.metrics
    checks: dict[str, bool] = {}

    # 1. 所有提交写都拿到了多数 APPLIED
    checks["all_writes_committed"] = (
        m.writes_committed == m.writes_submitted
    )
    # 2. 每条已提交块在至少 quorum 个副本上与锚点 (版本, 散列) 一致
    quorum_ok = True
    for bid in range(sim.cfg.n_blocks):
        anchor = sim.journal.anchor(bid)
        if anchor is None:
            continue
        good = 0
        for replica in sim.replicas:
            record = replica.blocks.get(bid)
            if (record is not None and record.version == anchor.version
                    and record.digest == anchor.digest):
                good += 1
        if good < sim.metrics.quorum:
            quorum_ok = False
            break
    checks["anchor_held_by_quorum"] = quorum_ok

    # 3. 不存在任何副本版本高于锚点 (无幽灵写入/旧值回卷)
    no_rollback = True
    for replica in sim.replicas:
        for bid, record in replica.blocks.items():
            if record.version > sim.journal.latest_version(bid):
                no_rollback = False
    checks["no_version_rollback"] = no_rollback

    # 4. 无残留坏块与未处理腐坏
    clean = all(
        not r.bad_blocks and not r.corruption_pending and not r.blocked_ranges
        for r in sim.replicas
    )
    checks["no_residual_corruption"] = clean

    # 5. 全部副本 ONLINE 且与锚点对齐 (最终收敛)
    checks["cluster_converged"] = sim.coord.cluster_healthy()
    return checks


def main() -> None:
    parser = argparse.ArgumentParser(description="三副本块存储模拟器")
    parser.add_argument(
        "scenario", nargs="?", default="all",
        choices=["all", *SCENARIOS.keys()],
    )
    parser.add_argument("--seed", type=int, default=1292)
    parser.add_argument("--json", dest="json_path", default=None)
    args = parser.parse_args()

    names = list(SCENARIOS.keys()) if args.scenario == "all" else [args.scenario]
    export: dict[str, object] = {}

    for name in names:
        cfg = SimConfig()
        pair = run_pair(name, cfg=cfg, seed=args.seed)
        report_input = {
            label: payload["metrics"] for label, payload in pair.items()
        }
        print(f"\n########## 场景: {name} ##########")
        print(full_report(report_input))
        for label, payload in pair.items():
            print(f"\n[{label}] 不变量校验:")
            for check, ok in payload["invariants"].items():
                print(f"  {'PASS' if ok else 'FAIL'}  {check}")
        export[name] = {
            label: {
                "invariants": payload["invariants"],
                "metrics": payload["metrics"].as_dict(),
            }
            for label, payload in pair.items()
        }

    if args.json_path:
        os.makedirs(os.path.dirname(os.path.abspath(args.json_path)),
                    exist_ok=True)
        with open(args.json_path, "w", encoding="utf-8") as fh:
            json.dump(export, fh, ensure_ascii=False, indent=2)
        print(f"\n机器可读结果已写入 {args.json_path}")


if __name__ == "__main__":
    main()
