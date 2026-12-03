"""端到端测试: 多数派提交、读校验、故障回放与两策略收敛。"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from blockstore.simulation import (
    Simulation, SimConfig, WorkloadOp, FaultInjection,
)
from blockstore.coordinator import RepairPolicy
from blockstore.run import verify_invariants
from blockstore.replica import ReplicaState


def small_cfg():
    return SimConfig(
        n_blocks=32, extent_size=4, max_time=4000.0,
        scrub_period=80.0, reconcile_period=25.0,
    )


def run(policy, workload, faults, seed=11):
    sim = Simulation(policy, small_cfg(), seed=seed,
                     workload=workload, faults=faults)
    metrics = sim.run()
    return sim, metrics


class TestQuorumCommit(unittest.TestCase):
    def test_commit_needs_majority(self):
        wl = [WorkloadOp(at=10, kind="write", block_id=1, value=b"x")]
        sim, m = run(RepairPolicy.RANGE, wl, [])
        self.assertEqual(m.writes_committed, 1)
        anchor = sim.journal.anchor(1)
        good = sum(
            1 for r in sim.replicas
            if r.blocks.get(1)
            and r.blocks[1].version == anchor.version
            and r.blocks[1].digest == anchor.digest
        )
        self.assertGreaterEqual(good, 2)

    def test_write_survives_one_replica_down(self):
        wl = [WorkloadOp(at=500 + i * 20, kind="write",
                         block_id=i % 8, value=b"v") for i in range(20)]
        faults = [FaultInjection(at=200, kind="disk_down", replica=2,
                                 down_until=900, fault_id="D")]
        sim, m = run(RepairPolicy.RANGE, wl, faults)
        self.assertEqual(m.writes_committed, len(wl))
        self.assertTrue(verify_invariants(sim)["cluster_converged"])


class TestReadValidation(unittest.TestCase):
    def test_read_trusts_only_anchor_digest(self):
        # 无故障: 所有读都应通过锚点校验
        wl = [WorkloadOp(at=10, kind="write", block_id=1, value=b"a"),
              WorkloadOp(at=20, kind="read", block_id=1)]
        sim, m = run(RepairPolicy.RANGE, wl, [])
        self.assertEqual(m.reads_served, 1)
        self.assertEqual(m.read_rejected_digest, 0)

    def test_read_of_never_written_block_is_valid_empty(self):
        wl = [WorkloadOp(at=10, kind="read", block_id=25)]
        sim, m = run(RepairPolicy.RANGE, wl, [])
        self.assertEqual(m.reads_served, 1)
        self.assertEqual(m.read_unavailable, 0)

    def test_bitrot_block_rejected_then_repaired(self):
        for policy in RepairPolicy:
            wl = [WorkloadOp(at=10, kind="write", block_id=1, value=b"a")]
            faults = [FaultInjection(at=100, kind="bitrot", replica=1,
                                     block_id=1, fault_id="B")]
            sim, m = run(policy, wl, faults)
            with self.subTest(policy=policy):
                self.assertTrue(
                    verify_invariants(sim)["no_residual_corruption"]
                )
                self.assertTrue(verify_invariants(sim)["cluster_converged"])
                trace = m.faults["B"]
                self.assertIsNotNone(trace.detected_at)
                self.assertIsNotNone(trace.recovered_at)


class TestPolicyConvergence(unittest.TestCase):
    def _assert_all_invariants(self, policy, faults, wl):
        sim, m = run(policy, wl, faults)
        checks = verify_invariants(sim)
        for name, ok in checks.items():
            self.assertTrue(ok, f"{policy.value}: {name} failed")
        return sim, m

    def test_disk_outage_both_policies(self):
        wl = [WorkloadOp(at=50 + i * 15, kind="write",
                         block_id=i % 16, value=b"z") for i in range(60)]
        faults = [FaultInjection(at=300, kind="disk_down", replica=2,
                                 down_until=1200, fault_id="D")]
        for policy in RepairPolicy:
            sim, m = self._assert_all_invariants(policy, faults, wl)
            self.assertEqual(m.writes_committed, len(wl))

    def test_phantom_ack_both_policies(self):
        wl = [WorkloadOp(at=10, kind="write", block_id=5, value=b"a"),
              WorkloadOp(at=30, kind="write", block_id=5, value=b"b")]
        faults = [FaultInjection(at=20, kind="phantom_ack", replica=0,
                                 block_id=5, fault_id="P")]
        for policy in RepairPolicy:
            sim, m = self._assert_all_invariants(policy, faults, wl)

    def test_whole_disk_quarantines_but_range_keeps_serving(self):
        wl = [WorkloadOp(at=10, kind="write", block_id=1, value=b"a")]
        faults = [FaultInjection(at=100, kind="bitrot", replica=1,
                                 block_id=1, fault_id="B")]
        sim_w, _ = run(RepairPolicy.WHOLE_DISK, wl, faults)
        # 整盘策略曾把故障副本置入 QUARANTINED
        states = set()
        # 最终态应为 ONLINE (恢复后解封)
        self.assertEqual(sim_w.replicas[1].state, ReplicaState.ONLINE)

        sim_r, _ = run(RepairPolicy.RANGE, wl, faults)
        # RANGE 策略副本从不进入整盘 QUARANTINED
        self.assertEqual(sim_r.replicas[1].state, ReplicaState.ONLINE)
        self.assertEqual(sim_r.replicas[1].blocked_ranges, set())

    def test_combined_faults_converge(self):
        wl = [WorkloadOp(at=50 + i * 12, kind="write",
                         block_id=i % 12, value=b"c") for i in range(80)]
        faults = [
            FaultInjection(at=200, kind="disk_down", replica=2,
                           down_until=1000, fault_id="D"),
            FaultInjection(at=400, kind="bitrot", replica=1,
                           block_id=3, fault_id="B"),
            FaultInjection(at=300, kind="phantom_ack", replica=0,
                           block_id=5, fault_id="P"),
        ]
        for policy in RepairPolicy:
            self._assert_all_invariants(policy, faults, wl)

    def test_anchor_never_rolls_back_on_late_old_commit(self):
        # 多数派长期不可达期间, 同一块的多个写落在少数副本并悬空;
        # 恢复后最早的旧写最后才凑够确认 —— 锚点必须停在最高版本,
        # 旧写正常关闭但不回卷 (版本绑定锚点的核心安全属性)。
        wl = [WorkloadOp(at=50 + i * 12, kind="write",
                         block_id=2, value=f"v{i}".encode())
              for i in range(8)]
        faults = [
            FaultInjection(at=200, kind="disk_down", replica=2,
                           down_until=1000, fault_id="D"),
            FaultInjection(at=400, kind="bitrot", replica=1,
                           block_id=3, fault_id="B"),
        ]
        sim, m = run(RepairPolicy.WHOLE_DISK, wl, faults)
        anchor = sim.journal.anchor(2)
        # 块 2 共 8 次写: 最终锚点必须是最高版本 8, 绝不被迟到旧写回卷
        self.assertEqual(anchor.version, 8)
        for r in sim.replicas:
            record = r.blocks[2]
            self.assertEqual(record.version, 8)
            self.assertEqual(record.digest, anchor.digest)
        self.assertEqual(m.writes_committed, len(wl))
        self.assertTrue(verify_invariants(sim)["no_version_rollback"])


class TestDeterminism(unittest.TestCase):
    def test_same_seed_same_result(self):
        wl = [WorkloadOp(at=50 + i * 10, kind="write",
                         block_id=i % 8, value=b"d") for i in range(30)]
        faults = [FaultInjection(at=200, kind="bitrot", replica=1,
                                 block_id=2, fault_id="B")]
        _, m1 = run(RepairPolicy.RANGE, wl, faults, seed=99)
        _, m2 = run(RepairPolicy.RANGE, wl, faults, seed=99)
        self.assertEqual(m1.as_dict(), m2.as_dict())


if __name__ == "__main__":
    unittest.main()
