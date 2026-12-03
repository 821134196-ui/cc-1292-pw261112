"""副本状态机测试: 顺序 apply、陈旧/修复语义、scrub 检测。"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from blockstore.replica import (
    Replica, ReplicaState, ApplyStatus, ReadStatus,
)
from blockstore.journal import Journal, EntryKind
import random


def make_replica(rid=0, n_blocks=16):
    return Replica(rid, n_blocks, extent_size=4,
                   scrub_period=100.0, scrub_batch=4)


class TestOrderedApply(unittest.TestCase):
    def test_independent_apply_index_no_global_gap(self):
        # 全局日志里穿插单播给其它副本的修复写, 不应在本副本造成空洞
        j = Journal()
        r0 = make_replica(0)
        r1 = make_replica(1)
        cw = j.append(EntryKind.CLIENT_WRITE, 0, 1, b"a")
        repair_r1 = j.append(EntryKind.REPAIR_WRITE, 1, 1, b"x",
                             target_replica=1)
        cw2 = j.append(EntryKind.CLIENT_WRITE, 0, 2, b"b")

        r0.enqueue(cw)
        r0.enqueue(cw2)           # r0 从未收到 repair_r1
        results = r0.try_apply()
        self.assertEqual([r.status for r in results],
                         [ApplyStatus.APPLIED, ApplyStatus.APPLIED])
        self.assertEqual(r0.applied_seq, 2)

    def test_stale_client_write_rejected_no_rollback(self):
        j = Journal()
        r = make_replica()
        e1 = j.append(EntryKind.CLIENT_WRITE, 0, 1, b"v1")
        e2 = j.append(EntryKind.CLIENT_WRITE, 0, 2, b"v2")
        r.enqueue(e2)
        r.try_apply()
        r.enqueue(e1)            # 迟到的旧写
        results = r.try_apply()
        self.assertEqual(results[0].status, ApplyStatus.STALE)
        self.assertEqual(r.blocks[0].version, 2)   # 不回卷

    def test_stale_repair_when_overwritten(self):
        # 追赶副本的块值在修复前已被新提交覆盖
        j = Journal()
        r = make_replica()
        cur = j.append(EntryKind.CLIENT_WRITE, 0, 3, b"current")
        r.enqueue(cur)
        r.try_apply()
        stale = j.append(EntryKind.REPAIR_WRITE, 0, 2, b"old-snapshot",
                         target_replica=0)
        r.enqueue(stale)
        results = r.try_apply()
        self.assertEqual(results[0].status, ApplyStatus.STALE_REPAIR)
        self.assertEqual(r.blocks[0].version, 3)

    def test_repair_overwrites_corrupt_same_version(self):
        j = Journal()
        r = make_replica()
        e = j.append(EntryKind.CLIENT_WRITE, 0, 1, b"good")
        r.enqueue(e)
        r.try_apply()
        r.corrupt_stored_block(0, random.Random(1))
        # 同版本的修复快照纠正腐坏字节
        repair = j.append(EntryKind.REPAIR_WRITE, 0, 1, b"good",
                          target_replica=0)
        r.enqueue(repair)
        results = r.try_apply()
        self.assertEqual(results[0].status, ApplyStatus.APPLIED)
        self.assertFalse(r.blocks[0].silent_corrupt)

    def test_quarantined_rejects_client_write_allows_repair(self):
        j = Journal()
        r = make_replica()
        r.quarantine()
        cw = j.append(EntryKind.CLIENT_WRITE, 0, 1, b"a")
        r.enqueue(cw)
        self.assertEqual(r.try_apply()[0].status,
                         ApplyStatus.REJECTED_QUARANTINED)
        repair = j.append(EntryKind.REPAIR_WRITE, 0, 1, b"a",
                          target_replica=0)
        r.enqueue(repair)
        self.assertEqual(r.try_apply()[0].status, ApplyStatus.APPLIED)

    def test_blocked_range_rejects_client_write(self):
        j = Journal()
        r = make_replica()
        r.block_extent(0)        # 封锁 [0,4)
        cw = j.append(EntryKind.CLIENT_WRITE, 1, 1, b"a")
        r.enqueue(cw)
        self.assertEqual(r.try_apply()[0].status,
                         ApplyStatus.REJECTED_BLOCKED)


class TestScrubAndRead(unittest.TestCase):
    def test_scrub_detects_silent_corruption(self):
        j = Journal()
        r = make_replica()
        e = j.append(EntryKind.CLIENT_WRITE, 0, 1, b"data")
        r.enqueue(e)
        r.try_apply()
        self.assertTrue(r.corrupt_stored_block(0, random.Random(3)))
        # 扫描直到命中块 0
        found = []
        for _ in range(r.n_blocks):
            found.extend(r.scrub_round())
            if found:
                break
        self.assertTrue(any(b == 0 for b, _ in found))
        self.assertIn(0, r.bad_blocks)

    def test_read_reports_bad_digest(self):
        j = Journal()
        r = make_replica()
        e = j.append(EntryKind.CLIENT_WRITE, 0, 1, b"data")
        r.enqueue(e)
        r.try_apply()
        r.corrupt_stored_block(0, random.Random(5))
        status, version, digest, _ = r.read(0)
        self.assertEqual(status, ReadStatus.BAD_DIGEST)

    def test_read_unavailable_when_down_or_blocked(self):
        r = make_replica()
        r.inject_down()
        self.assertEqual(r.read(0)[0], ReadStatus.UNAVAILABLE)
        r.bring_up()
        r.block_extent(0)
        self.assertEqual(r.read(0)[0], ReadStatus.UNAVAILABLE)


if __name__ == "__main__":
    unittest.main()
