"""版本绑定散列与日志定序的单元测试。"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from blockstore.hashing import version_bound_digest, corrupt_bytes
from blockstore.journal import Journal, EntryKind
import random


class TestVersionBoundDigest(unittest.TestCase):
    def test_digest_covers_value(self):
        d1 = version_bound_digest(1, 1, b"abc")
        d2 = version_bound_digest(1, 1, b"abd")
        self.assertNotEqual(d1, d2)

    def test_digest_bound_to_version(self):
        # 同一块、同一字节, 不同版本 -> 散列不同: 旧值无法冒充新版本
        d1 = version_bound_digest(5, 1, b"abc")
        d2 = version_bound_digest(5, 2, b"abc")
        self.assertNotEqual(d1, d2)

    def test_digest_bound_to_block(self):
        d1 = version_bound_digest(1, 1, b"abc")
        d2 = version_bound_digest(2, 1, b"abc")
        self.assertNotEqual(d1, d2)

    def test_corrupt_changes_digest(self):
        value = b"hello-world-block"
        rng = random.Random(7)
        corrupted = corrupt_bytes(rng, value)
        self.assertNotEqual(value, corrupted)
        self.assertEqual(len(value), len(corrupted))
        self.assertNotEqual(
            version_bound_digest(1, 1, value),
            version_bound_digest(1, 1, corrupted),
        )


class TestJournalOrdering(unittest.TestCase):
    def setUp(self):
        self.j = Journal()

    def test_seq_monotonic_shared_by_both_kinds(self):
        e1 = self.j.append(EntryKind.CLIENT_WRITE, 0, 1, b"a")
        e2 = self.j.append(EntryKind.REPAIR_WRITE, 0, 1, b"a",
                           target_replica=2)
        e3 = self.j.append(EntryKind.CLIENT_WRITE, 0, 2, b"b")
        # 正常写与修复写共用同一个全局 seq 定序器
        self.assertEqual([e1.seq, e2.seq, e3.seq], [1, 2, 3])

    def test_version_assigned_at_ordering_time(self):
        # 并发写同一块也能拿到互不相同的单调版本
        vs = [self.j.next_version_for(3) for _ in range(4)]
        self.assertEqual(vs, [1, 2, 3, 4])

    def test_anchor_only_advances_on_commit(self):
        entry = self.j.append(EntryKind.CLIENT_WRITE, 0, 1, b"a")
        self.assertIsNone(self.j.anchor(0))
        self.j.commit_client_write(entry)
        anchor = self.j.anchor(0)
        self.assertEqual(anchor.version, 1)
        self.assertEqual(anchor.digest, entry.digest)

    def test_verify_against_anchor_rejects_old_version(self):
        entry = self.j.append(EntryKind.CLIENT_WRITE, 0, 2, b"new")
        self.j.commit_client_write(entry)
        # 旧版本即使散列自洽也不被信任
        old_digest = version_bound_digest(0, 1, b"old")
        self.assertFalse(self.j.verify_against_anchor(0, 1, old_digest))
        # 正确版本+正确散列才通过
        self.assertTrue(
            self.j.verify_against_anchor(0, 2, entry.digest)
        )
        # 版本对但散列错 (腐坏) 也拒绝
        self.assertFalse(
            self.j.verify_against_anchor(0, 2, "deadbeef")
        )

    def test_uncommitted_block_accepts_only_zero(self):
        self.assertTrue(self.j.verify_against_anchor(9, 0, ""))
        self.assertFalse(self.j.verify_against_anchor(9, 1, "x"))


if __name__ == "__main__":
    unittest.main()
