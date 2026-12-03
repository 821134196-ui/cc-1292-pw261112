"""全局顺序日志。

所有改变块值的操作 —— 客户端正常写 (CLIENT_WRITE) 与副本修复写
(REPAIR_WRITE) —— 都进入 *同一个* append-only 日志, 由同一个 seq
定序器分配全局序号。这保证修复写与正常写共享同一套顺序机制,
不存在旁路通道, 也使"陈旧修复到达时块已被新提交覆盖"可被精确判定。

日志同时维护每个块的可信锚点: 只有拿到多数派确认的 CLIENT_WRITE
才会推进锚点 (block_id -> (version, digest, seq))。读路径只信锚点
上绑定版本的散列, 任何副本自报的版本/散列都不直接采信。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from .hashing import version_bound_digest


class EntryKind(Enum):
    CLIENT_WRITE = "CLIENT_WRITE"
    REPAIR_WRITE = "REPAIR_WRITE"


@dataclass(frozen=True)
class JournalEntry:
    """日志条目: 正常写与修复写的统一载体。"""

    seq: int
    kind: EntryKind
    block_id: int
    version: int
    value: bytes
    digest: str
    # 修复写专用: 目标副本; 正常写为 None (扇出全部可用副本)
    target_replica: int | None = None
    # 发起方标签, 便于回放归因 (客户端写 id / repair:<rep>@<extent>)
    origin: str = ""

    def is_repair(self) -> bool:
        return self.kind is EntryKind.REPAIR_WRITE


@dataclass
class BlockAnchor:
    """块的可信锚点: 仅由多数派提交推进。"""

    block_id: int
    version: int
    digest: str
    commit_seq: int


class Journal:
    def __init__(self) -> None:
        self._entries: list[JournalEntry] = []
        self._next_seq: int = 1
        self._anchors: dict[int, BlockAnchor] = {}
        # 块 -> 该块历史上出现过的全部 (version, digest), 供诊断使用
        self._block_history: dict[int, list[tuple[int, str]]] = {}
        # 每块的单调版本计数器: 在 *定序时* 分配, 不依赖提交状态。
        # 并发写同一块也能拿到互不相同的版本, 不会因撞版本而互相 STALE。
        self._block_next_version: dict[int, int] = {}

    # ------------------------------------------------------------------ 定序
    def next_version_for(self, block_id: int) -> int:
        """定序时分配该块的下一个单调版本号。"""
        version = self._block_next_version.get(block_id, 0) + 1
        self._block_next_version[block_id] = version
        return version
    def append(
        self,
        kind: EntryKind,
        block_id: int,
        version: int,
        value: bytes,
        digest: str | None = None,
        target_replica: int | None = None,
        origin: str = "",
    ) -> JournalEntry:
        """追加一条目并分配全局序号。修复写同样走这里, 无旁路。"""
        if digest is None:
            digest = version_bound_digest(block_id, version, value)
        entry = JournalEntry(
            seq=self._next_seq,
            kind=kind,
            block_id=block_id,
            version=version,
            value=value,
            digest=digest,
            target_replica=target_replica,
            origin=origin,
        )
        self._next_seq += 1
        self._entries.append(entry)
        self._block_history.setdefault(block_id, []).append((version, digest))
        return entry

    def get(self, seq: int) -> JournalEntry | None:
        if 1 <= seq <= len(self._entries):
            return self._entries[seq - 1]
        return None

    def all_entries(self) -> list[JournalEntry]:
        return list(self._entries)

    def peek_next_seq(self) -> int:
        """预览下一个全局序号 (提交时刻登记用, 不产生条目)。"""
        return self._next_seq

    def __len__(self) -> int:
        return len(self._entries)

    # ------------------------------------------------------------------ 锚点
    def commit_client_write(self, entry: JournalEntry) -> BlockAnchor:
        """多数派达成后推进锚点。仅 CLIENT_WRITE 可推进。

        锚点 *只进不退*: 一条在多数派不可达期间悬空、恢复后才迟到凑够
        确认的旧写, 其版本可能已被后续提交超越。旧值绝不能回卷锚点 —
        与副本侧对旧写返回 STALE 形成对称保护。此时保留当前 (更高) 锚点。
        """
        assert entry.kind is EntryKind.CLIENT_WRITE
        current = self._anchors.get(entry.block_id)
        if current is not None and entry.version < current.version:
            return current
        anchor = BlockAnchor(
            block_id=entry.block_id,
            version=entry.version,
            digest=entry.digest,
            commit_seq=entry.seq,
        )
        self._anchors[entry.block_id] = anchor
        return anchor

    def anchor(self, block_id: int) -> BlockAnchor | None:
        return self._anchors.get(block_id)

    def latest_version(self, block_id: int) -> int:
        anchor = self._anchors.get(block_id)
        return anchor.version if anchor else 0

    def verify_against_anchor(self, block_id: int, version: int, digest: str) -> bool:
        """读校验: 只信锚点上 *绑定版本* 的散列。

        - 块从未提交: 只接受 version == 0
        - 副本版本落后: 直接判负 (旧值不允许冒充)
        - 版本匹配但散列不符: 字节腐坏, 判负
        """
        anchor = self._anchors.get(block_id)
        if anchor is None:
            return version == 0 and digest == ""
        return version == anchor.version and digest == anchor.digest

    def history(self, block_id: int) -> list[tuple[int, str]]:
        return list(self._block_history.get(block_id, ()))

    def value_for_version(
        self, block_id: int, version: int
    ) -> tuple[bytes, str] | None:
        """按 (块, 版本) 取回已日志化的值与绑定散列 (修复快照来源)。"""
        for entry in reversed(self._entries):
            if entry.block_id == block_id and entry.version == version:
                return entry.value, entry.digest
        return None
