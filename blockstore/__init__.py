"""三副本块存储模拟器。

模块:
- hashing: 版本绑定散列
- journal: 全局顺序日志 (正常写与修复写共用同一套定序机制)
- replica: 副本状态机 / 顺序 apply / 异步 scrub
- coordinator: 多数派提交、读校验、修复策略
- simulation: 确定性离散事件运行时
- metrics / report: 度量与报告
"""

from .hashing import version_bound_digest
from .journal import Journal, JournalEntry, EntryKind
from .replica import Replica, ReplicaState, ApplyStatus, ReadStatus, BlockRecord
from .coordinator import Coordinator, RepairPolicy
from .simulation import Simulation, SimConfig
from .metrics import Metrics

__all__ = [
    "version_bound_digest",
    "Journal",
    "JournalEntry",
    "EntryKind",
    "Replica",
    "ReplicaState",
    "ApplyStatus",
    "ReadStatus",
    "BlockRecord",
    "Coordinator",
    "RepairPolicy",
    "Simulation",
    "SimConfig",
    "Metrics",
]
