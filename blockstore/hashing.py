"""版本绑定散列。

读校验只信 *绑定版本* 的散列: digest 同时覆盖块号、版本号与值,
因此旧版本的值即使字节完整, 也无法冒充新版本, 反之亦然。
"""

from __future__ import annotations

import hashlib

_DIGEST_LEN = 16


def version_bound_digest(block_id: int, version: int, value: bytes) -> str:
    """计算与 (block_id, version) 绑定的散列。

    定长字段前缀防止字段拼接歧义 (block_id/version 均为 8 字节大端)。
    """
    h = hashlib.sha256()
    h.update(block_id.to_bytes(8, "big"))
    h.update(version.to_bytes(8, "big"))
    h.update(len(value).to_bytes(8, "big"))
    h.update(value)
    return h.hexdigest()[:_DIGEST_LEN]


def corrupt_bytes(rng, value: bytes) -> bytes:
    """确定性地翻转一个字节, 模拟位腐坏。"""
    if not value:
        return value
    idx = rng.randrange(len(value))
    mutated = value[idx] ^ (1 << rng.randrange(8))
    return value[:idx] + bytes([mutated]) + value[idx + 1 :]
