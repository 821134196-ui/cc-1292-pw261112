#!/usr/bin/env python3
"""顶层实验入口。

隔离模式 (python3 -I) 不自动把脚本目录加入 sys.path, 这里显式插入,
保证在受信工作目录下 `python3 -I run_experiment.py` 可直接运行。
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from blockstore.run import main  # noqa: E402

if __name__ == "__main__":
    main()
