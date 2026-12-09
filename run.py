#!/usr/bin/env python3
"""服务入口。

用脚本方式启动：部分 Python 构建的隔离模式（``-I``）既不读 PYTHONPATH、
也不注入脚本目录，因此这里显式把项目根加入 sys.path，保证容器与本地一致。
"""

import sys
from pathlib import Path

_ROOT = str(Path(__file__).resolve().parent)
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from app.web import main  # noqa: E402

if __name__ == "__main__":
    main()
