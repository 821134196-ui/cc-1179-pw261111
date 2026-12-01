#!/usr/bin/env python3
"""隔离模式运行器。

`python3 -I` 隐含 -E/-s，会忽略 PYTHONPATH 且不加载 site 包，因此无法用
`python3 -I -m multipath_sim.run` 找到工作区里的包。本脚本先把工作区根目录
显式注入 sys.path，再以完全隔离（无环境变量、无用户 site 包）方式跑实验：

    python3 -I run_sim.py
    python3 -I run_sim.py --test
    python3 -I run_sim.py --json results.json
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from multipath_sim.run import main  # noqa: E402


def _run_tests():
    import unittest
    loader = unittest.TestLoader()
    # -I 下 discover 要求测试目录是可导入包，这里显式加载模块更稳妥
    import importlib.util
    test_path = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                             "tests", "test_sim.py")
    spec = importlib.util.spec_from_file_location("test_sim", test_path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    suite = loader.loadTestsFromModule(mod)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    if "--test" in sys.argv:
        sys.exit(_run_tests())
    main(sys.argv[1:])
