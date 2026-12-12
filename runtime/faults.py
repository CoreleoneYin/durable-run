"""故障注入：通过环境变量在指定点制造两类故障（领域无关）。

- crash（进程崩溃）：CRASH_AT=<point>，os._exit(137) 模拟 SIGKILL，测事务回滚 + 断点续跑
- fail（业务失败）：FAULT_AT=<point>[:N]，抛 ActivityFailed 模拟 activity 失败，测失败重试

fail 默认只失败 1 次（同进程内计数），N 可指定失败次数；便于「失败一次后自动重试成功」。
单进程跑多用例时（如 eval/bench.py）在用例边界调用 reset_faults() 重置计数。

注入点 <point> 是任意字符串，由调用方（业务代码）自定义并在自己的关键点调用 crash_if/fail_if。
"""
import os


class ActivityFailed(Exception):
    """activity 执行失败（模拟工具故障），区别于进程崩溃。"""


_fail_counters: dict[str, int] = {}


def crash_if(point: str) -> None:
    if os.environ.get("CRASH_AT") == point:
        os._exit(137)


def fail_if(point: str) -> None:
    spec = os.environ.get("FAULT_AT", "")
    if not spec or spec.split(":", 1)[0] != point:
        return
    limit = int(spec.split(":", 1)[1]) if ":" in spec else 1
    count = _fail_counters.get(point, 0) + 1
    _fail_counters[point] = count
    if count <= limit:
        raise ActivityFailed(point)


def reset_faults() -> None:
    _fail_counters.clear()
