"""多路径可靠传输仿真包。

模块划分：
- sim.py       离散事件内核：虚拟时钟、事件堆、消息、单向链路、路径
- receiver.py  接收端：按序号去重、累计进度、回执与探活应答
- policy.py    两种切换判断：基于连续失败次数 / 基于投递进度
- sender.py    客户端发送端：滑窗、RTO、备用路径探活、回执约束下的重发与切换
- scenarios.py 故障注入脚本：短抖动、单向失联、假性恢复、探活过慢、反向黑洞
- run.py       实验入口：指标统计与对照报告
"""

from .sim import Clock, Link, Message, Path, DATA, ACK, PROBE, PROBE_ACK
from .receiver import Receiver
from .sender import Sender
from .policy import FailCountPolicy, ProgressPolicy

__all__ = [
    "Clock", "Link", "Message", "Path",
    "DATA", "ACK", "PROBE", "PROBE_ACK",
    "Receiver", "Sender", "FailCountPolicy", "ProgressPolicy",
]
