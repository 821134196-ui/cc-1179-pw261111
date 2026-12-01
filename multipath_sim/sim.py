"""离散事件仿真内核。

时间单位为无量纲的“拍”（与代码中的 RTO / 窗口参数同量纲），便于让两种
切换策略在完全相同的故障脚本下逐拍对照，而不依赖真实睡眠或线程调度。

链路模型的关键事实：一条 Path 由两条*单向* Link 组成（正向数据、反向
回执），两者故障相互独立——“单向失联”正建立在这个区分之上。
"""

import heapq

# 消息类型
DATA = "DATA"            # 业务数据块
ACK = "ACK"              # 数据块回执
PROBE = "PROBE"          # 备用路径探活请求
PROBE_ACK = "PROBE_ACK"  # 探活应答

# 发送方 / 接收方角色，用于事件分发
ROLE_SENDER = "sender"
ROLE_RECEIVER = "receiver"


class Message:
    """链路上传播的一条消息。

    seq   数据/回执的字节块序号（探活消息复用为探活编号）
    bytes 消息负载大小（DATA 按业务字节计，控制消息按固定小头计）
    path  消息当前所在路径名，接收端据此知道自己从哪条路径收到数据
    """

    __slots__ = ("kind", "seq", "size", "path", "sent_at")

    def __init__(self, kind, seq, size, path, sent_at):
        self.kind = kind
        self.seq = seq
        self.size = size
        self.path = path
        self.sent_at = sent_at

    def __repr__(self):  # pragma: no cover - 仅调试用
        return f"Message({self.kind}, seq={self.seq}, path={self.path})"


class Link:
    """单向链路。

    faults 是一组确定性窗口规则，按顺序取第一条命中的规则：
        (start, end, action, value)
    action:
      "drop"   窗口内发送的消息直接丢弃（失联 / 黑洞）
      "delay"  窗口内发送的消息额外延迟 value 拍（短抖动 / 假性恢复的慢恢复）
    没有任何命中规则时使用基础时延 base_delay。

    规则只由“发送时刻”决定，不使用随机数——两种策略跑同一脚本才能逐拍可比。
    """

    def __init__(self, name, base_delay, faults=()):
        self.name = name
        self.base_delay = base_delay
        self.faults = list(faults)
        # 流量计数：只有真正进入链路（未被 drop）的字节才计费
        self.sent_msgs = 0
        self.sent_bytes = 0
        self.dropped_msgs = 0

    def _rule_for(self, t):
        for start, end, action, value in self.faults:
            if start <= t < end:
                return action, value
        return None, 0

    def transmit(self, clock, msg, deliver):
        """把 msg 投入链路；命中 drop 规则则消息消失，否则安排投递事件。

        故障窗口与到达时延一律以消息自身的 sent_at（发送时刻）为准，
        而不是入链回调被执行的 clock.now——两者在事件循环里可能跨拍。
        """
        action, value = self._rule_for(msg.sent_at)
        if action == "drop":
            self.dropped_msgs += 1
            return
        if action == "delay":
            arrival = msg.sent_at + self.base_delay + value
        else:
            arrival = msg.sent_at + self.base_delay
        self.sent_msgs += 1
        self.sent_bytes += msg.size
        clock.schedule(arrival, deliver, msg)

    def is_blackholed(self, t):
        """供实验报告使用：t 时刻该链路是否处于黑洞窗口。"""
        action, _ = self._rule_for(t)
        return action == "drop"


class Path:
    """一条端到端路径 = 正向链路（发送端->接收端）+ 反向链路（接收端->发送端）。"""

    def __init__(self, name, forward, reverse):
        self.name = name
        self.forward = forward
        self.reverse = reverse

    @staticmethod
    def build(name, fwd_delay, rev_delay, fwd_faults=(), rev_faults=()):
        return Path(
            name,
            Link(name + ".fwd", fwd_delay, fwd_faults),
            Link(name + ".rev", rev_delay, rev_faults),
        )


class Clock:
    """虚拟时钟 + 最小堆事件循环。"""

    def __init__(self):
        self.now = 0.0
        self._heap = []
        self._seq = 0

    def schedule(self, t, fn, *args):
        # 同刻事件按入队顺序执行，保证可复现
        heapq.heappush(self._heap, (t, self._seq, fn, args))
        self._seq += 1

    def run(self, stop, hard_limit=10_000.0):
        """驱动事件循环，直到 stop() 为真或达到 hard_limit。"""
        while self._heap:
            t, _, fn, args = heapq.heappop(self._heap)
            self.now = t
            if t > hard_limit:
                raise RuntimeError(f"仿真超过硬上限 {hard_limit}，疑似活锁")
            fn(*args)
            if stop():
                return
