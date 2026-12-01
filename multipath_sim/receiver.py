"""接收端。

职责：
1. 按序号去重——同一块数据可能经主/备路径各收到一次，只允许进最终序列一次；
2. 维护连续收齐的前沿 frontier，作为发送端“投递进度”的权威来源；
3. 对每个 DATA 回 ACK（重复数据也回，因为重复往往意味着前一个 ACK 丢了）；
4. 应答探活 PROBE，但探活完全不触碰业务重组状态。
"""

from .sim import ACK, DATA, PROBE, PROBE_ACK, Message

# 控制消息统一按 1 字节小头计入流量，DATA 按真实负载计
CTRL_BYTES = 1


class Receiver:
    def __init__(self, total_chunks, paths):
        self.total_chunks = total_chunks
        self.paths = {p.name: p for p in paths}
        # seq -> 负载字节串；乱序到达先缓存，不进入最终连续序列
        self._buffer = {}
        # 连续收齐前沿：[0, frontier) 已全部到齐
        self.frontier = 0
        # 按“首次到达”顺序记录每块从哪条路径收到，供实验追溯
        self.arrival_path = {}
        self.dup_data = 0

    def handle(self, clock, msg, sender):
        if msg.kind == DATA:
            self._on_data(clock, msg, sender)
        elif msg.kind == PROBE:
            self._on_probe(clock, msg, sender)
        else:
            raise RuntimeError(f"接收端不应收到 {msg.kind}")

    def _on_data(self, clock, msg, sender):
        if msg.seq in self._buffer:
            # 去重：重复块不进序列，但仍回 ACK（前一个 ACK 可能已丢）
            self.dup_data += 1
        else:
            self._buffer[msg.seq] = bytes([msg.seq & 0xFF]) * msg.size
            self.arrival_path[msg.seq] = msg.path
            # 推进连续前沿
            while self.frontier in self._buffer:
                self.frontier += 1
        ack = Message(ACK, msg.seq, CTRL_BYTES, msg.path, clock.now)
        # 回执沿*同一条路径*的反向链路返回
        self.paths[msg.path].reverse.transmit(
            clock, ack, lambda m: sender.handle(clock, m)
        )

    def _on_probe(self, clock, msg, sender):
        ack = Message(PROBE_ACK, msg.seq, CTRL_BYTES, msg.path, clock.now)
        self.paths[msg.path].reverse.transmit(
            clock, ack, lambda m: sender.handle(clock, m)
        )

    def final_bytes(self):
        """按序号拼接最终字节序列；缺块时抛错而不是静默拼错。"""
        if self.frontier != self.total_chunks:
            raise RuntimeError(
                f"数据未收齐: frontier={self.frontier}/{self.total_chunks}"
            )
        return b"".join(self._buffer[i] for i in range(self.total_chunks))
