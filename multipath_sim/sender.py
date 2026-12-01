"""客户端发送端。

可靠性机制：
- 滑动窗口 + RTO：未获明确回执（ACK）的块在超时后重发；
- 切换时只重发 in_flight 中“没有明确回执”的块——已 ACK 的块有不可变的
  回执集合 acked 把关，任何代码路径都不允许再发一次（见 _send 的断言）；
- 备用路径周期性探活，探活结论只用于决定“能不能切过去/切回来”，
  业务路径是否已断完全交给策略依据业务信号（RTO / 接收端前沿）判断。
"""

from .sim import ACK, DATA, PROBE, PROBE_ACK, Message
from .receiver import CTRL_BYTES

TICK = 0.5  # 发送端检查周期


class Sender:
    def __init__(self, clock, paths, receiver, policy,
                 total_chunks, chunk_size=10, window=4,
                 rto=1.0, probe_interval=2.0, probe_deadline=3.0,
                 slow_rtt=1.5):
        self.clock = clock
        self.paths = {p.name: p for p in paths}
        self.path_order = [p.name for p in paths]
        self.receiver = receiver
        self.policy = policy
        policy.attach(self)

        self.total_chunks = total_chunks
        self.chunk_size = chunk_size
        self.window = window
        self.rto = rto
        self.probe_interval = probe_interval
        self.probe_deadline = probe_deadline
        self.slow_rtt = slow_rtt

        # --- 业务状态 ---
        self.active_path = self.path_order[0]
        self.next_seq = 0
        self.in_flight = {}          # seq -> 最近一次发送时刻
        self.acked = set()           # 已获明确回执的序号（不可变事实）
        self.frontier = 0            # 连续 ACK 前沿，缓存接收端的权威进度
        self.last_progress_time = 0.0
        self.rto_deadline = None

        # --- 备用路径探活状态（每条非活跃路径一份）---
        self.probe_state = {
            name: {
                "id": 0,
                # 每轮探测独立结算：probe_id -> 发送时刻；结算后删除
                "sent_at_by_id": {},
                # 已结算轮次的结论，供“最近一个结论”判定
                "outcome_by_id": {},
                "last_settled_id": 0,
                "status": "unknown",  # unknown / ok / down（最近已结算轮的结论）
                "last_rtt": None, "timeouts": 0, "fail_count": 0,
                "slow_count": 0,
                "ok_count": 0, "last_ok_at": None,
                # 最近一次失败结论的时刻（超时或迟到），holddown 迟滞判据使用
                "last_fail_at": None,
                "ever_ok": False,
            }
            for name in self.path_order
        }

        # --- 实验统计 ---
        self.switches = []          # {at, from, to, reason}
        self.resend_log = []        # {at, seq, path, reason}
        self.blocked_switches = 0   # 策略想切但备用路径未就绪的次数
        self.dup_acks = 0
        # 曾被业务信号判死并切走的路径；只有这些路径才允许“探活达标后切回”，
        # 防止两条健康路径之间无意义地来回切换
        self.evicted = set()

    # ------------------------------------------------------------------ 启动
    def start(self):
        self.clock.schedule(TICK, self._tick)
        self.clock.schedule(self.probe_interval, self._probe_tick)

    @property
    def done(self):
        return len(self.acked) == self.total_chunks

    def _standby(self):
        return next(n for n in self.path_order if n != self.active_path)

    # ------------------------------------------------------------ 业务主循环
    def _tick(self):
        if self.done:
            return
        switched = False
        if self.rto_deadline is not None and self.clock.now >= self.rto_deadline:
            if self.policy.on_rto_tick(self.clock):
                target = self._standby()
                # 首次故障切换只看最近一次探活结论；结论新鲜度由
                # 切回路径上的 holddown/超时状态机负责
                if self.probe_state[target]["status"] == "ok":
                    self.evicted.add(self.active_path)
                    self.switch_to(target, reason="rto-stall")
                    switched = True
                else:
                    # 关键边界：业务路径判死 ≠ 备用路径可用。备路未探活成功
                    # 时只能留在原路径继续重发，不能把两件事混成一个结论。
                    self.blocked_switches += 1
            if not switched:
                self._retransmit_inflight("rto")

        self._pump_new()
        if not self.done:
            self.clock.schedule(self.clock.now + TICK, self._tick)

    def _retransmit_inflight(self, reason):
        if not self.in_flight:
            return
        for seq in sorted(self.in_flight):
            if seq not in self.acked:  # 只重发没有明确回执的数据
                self._send(seq, reason)
        self.rto_deadline = self.clock.now + self.rto

    def _pump_new(self):
        while len(self.in_flight) < self.window and self.next_seq < self.total_chunks:
            seq = self.next_seq
            self.next_seq += 1
            self._send(seq, "new")

    def _send(self, seq, reason):
        # 核心不变量：有明确回执的块永远不会被再次发送
        assert seq not in self.acked, f"seq={seq} 已有回执，禁止重发"
        path = self.paths[self.active_path]
        msg = Message(DATA, seq, self.chunk_size, self.active_path, self.clock.now)
        self.in_flight[seq] = self.clock.now
        if self.rto_deadline is None:
            self.rto_deadline = self.clock.now + self.rto
        path.forward.transmit(
            self.clock, msg,
            lambda m: self.receiver.handle(self.clock, m, self),
        )
        if reason != "new":
            self.resend_log.append(
                {"at": round(self.clock.now, 3), "seq": seq,
                 "path": self.active_path, "reason": reason}
            )

    # -------------------------------------------------------------- 消息入口
    def handle(self, clock, msg):
        if msg.kind == ACK:
            self._on_ack(clock, msg)
        elif msg.kind == PROBE_ACK:
            self._on_probe_ack(clock, msg)
        else:
            raise RuntimeError(f"发送端不应收到 {msg.kind}")

    def _on_ack(self, clock, msg):
        seq = msg.seq
        if seq in self.acked:
            self.dup_acks += 1
            return
        self.acked.add(seq)
        self.in_flight.pop(seq, None)
        self.policy.on_ack(clock)

        old = self.frontier
        while self.frontier in self.acked:
            self.frontier += 1
        if self.frontier > old:
            # 接收端连续前沿推进 = 权威投递进度
            self.last_progress_time = clock.now

        if self.in_flight:
            self.rto_deadline = min(self.in_flight.values()) + self.rto
        else:
            self.rto_deadline = None

    # ------------------------------------------------------------- 路径切换
    def switch_to(self, target, reason):
        old = self.active_path
        if target == old:
            return
        self.active_path = target
        self.evicted.discard(target)
        self.policy.note_switched(target)
        self.switches.append({
            "at": round(self.clock.now, 3), "from": old,
            "to": target, "reason": reason,
        })
        # 切换路径：把所有仍未获明确回执的在途块在新路径上重发一遍
        for seq in sorted(self.in_flight):
            if seq not in self.acked:
                self._send(seq, "switch")
        if self.in_flight:
            self.rto_deadline = self.clock.now + self.rto

    # --------------------------------------------------------------- 探活逻辑
    def _probe_tick(self):
        if self.done:
            return
        standby = self._standby()
        st = self.probe_state[standby]

        # 每轮独立发探测并独立挂超时：哪怕上一轮还在途，本轮照常发，
        # 保证探测节拍恒定（interval < RTT 时也不会被拉长，不会绕过短窗口）。
        # 每轮各自结算，status 始终等于“编号最大的已结算轮”的结论。
        st["id"] += 1
        probe_id = st["id"]
        st["sent_at_by_id"][probe_id] = self.clock.now
        probe = Message(PROBE, probe_id, CTRL_BYTES, standby, self.clock.now)
        self.paths[standby].forward.transmit(
            self.clock, probe,
            lambda m: self.receiver.handle(self.clock, m, self),
        )
        self.clock.schedule(
            self.clock.now + self.probe_deadline,
            self._probe_timeout, standby, probe_id,
        )

        # 探活结论只回答“能不能切回”，不参与业务路径判死；
        # 且只对曾被业务判死（evicted）的路径考虑切回
        if standby in self.evicted and self.policy.allow_switch_back(
                self.clock, standby):
            self.switch_to(standby, reason="probe-recovered")

        self.clock.schedule(self.clock.now + self.probe_interval, self._probe_tick)

    def _settle_probe(self, path_name, probe_id, ok, rtt):
        """结算一轮探测。每轮只结算一次；status 取编号最大的已结算结论。"""
        st = self.probe_state[path_name]
        if probe_id in st["outcome_by_id"] or probe_id not in st["sent_at_by_id"]:
            return
        st["sent_at_by_id"].pop(probe_id, None)
        st["outcome_by_id"][probe_id] = ok
        # 只保留最近若干轮结论，避免无限增长
        if len(st["outcome_by_id"]) > 8:
            oldest = min(st["outcome_by_id"])
            st["outcome_by_id"].pop(oldest, None)
        st["last_settled_id"] = max(st["last_settled_id"], probe_id)

        if ok:
            st["status"] = "ok"
            st["ever_ok"] = True
            st["ok_count"] += 1
            st["last_ok_at"] = self.clock.now
            st["last_rtt"] = round(rtt, 3)
            if rtt > self.slow_rtt:
                # 慢与断分开：期限内应答就是活，偏慢只标记，绝不判死
                st["slow_count"] += 1
        else:
            st["status"] = "down"
            st["timeouts"] += 1
            # 每次失败都刷新最近失败时刻；holddown 要求此后连续无失败
            st["last_fail_at"] = self.clock.now

        # 状态只反映“最近一个已结算轮”，防止旧轮的迟到结论覆盖新结论
        latest = st["last_settled_id"]
        st["status"] = "ok" if st["outcome_by_id"][latest] else "down"
        self.policy.on_probe_result(self.clock, path_name, ok, rtt,
                                    ok and rtt is not None and rtt > self.slow_rtt)

    def _probe_timeout(self, path_name, probe_id):
        # 该轮在 deadline 内没有应答——无论它是不是最新一轮，失败结论都成立
        self._settle_probe(path_name, probe_id, False, None)

    def _on_probe_ack(self, clock, msg):
        st = self.probe_state[msg.path]
        sent_at = st["sent_at_by_id"].get(msg.seq)
        if sent_at is None:
            return  # 该轮已结算或应答重复
        rtt = clock.now - sent_at
        if rtt >= self.probe_deadline:
            # 迟到应答：deadline 已过，超时事件代表当时结论，记一次失败
            st["fail_count"] += 1
            self._settle_probe(msg.path, msg.seq, False, rtt)
        else:
            self._settle_probe(msg.path, msg.seq, True, rtt)
