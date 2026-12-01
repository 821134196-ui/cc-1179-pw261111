"""切换判断策略。

两个策略实现同一接口，区别只在“凭什么断定当前业务路径已经断了”：

FailCountPolicy —— 基于（连续）失败次数
    每次 RTO 计一次失败，达到阈值就切。实现简单，但它分不清“真的断了”
    和“只是短暂抖动导致连续几次超时”；对侧一旦有一次探活成功就切回，
    面对“假性恢复”（通一下又断）会来回抖动。

ProgressPolicy —— 基于投递进度
    只认权威信号：接收端累计前沿 frontier 是否在 deadline 拍内推进过。
    短抖动期间 RTO 也会触发，但只要前沿后来推进过就不切；切走后旧路径
    必须稳定存活满 holddown 拍才允许切回，天然压制假性恢复抖动。

重要边界：备用路径探活的结果只回答“目标路径能不能切过去/切回来”，
*绝不*参与“当前业务路径是否已断”的判断——探活慢是备用路径自己的事，
不能与业务路径已断混成一个结论。两个策略都遵守这条边界。
"""


class SwitchPolicy:
    name = "base"

    def attach(self, sender):
        self.sender = sender

    # --- 业务路径上的事件钩子 ---
    def on_ack(self, clock):
        """业务路径上收到任意 ACK（前沿可能推进，也可能是重复 ACK）。"""

    def on_rto_tick(self, clock):
        """一次 RTO 触发：in_flight 全部未获明确回执，准备重发。

        返回 True 表示策略判定业务路径已断，要求发送端切换路径。
        """
        return False

    # --- 备用路径探活事件钩子（仅用于判断目标路径是否可用，不判断业务路径）---
    def on_probe_result(self, clock, path_name, ok, rtt, slow):
        """一次探活有了结论：ok=是否在期限内应答；slow=应答是否偏慢。"""

    def allow_switch_back(self, clock, path_name):
        """非活跃路径重新达标时，是否允许切回该路径。"""
        return False


class FailCountPolicy(SwitchPolicy):
    """连续失败次数阈值策略（含最朴素的“探活成功即切回”规则）。"""

    name = "fail-count"

    def __init__(self, fail_threshold=2):
        self.fail_threshold = fail_threshold
        self.fail_count = 0

    def on_ack(self, clock):
        # 任意 ACK 到达都说明路径还活着，失败计数清零
        self.fail_count = 0

    def on_rto_tick(self, clock):
        self.fail_count += 1
        if self.fail_count >= self.fail_threshold:
            self.fail_count = 0
            return True
        return False

    def on_probe_result(self, clock, path_name, ok, rtt, slow):
        # 只记录事实；慢但成功的探活不算失败
        pass

    def allow_switch_back(self, clock, path_name):
        # 朴素规则：只要一次探活在期限内成功就切回（是否“曾判死”由发送端
        # evicted 集合把关）。不检查“稳定了多久”，假性恢复会立刻把流量骗回去。
        return self.sender.probe_state[path_name]["status"] == "ok"

    def note_switched(self, path_name):
        self.fail_count = 0


class ProgressPolicy(SwitchPolicy):
    """投递进度策略：前沿停滞超 deadline 才判死，切回要求稳定满 holddown。"""

    name = "progress"

    def __init__(self, stall_deadline=2.5, switchback_holddown=6.0):
        self.stall_deadline = stall_deadline
        self.switchback_holddown = switchback_holddown

    def on_rto_tick(self, clock):
        s = self.sender
        stalled_for = clock.now - s.last_progress_time
        # 权威判据：接收端前沿在 deadline 内没有任何推进。
        # RTO 次数再多，只要前沿推进过（last_progress_time 被刷新）就不切。
        return stalled_for >= self.stall_deadline

    def on_probe_result(self, clock, path_name, ok, rtt, slow):
        # 所有事实都记录在 sender.probe_state，策略无需自留状态
        pass

    def allow_switch_back(self, clock, path_name):
        st = self.sender.probe_state[path_name]
        if st["status"] != "ok" or not st["ever_ok"]:
            return False
        # 迟滞判据：整个 holddown 窗口内不得出现任何一次探活失败。
        # 假性恢复后再次黑洞会立刻产生新的 last_fail_at，窗口重新滑动，
        # 因此在二次黑洞结束前永远凑不满 holddown，从根上抑制抖动。
        last_fail = st["last_fail_at"]
        if last_fail is None:
            return True
        return clock.now - last_fail >= self.switchback_holddown

    def note_switched(self, path_name):
        pass
