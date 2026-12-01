"""故障注入场景。

每条场景显式编排主路径 A、备用路径 B 的正/反向链路故障窗口，规则按
“消息进入链路的时刻”匹配，全程无随机数，保证两种策略逐拍可比。

动作语义（见 sim.Link）：
  (start, end, "drop",  _)  窗口内消息直接消失 —— 失联 / 黑洞
  (start, end, "delay", d)  窗口内消息额外滞后 d 拍 —— 抖动 / 慢恢复
"""

# 统一负载：240 个块，每块 10 字节；窗口 4、RTT 约 1 拍，全程约 60 拍
TOTAL_CHUNKS = 240
CHUNK_SIZE = 10
FWD_DELAY = 0.5
REV_DELAY = 0.5

SCENARIOS = [
    {
        "id": "S1-baseline",
        "title": "基线：无故障",
        "desc": "两条路径均正常，全程不应发生任何切换，作为对照组。",
        "A_fwd": [],
        "A_rev": [],
        "B_fwd": [],
        "B_rev": [],
    },
    {
        "id": "S2-primary-jitter",
        "title": "主路径短抖动（只慢不丢）",
        "desc": "A 正向在 [10,12) 额外滞后 1.5 拍，数据最终全部送达。"
                "失败次数策略会被连续 RTO 骗走再切回；进度策略看到前沿"
                "最终推进，不切换。",
        "A_fwd": [(10, 12, "delay", 1.5)],
        "A_rev": [],
        "B_fwd": [],
        "B_rev": [],
    },
    {
        "id": "S3-blackhole-false-recovery",
        "title": "单向失联 + 假性恢复",
        "desc": "A 正向 [12,22) 黑洞，[22,26) 短暂恢复（假性恢复，4 拍），"
                "[26,38) 再次黑洞，之后真正恢复。失败次数策略每次探活"
                "成功就切回，探活恰好落在假性恢复窗口，被反复骗回去；"
                "进度策略要求稳定满 holddown 才切回，一次都不被骗。",
        "A_fwd": [
            (12, 22, "drop", 0),
            (22, 26, "delay", 0),
            (26, 38, "drop", 0),
        ],
        "A_rev": [],
        "B_fwd": [],
        "B_rev": [],
    },
    {
        "id": "S4-slow-backup-probe",
        "title": "备用路径探活过慢但存活 + 主路径轻抖动",
        "desc": "B 正向 [3,19) 额外滞后 1 拍，探活 RTT 偏大（2 拍，超过慢"
                "阈值 1.5 但未超 deadline 3）且始终有应答；A 在 [10,11) "
                "轻微滞后 0.7 拍，仅触发一次 RTO。探活慢不得被记为 B 已断，"
                "业务路径也未真正断开，两种策略都应零切换，且 B 的探活"
                "统计里能看到 slow 标记。",
        "A_fwd": [(10, 11, "delay", 0.7)],
        "A_rev": [],
        "B_fwd": [(3, 19, "delay", 1.0)],
        "B_rev": [],
    },
    {
        "id": "S5-reverse-blackhole",
        "title": "反向链路黑洞（ACK 丢失，数据可达）",
        "desc": "A 反向 [10,20) 丢弃所有 ACK：接收端实际在收数据，发送端"
        "却看不到任何进度。两种策略都会保守切换，正确性靠去重与“只重发"
                "无回执块”保证，但会产生重复流量——这是无反向信号时的"
                "固有代价，用于暴露机制边界。",
        "A_fwd": [],
        "A_rev": [(10, 20, "drop", 0)],
        "B_fwd": [],
        "B_rev": [],
    },
]


def build_paths(scn):
    from .sim import Path
    return [
        Path.build("A", FWD_DELAY, REV_DELAY, scn["A_fwd"], scn["A_rev"]),
        Path.build("B", FWD_DELAY, REV_DELAY, scn["B_fwd"], scn["B_rev"]),
    ]
