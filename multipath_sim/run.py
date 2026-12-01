"""实验入口：在同一场景下分别跑两种策略并核对指标。

核对三类效果（题目要求）：
1. 最终字节序列：接收端重组结果必须与原始负载逐字节一致；
2. 切换次数：switch 事件数，附带每次切换的时刻与原因；
3. 额外流量：重发数据字节、重复投递、探活控制消息、链路上行总字节。
"""

import json
import sys

from .sim import Clock
from .receiver import Receiver
from .sender import Sender
from .policy import FailCountPolicy, ProgressPolicy
from .scenarios import SCENARIOS, TOTAL_CHUNKS, CHUNK_SIZE, build_paths


def expected_payload():
    # 每块负载为 bytes([seq & 0xFF]) * CHUNK_SIZE，与 Receiver 重组规则对应
    return b"".join(bytes([i & 0xFF]) * CHUNK_SIZE for i in range(TOTAL_CHUNKS))


def run_once(scn, policy):
    clock = Clock()
    paths = build_paths(scn)
    receiver = Receiver(TOTAL_CHUNKS, paths)
    sender = Sender(clock, paths, receiver, policy,
                    total_chunks=TOTAL_CHUNKS, chunk_size=CHUNK_SIZE)
    sender.start()
    clock.run(stop=lambda: sender.done, hard_limit=2000.0)

    final = receiver.final_bytes()
    correct = final == expected_payload()

    # 流量核算
    resend_bytes = sum(
        1 for r in sender.resend_log
    ) * CHUNK_SIZE
    links = {}
    total_bytes = 0
    total_msgs = 0
    dropped = 0
    for p in paths:
        for link in (p.forward, p.reverse):
            links[link.name] = {
                "msgs": link.sent_msgs,
                "bytes": link.sent_bytes,
                "dropped": link.dropped_msgs,
            }
            total_bytes += link.sent_bytes
            total_msgs += link.sent_msgs
            dropped += link.dropped_msgs

    probe_ok = sum(s["ok_count"] for s in sender.probe_state.values())
    probe_timeout = sum(s["timeouts"] for s in sender.probe_state.values())
    probe_slow = sum(s["slow_count"] for s in sender.probe_state.values())

    return {
        "policy": policy.name,
        "correct": correct,
        "finish_time": round(clock.now, 3),
        "switches": len(sender.switches),
        "switch_events": sender.switches,
        "blocked_switch_requests": sender.blocked_switches,
        "resend_events": len(sender.resend_log),
        "resend_bytes": resend_bytes,
        "receiver_duplicate_chunks": receiver.dup_data,
        "duplicate_acks": sender.dup_acks,
        "probe_ok": probe_ok,
        "probe_slow": probe_slow,
        "probe_timeouts": probe_timeout,
        "link_stats": links,
        "total_link_bytes": total_bytes,
        "total_link_msgs": total_msgs,
        "dropped_msgs": dropped,
        "final_seq_len": len(final),
        "probe_end_state": {
            name: {
                "status": st["status"],
                "last_rtt": st["last_rtt"],
                "timeouts": st["timeouts"],
                "slow_count": st["slow_count"],
            }
            for name, st in sender.probe_state.items()
        },
    }


def run_all():
    report = []
    for scn in SCENARIOS:
        entry = {"id": scn["id"], "title": scn["title"], "desc": scn["desc"],
                 "runs": []}
        for policy in (FailCountPolicy(), ProgressPolicy()):
            entry["runs"].append(run_once(scn, policy))
        report.append(entry)
    return report


def print_report(report):
    print("=" * 92)
    print("多路径切换仿真：基于失败次数 vs 基于投递进度（每场景两策略同脚本对照）")
    print("=" * 92)
    for entry in report:
        print(f"\n■ {entry['id']}  {entry['title']}")
        print(f"  {entry['desc']}")
        header = (f"  {'策略':<10}{'序列正确':^10}{'完成时刻':>9}"
                  f"{'切换次数':>9}{'重发字节':>9}{'接收重复块':>11}"
                  f"{'探活慢/超时':>12}{'链路总字节':>11}")
        print(header)
        print("  " + "-" * 88)
        for r in entry["runs"]:
            print(
                f"  {r['policy']:<10}"
                f"{('OK' if r['correct'] else 'FAIL'):^10}"
                f"{r['finish_time']:>9}"
                f"{r['switches']:>9}"
                f"{r['resend_bytes']:>9}"
                f"{r['receiver_duplicate_chunks']:>11}"
                f"{str(r['probe_slow']) + '/' + str(r['probe_timeouts']):>12}"
                f"{r['total_link_bytes']:>11}"
            )
        # 切换明细与不变量
        for r in entry["runs"]:
            if r["switch_events"]:
                detail = "; ".join(
                    f"t={e['at']} {e['from']}->{e['to']}({e['reason']})"
                    for e in r["switch_events"]
                )
                print(f"    [{r['policy']}] 切换明细: {detail}")
            assert r["correct"], f"{entry['id']}/{r['policy']} 字节序列不一致！"
    print("\n" + "=" * 92)
    print("不变量核对：所有场景最终字节序列均与原始负载逐字节一致；"
          "已 ACK 的块从未被重发（发送端断言保证）。")
    print("=" * 92)


def main(argv):
    report = run_all()
    print_report(report)
    if "--json" in argv:
        out = argv[argv.index("--json") + 1] if len(argv) > argv.index("--json") + 1 \
            else "/workspace/results.json"
        with open(out, "w", encoding="utf-8") as f:
            json.dump(report, f, ensure_ascii=False, indent=2)
        print(f"\n机器可读结果已写入 {out}")


if __name__ == "__main__":
    main(sys.argv[1:])
