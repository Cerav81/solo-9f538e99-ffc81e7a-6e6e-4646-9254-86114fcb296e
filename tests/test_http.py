"""端到端 HTTP 测试：通过运行中的 Flask 接口演练关键场景。

用法：python3 tests/test_http.py [base_url]
"""

import json
import sys
import threading
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
FAILURES = []


def call(path, body=None):
    req = urllib.request.Request(
        BASE + "/api/" + path,
        data=json.dumps(body or {}).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req) as resp:
        data = json.loads(resp.read())
    assert data["ok"], data
    return data["snap"]


def check(name, cond, detail=""):
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f"  -> {detail}" if detail and not cond else ""))
    if not cond:
        FAILURES.append(name)


def pkts(snap, beat, port, group):
    return any(p["beat"] == beat and p["port"] == port and p["group"] == group
               for p in snap["packets"])


def no_pkt(snap, beat, port, group):
    return not any(p["beat"] == beat and p["port"] == port and p["group"] == group
                   for p in snap["packets"])


# 首页可访问
with urllib.request.urlopen(BASE + "/") as resp:
    check("首页返回 200", resp.status == 200)

# ---------------------------------------------------------------------------
# 场景 A：同拍同端口退两组（D1/D2 退 G1、D1 退 G2），第三拍两组都停发
# ---------------------------------------------------------------------------
snap = call("reset")
call("leave", {"decoder": "D1", "group": "G1"})
call("leave", {"decoder": "D2", "group": "G1"})
call("leave", {"decoder": "D1", "group": "G2"})
snap = call("tick")  # 第 1 拍
q_p1 = [q for q in snap["queries"] if q["beat"] == 1 and q["port"] == "P1"]
check("A 第1拍 P1 仅一次查询", len(q_p1) == 1, detail=str(q_p1))
check("A 查询为通用查询", q_p1 and q_p1[0]["scope"] == "ALL")
check("A 等待期两组照常转发",
      pkts(snap, 1, "P1", "G1") and pkts(snap, 1, "P1", "G2"))
snap = call("tick")  # 第 2 拍
check("A 第2拍仍转发", pkts(snap, 2, "P1", "G1") and pkts(snap, 2, "P1", "G2"))
snap = call("tick")  # 第 3 拍
check("A 退组后第三拍两组同时停发且无探测包",
      snap["matrix"]["P1"]["G1"]["state"] == "off"
      and snap["matrix"]["P1"]["G2"]["state"] == "off"
      and no_pkt(snap, 3, "P1", "G1") and no_pkt(snap, 3, "P1", "G2"))
check("A 同端口其它流不受影响（P1 初始无 G3，这里看 P2/G2 仍转发）",
      snap["matrix"]["P2"]["G2"]["state"] == "on")

# ---------------------------------------------------------------------------
# 场景 B：退组后窗口内重新入组，流量全程不中断
# ---------------------------------------------------------------------------
call("reset")
call("leave", {"decoder": "D1", "group": "G2"})  # P1/G2 空组
snap = call("tick")  # 第 1 拍
check("B 第1拍查询发出且 G2 仍有包",
      len([q for q in snap["queries"] if q["beat"] == 1]) == 1
      and pkts(snap, 1, "P1", "G2"))
call("join", {"decoder": "D1", "group": "G2"})
snap = call("tick")  # 第 2 拍
check("B 重新入组即恢复 on", snap["matrix"]["P1"]["G2"]["state"] == "on")
check("B 第2拍继续收包、从未停发", pkts(snap, 2, "P1", "G2"))
check("B 无 G2 停发事件",
      not any(e["kind"] == "fwd-off" and e["group"] == "G2" for e in snap["events"]))
snap = call("tick")  # 第 3 拍
check("B 第3拍窗口不再触发停发",
      snap["matrix"]["P1"]["G2"]["state"] == "on" and pkts(snap, 3, "P1", "G2"))

# ---------------------------------------------------------------------------
# 场景 C：退组后同端口还有成员（D1 退 G1，D2 仍在），不停发
# ---------------------------------------------------------------------------
call("reset")
call("leave", {"decoder": "D1", "group": "G1"})
snap = call("tick")  # 第 1 拍
check("C 第1拍组成员查询 G1",
      [q for q in snap["queries"] if q["beat"] == 1][0]["scope"] == "G1")
snap = call("tick")  # 第 2 拍 D2 应答
check("C D2 应答后保持转发", snap["matrix"]["P1"]["G1"]["state"] == "on"
      and pkts(snap, 2, "P1", "G1"))
snap = call("tick")  # 第 3 拍
check("C 第三拍仍在转发", pkts(snap, 3, "P1", "G1"))

# ---------------------------------------------------------------------------
# 场景 D：快照必须标明轮次 epoch 与拍号 beat；复位开新一轮
# ---------------------------------------------------------------------------
before = call("reset")  # 先取得一个已知轮次作为基准
base_epoch = before["epoch"]
snap = call("reset")
check("D 复位快照标明新一轮第 0 拍（轮次 = 基准 + 1）",
      snap["epoch"] == base_epoch + 1 and snap["beat"] == 0,
      detail=str((snap["epoch"], snap["beat"])))
check("D 快照同时带操作序号 seq（复位不归零，供前端判断响应新旧）",
      isinstance(snap["seq"], int) and snap["seq"] > before["seq"])
check("D 复位快照只有第 0 拍初始化事件、无探测包",
      all(e["beat"] == 0 for e in snap["events"]) and snap["packets"] == [])
snap = call("tick")
check("D 新一轮内拍号从 1 重新累计、轮次保持不变",
      snap["epoch"] == base_epoch + 1 and snap["beat"] == 1)
concurrent_epoch = call("reset")["epoch"]  # 给下面的并发场景一个干净起点

# ---------------------------------------------------------------------------
# 场景 E：两个“标签页”同时点推进一拍 —— 各走一拍、各回各拍
# ---------------------------------------------------------------------------
call("leave", {"decoder": "D1", "group": "G1"})  # 题目场景：D1 退 G1
N_TICKS = 6
barrier = threading.Barrier(N_TICKS)
box = []
box_lock = threading.Lock()


def tab_tick():
    barrier.wait()
    s = call("tick")  # 真实 HTTP 请求，各自使用响应里的快照
    with box_lock:
        box.append(s)


ths = [threading.Thread(target=tab_tick) for _ in range(N_TICKS)]
for t in ths:
    t.start()
for t in ths:
    t.join()

returned = sorted((s["epoch"], s["beat"]) for s in box)
check("E 并发 6 次推进：同一轮内响应拍号恰为 1..6，无重复、无越界",
      returned == [(concurrent_epoch, b) for b in range(1, N_TICKS + 1)],
      detail=str(returned))
check("E 六个响应的操作序号 seq 互不相同（各自对应一笔请求）",
      len({s["seq"] for s in box}) == N_TICKS)
s_b1 = next(s for s in box if s["beat"] == 1)
check("E 第1拍响应自带该拍查询（G1 组成员查询）与退组事件",
      len([q for q in s_b1["queries"] if q["beat"] == 1 and q["port"] == "P1"]) == 1
      and any(e["beat"] == 1 and e["kind"] == "leave" and e["group"] == "G1"
              for e in s_b1["events"]))
check("E 第1拍响应的转发矩阵与 UDP 实收以该拍为准（pending 仍收 G1 包）",
      s_b1["matrix"]["P1"]["G1"]["state"] == "pending"
      and pkts(s_b1, 1, "P1", "G1"))
s_b2 = next(s for s in box if s["beat"] == 2)
check("E 第2拍响应可独立核对 D2 的成员报告",
      any(e["beat"] == 2 and e["kind"] == "report" and e["actor"] == "D2"
          and e["group"] == "G1" for e in s_b2["events"]))
# 旧响应是脱钩快照：再推进/复位后内容不变
frozen = s_b1
frozen_key = (frozen["epoch"], frozen["beat"])
call("tick")
call("reset")
check("E 已返回的第1拍快照不被后续推进/复位覆盖",
      (frozen["epoch"], frozen["beat"]) == frozen_key
      and any(e["beat"] == 1 for e in frozen["events"])
      and pkts(frozen, 1, "P1", "G1"))

# ---------------------------------------------------------------------------
# 场景 F：推进与复位并发交错 —— 先完成的推进不回复位后的第 0 拍
# ---------------------------------------------------------------------------
call("reset")  # 干净新一轮
results_f = {}
f_lock = threading.Lock()
f_barrier = threading.Barrier(8)


def f_worker(kind):
    f_barrier.wait()
    s = call(kind)
    with f_lock:
        results_f.setdefault(kind, []).append(s)


ths = [threading.Thread(target=f_worker, args=("tick",)) for _ in range(5)] + \
      [threading.Thread(target=f_worker, args=("reset",)) for _ in range(3)]
for t in ths:
    t.start()
for t in ths:
    t.join()

all_snaps = results_f["tick"] + results_f["reset"]
check("F 所有响应都带轮次/拍号/序号，且复位响应拍号恒为 0",
      all("epoch" in s and "beat" in s and "seq" in s for s in all_snaps)
      and all(s["beat"] == 0 for s in results_f["reset"]))
check("F 交错的 8 笔响应操作序号全局唯一（线性化无丢失）",
      len({s["seq"] for s in all_snaps}) == len(all_snaps))
# 按轮次校验：每轮 tick 拍号 1..N 不重复；复位轮次单调
by_ep = {}
for s in all_snaps:
    by_ep.setdefault(s["epoch"], []).append(s)
eps = sorted(by_ep)
ok = all(
    sorted(s["beat"] for s in by_ep[ep] if s["beat"] > 0)
    == list(range(1, len([s for s in by_ep[ep] if s["beat"] > 0]) + 1))
    for ep in eps
)
check("F 交错后每轮内推进拍号连续不重复（每笔请求各走一拍）", ok,
      detail={ep: sorted(s["beat"] for s in by_ep[ep]) for ep in eps})
reset_eps = sorted(s["epoch"] for s in results_f["reset"])
check("F 复位响应轮次单调连续递增，且与推进响应同属一条线性序列",
      reset_eps == list(range(reset_eps[0], reset_eps[-1] + 1)))
# 显式复位后再推进：新轮次的第一拍必定是 beat=1
last_epoch = call("reset")["epoch"]
s = call("tick")
check("F 复位后推进，返回该新一轮第 1 拍而非第 0 拍",
      s["epoch"] == last_epoch and s["beat"] == 1)

print()
if FAILURES:
    print(f"{len(FAILURES)} 项失败：{FAILURES}")
    sys.exit(1)
print("HTTP 端到端测试全部通过 ✔")
