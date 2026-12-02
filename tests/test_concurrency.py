"""并发与复位交错测试：验证“单步推进每笔请求各走一拍、各回各拍”。

运行：PYTHONPATH=<项目根> python3 tests/test_concurrency.py
"""

import sys
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.engine import ALL_GROUPS, Engine  # noqa: E402

FAILURES = []


def check(name, cond, detail=""):
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {name}" + (f"  -> {detail}" if detail and not cond else ""))
    if not cond:
        FAILURES.append(name)


# ---------------------------------------------------------------------------
# 1. 并发 tick：N 个同时到达的请求，拍号 1..N 各出现一次，且各自快照自洽
# ---------------------------------------------------------------------------
N = 8
eng = Engine()
check("新引擎初始快照为第 1 轮第 0 拍、操作序号 0",
      eng.snapshot()["epoch"] == 1 and eng.snapshot()["beat"] == 0
      and eng.snapshot()["seq"] == 0)
barrier = threading.Barrier(N)
snaps = []
snaps_lock = threading.Lock()


def concurrent_tick():
    barrier.wait()
    s = eng.tick()  # 与 HTTP 接口一致：直接使用请求自身返回的快照
    with snaps_lock:
        snaps.append(s)


threads = [threading.Thread(target=concurrent_tick) for _ in range(N)]
for t in threads:
    t.start()
for t in threads:
    t.join()

beats = sorted(s["beat"] for s in snaps)
check("并发 8 次 tick 返回拍号恰为 1..8（各走一拍、各回各拍）",
      beats == list(range(1, N + 1)), detail=str(beats))
check("所有并发快照都属于第 1 轮", all(s["epoch"] == 1 for s in snaps))
check("操作序号 seq 单调且每笔请求唯一（线性化顺序）",
      sorted(s["seq"] for s in snaps) == list(range(1, N + 1)),
      detail=str(sorted(s["seq"] for s in snaps)))
check("引擎最终停在第 8 拍", eng.beat == 8 and eng.epoch == 1)
for s in snaps:
    b = s["beat"]
    # 快照内部自洽：转发中的端口-组本拍都有探测包，且不含未来拍的数据
    got = {(p["port"], p["group"]) for p in s["packets"] if p["beat"] == b}
    expect = {(port, g) for port, row in s["matrix"].items()
              for g, cell in row.items() if cell["state"] in ("on", "pending")}
    check(f"第 {b} 拍快照的实收包与转发矩阵一致", got == expect,
          detail=f"got={sorted(got)} expect={sorted(expect)}")
    check(f"第 {b} 拍快照不含未来拍的事件/收包",
          all(e["beat"] <= b for e in s["events"])
          and all(p["beat"] <= b for p in s["packets"]))

# 已返回的快照是脱钩数据：再推进/复位都不改变它
frozen = sorted(snaps, key=lambda s: s["beat"])[3]
frozen_key = (frozen["epoch"], frozen["beat"])
eng.tick()
eng.reset()
check("已返回快照不被后续推进/复位改写",
      (frozen["epoch"], frozen["beat"]) == frozen_key
      and any(p["beat"] == frozen_key[1] for p in frozen["packets"]))

# ---------------------------------------------------------------------------
# 2. tick 与复位交错：先完成的 tick 永远不回复位后的第 0 拍
# ---------------------------------------------------------------------------
eng = Engine()
tick_holding = threading.Event()   # tick 已拿到引擎锁
reset_started = threading.Event()  # 复位请求已开始（在锁上排队）
boxes = {}


def tick_thread():
    # 先占住引擎锁（RLock 可重入），确保复位请求只能在 tick 完成后进入临界区
    with eng.lock:
        tick_holding.set()
        reset_started.wait()
        boxes["tick"] = eng.tick()  # 走完整公开路径：推进+序号+快照（seq=1）


def reset_thread():
    tick_holding.wait()
    reset_started.set()
    boxes["reset"] = eng.reset()  # 阻塞到 tick 释放锁；内部 seq+1、开新一轮


th1 = threading.Thread(target=tick_thread)
th2 = threading.Thread(target=reset_thread)
th1.start()
th2.start()
th1.join()
th2.join()

ts = boxes["tick"]
rs = boxes["reset"]
check("交错场景：tick 请求返回第 1 轮第 1 拍（不是复位后的 0 拍）",
      (ts["epoch"], ts["beat"]) == (1, 1), detail=str((ts["epoch"], ts["beat"])))
check("交错场景：复位请求返回第 2 轮第 0 拍",
      (rs["epoch"], rs["beat"]) == (2, 0), detail=str((rs["epoch"], rs["beat"])))
check("交错场景：两个响应的操作序号体现真实先后（tick=1，复位=2）",
      ts["seq"] == 1 and rs["seq"] == 2, detail=str((ts["seq"], rs["seq"])))
check("交错后引擎处于新一轮第 0 拍", (eng.epoch, eng.beat) == (2, 0))
check("tick 快照保留第 1 轮的完整收包记录（复位没有清掉它）",
      any(p["beat"] == 1 for p in ts["packets"]))
# 引擎复位后，其当前状态已属于新一轮，与已返回的旧快照无关
check("引擎当前日志已切到新一轮（旧快照不受影响）",
      all(e["beat"] == 0 for e in eng.snapshot()["events"]))
check("复位快照是全新一轮：只有第 0 拍初始化事件、无任何探测包",
      all(e["beat"] == 0 for e in rs["events"]) and rs["packets"] == [])

# ---------------------------------------------------------------------------
# 3. 高频 tick/reset 混合并发：线性化必须是合法的“推进/复位”序列
# ---------------------------------------------------------------------------
eng = Engine()
results = []
results_lock = threading.Lock()
barrier = threading.Barrier(6)


def worker(kind):
    barrier.wait()
    for _ in range(20):
        if kind == "tick":
            s = eng.tick()
        else:
            s = eng.reset()
        with results_lock:
            results.append((kind, s))


ts = [threading.Thread(target=worker, args=("tick",)) for _ in range(4)] + \
     [threading.Thread(target=worker, args=("reset",)) for _ in range(2)]
for t in ts:
    t.start()
for t in ts:
    t.join()

# 按轮次分组：每一轮内 tick 拍号从 1 连续不重复；轮次号本身连续。
# 注意复位与后续 tick 的快照 epoch 相同（复位开轮，tick 留在该轮）。
by_epoch = {}
for kind, s in results:
    by_epoch.setdefault(s["epoch"], []).append((kind, s))
epochs = sorted(by_epoch)
# 复位可能先于任何 tick 执行，因此能观察到的首轮不一定是第 1 轮；
# 不变量是“观察到的轮次连续无跳号”，且复位总数与轮次增量对得上。
total_resets = sum(1 for kind, _ in results if kind == "reset")
check("混合并发轮次连续递增、无跳号",
      epochs == list(range(epochs[0], epochs[-1] + 1)), detail=str(epochs))
check("轮次数与复位次数一致（每次复位恰好开一轮）",
      epochs[-1] == 1 + total_resets,
      detail=f"last={epochs[-1]} resets={total_resets}")
ok = True
detail = ""
for ep, items in by_epoch.items():
    tick_beats = sorted(s["beat"] for kind, s in items if kind == "tick")
    reset_beats = [s["beat"] for kind, s in items if kind == "reset"]
    if tick_beats != list(range(1, len(tick_beats) + 1)):
        ok, detail = False, f"epoch {ep} tick beats {tick_beats}"
        break
    if any(b != 0 for b in reset_beats):
        ok, detail = False, f"epoch {ep} reset beats {reset_beats}"
        break
    # 每个快照自报的 epoch 必须与分组一致
    if any(s["epoch"] != ep for kind, s in items):
        ok, detail = False, f"epoch {ep} 自报轮次不一致"
        break
check("每轮内 tick 拍号 1..N 不重复、复位快照均为该轮第 0 拍", ok, detail=detail)
# 操作序号全局唯一、连续（起点可能大于 1：本用例之前的场景已消耗序号）
all_seqs = sorted(s["seq"] for _, s in results)
check("混合并发全部变更的操作序号唯一且连续（线性化无丢失）",
      all_seqs == list(range(all_seqs[0], all_seqs[-1] + 1)),
      detail=f"n={len(results)} range={all_seqs[0]}..{all_seqs[-1]}")
check("混合并发结束后引擎轮次与快照轮次一致",
      eng.epoch == epochs[-1] and eng.snapshot()["epoch"] == eng.epoch)

# ---------------------------------------------------------------------------
# 4. 题目主场景：D1 退 G1 后两标签页并发推进，两份快照各自可独立核对
# ---------------------------------------------------------------------------
eng = Engine()
eng.leave("D1", "G1")
barrier = threading.Barrier(2)
pair = []
pair_lock = threading.Lock()


def tab():
    barrier.wait()
    with pair_lock:
        pair.append(eng.tick())


ts = [threading.Thread(target=tab) for _ in range(2)]
for t in ts:
    t.start()
for t in ts:
    t.join()
pair.sort(key=lambda s: s["beat"])
s1, s2 = pair
q1 = [q for q in s1["queries"] if q["beat"] == 1 and q["port"] == "P1"]
check("第1拍快照：P1 恰好一次 G1 组成员查询（退组触发）",
      len(q1) == 1 and q1[0]["scope"] == "G1" and q1[0]["reason"] == "leave",
      detail=str(q1))
check("第1拍快照：P1/G1 处于 pending 且本拍仍实收 G1 探测包",
      s1["matrix"]["P1"]["G1"]["state"] == "pending"
      and any(p["beat"] == 1 and p["port"] == "P1" and p["group"] == "G1"
              for p in s1["packets"]))
check("第1拍快照：含 D1 退组事件与交换机查询事件",
      any(e["beat"] == 1 and e["kind"] == "leave" and e["actor"] == "D1"
          and e["group"] == "G1" for e in s1["events"])
      and any(e["beat"] == 1 and e["kind"] == "query" and e["port"] == "P1"
              for e in s1["events"]))
rep2 = [e for e in s2["events"]
        if e["beat"] == 2 and e["kind"] == "report"
        and e["port"] == "P1" and e["group"] == "G1"]
check("第2拍快照：D2（编号最小的在组成员）应答 G1 成员报告",
      len(rep2) == 1 and rep2[0]["actor"] == "D2", detail=str(rep2))
check("第2拍快照：P1/G1 恢复 on 且本拍继续收包",
      s2["matrix"]["P1"]["G1"]["state"] == "on"
      and any(p["beat"] == 2 and p["port"] == "P1" and p["group"] == "G1"
              for p in s2["packets"]))
check("两份快照互不串数据：第1拍快照里没有第2拍事件",
      all(e["beat"] <= 1 for e in s1["events"]))

# ---------------------------------------------------------------------------
# 5. 排队操作（join/leave/query）返回的也是请求完成时刻的原子快照
# ---------------------------------------------------------------------------
eng = Engine()
s = eng.manual_query("P1", ALL_GROUPS)
check("手工查询入队快照拍号不变（仍为第 1 轮第 0 拍）且能看到排队数",
      (s["epoch"], s["beat"]) == (1, 0) and len(s["queued_ops"]) == 1)
s = eng.join("D3", "G1")
check("继续入队：快照仍为第 0 拍、排队数为 2、操作序号递增",
      s["beat"] == 0 and len(s["queued_ops"]) == 2 and s["seq"] == 2)
s = eng.tick()
check("下一拍快照：两个排队操作同拍生效，拍号为 1",
      s["beat"] == 1 and s["queued_ops"] == []
      and any(q["beat"] == 1 and q["port"] == "P1" and q["scope"] == "ALL"
              for q in s["queries"])
      and s["matrix"]["P2"]["G1"]["state"] == "on")

print()
if FAILURES:
    print(f"共 {len(FAILURES)} 项失败：")
    for f in FAILURES:
        print(" -", f)
    sys.exit(1)
print("并发测试全部通过 ✔")
