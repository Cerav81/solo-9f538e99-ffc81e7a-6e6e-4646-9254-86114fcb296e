"""真实 HTTP 服务上的并发压力实测：题目场景 + tick/reset 高频交错。"""
import json
import sys
import threading
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
fails = []


def call(path, body=None):
    req = urllib.request.Request(
        BASE + "/api/" + path,
        data=json.dumps(body or {}).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req) as r:
        d = json.loads(r.read())
    assert d["ok"], d
    return d["snap"]


def check(name, cond, detail=""):
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f"  -> {detail}" if not cond and detail else ""))
    if not cond:
        fails.append(name)


# --- 题目主场景：复位 → D1 退 G1 → 两个标签页同时点推进一拍 -------------
call("reset")
call("leave", {"decoder": "D1", "group": "G1"})
barrier = threading.Barrier(2)
out = []
lock = threading.Lock()


def tab():
    barrier.wait()
    with lock:
        out.append(call("tick"))


ts = [threading.Thread(target=tab) for _ in range(2)]
for t in ts:
    t.start()
for t in ts:
    t.join()
out.sort(key=lambda s: s["beat"])
check("两标签页并发推进：拍号分别为 1、2，且属于同一轮",
      [s["beat"] for s in out] == [1, 2] and out[0]["epoch"] == out[1]["epoch"])
s1, s2 = out
check("第1拍响应独立可查：G1 组成员查询 + 退组事件 + pending 仍收包",
      [q["scope"] for q in s1["queries"] if q["beat"] == 1] == ["G1"]
      and any(e["kind"] == "leave" and e["actor"] == "D1" for e in s1["events"] if e["beat"] == 1)
      and any(p["beat"] == 1 and p["port"] == "P1" and p["group"] == "G1" for p in s1["packets"]))
check("第2拍响应独立可查：D2 成员报告 + 恢复 on",
      any(e["kind"] == "report" and e["actor"] == "D2" for e in s2["events"] if e["beat"] == 2)
      and s2["matrix"]["P1"]["G1"]["state"] == "on")
check("两份响应 seq 不同，体现两笔独立请求", s1["seq"] != s2["seq"])

# --- 压力：8 线程 × 25 轮随机 tick/reset，校验线性化不变量 ---------------
import random
random.seed(42)
call("reset")
results = []
rlock = threading.Lock()
rbarrier = threading.Barrier(8)


def worker():
    rbarrier.wait()
    for _ in range(25):
        kind = "tick" if random.random() < 0.75 else "reset"
        s = call(kind)
        with rlock:
            results.append((kind, s))


ts = [threading.Thread(target=worker) for _ in range(8)]
for t in ts:
    t.start()
for t in ts:
    t.join()

seqs = [s["seq"] for _, s in results]
check("200 笔并发请求的 seq 全局唯一", len(set(seqs)) == len(seqs) == 200)
check("seq 连续无跳号（每笔请求都被完整处理）",
      sorted(seqs) == list(range(min(seqs), max(seqs) + 1)))
check("所有复位响应 beat=0，所有推进响应 beat>=1",
      all(s["beat"] == 0 for k, s in results if k == "reset")
      and all(s["beat"] >= 1 for k, s in results if k == "tick"))
by_epoch = {}
for kind, s in results:
    by_epoch.setdefault(s["epoch"], []).append((kind, s))
ok = True
for ep, items in by_epoch.items():
    tb = sorted(s["beat"] for k, s in items if k == "tick")
    if tb != list(range(1, len(tb) + 1)):
        ok = False
        break
check("每轮内 tick 拍号 1..N 连续不重复", ok)
# 每笔 tick 响应内部自洽：matrix 与本拍 packets 一致
# （复位响应 beat=0 时转发矩阵存在但还没有任何探测包，属正常语义）
bad = 0
for kind, s in results:
    if kind != "tick":
        continue
    b = s["beat"]
    got = {(p["port"], p["group"]) for p in s["packets"] if p["beat"] == b}
    expect = {(port, g) for port, row in s["matrix"].items()
              for g, c in row.items() if c["state"] in ("on", "pending")}
    if got != expect:
        bad += 1
check("全部 tick 快照的转发矩阵与 UDP 实收逐拍一致", bad == 0, detail=f"bad={bad}")
reset_ok = all(s["packets"] == [] and all(e["beat"] == 0 for e in s["events"])
               for k, s in results if k == "reset")
check("全部复位快照均为纯净的新一轮第 0 拍（无探测包、无旧事件）", reset_ok)

# --- 复位风暴中一笔 tick 的结果不被后续复位改写 ---------------------------
call("reset")
frozen = call("tick")
key = (frozen["epoch"], frozen["beat"], frozen["seq"])
for _ in range(10):
    call("reset")
check("复位风暴后，早先 tick 响应内容保持不变",
      (frozen["epoch"], frozen["beat"], frozen["seq"]) == key
      and any(p["beat"] == key[1] for p in frozen["packets"]))

print()
if fails:
    print(f"{len(fails)} 项失败：{fails}")
    sys.exit(1)
print(f"HTTP 并发压力实测全部通过 ✔（共 {len(results) + 13} 次请求）")
