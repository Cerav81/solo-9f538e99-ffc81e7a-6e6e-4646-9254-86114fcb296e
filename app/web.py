"""Flask 路由：网页渲染 + 操作 JSON 接口。

每个变更接口直接返回该操作在引擎锁内生成的快照：多标签页并发点
「推进一拍」时各请求各走一拍、各回各拍；与复位交错时，已完成的
请求仍返回自己那一刻的（轮次, 拍号）快照。
"""

from __future__ import annotations

from flask import Flask, jsonify, render_template, request

from .engine import ALL_GROUPS, Engine, GROUPS, PORTS

app = Flask(__name__)
engine = Engine()


@app.get("/")
def index():
    return render_template("index.html", snap=engine.snapshot(),
                           groups=GROUPS, ports=PORTS, all_groups=ALL_GROUPS)


@app.post("/api/join")
def api_join():
    data = request.get_json(force=True)
    # 入队与快照在同一把锁内完成，返回的就是本次请求完成时刻的状态
    snap = engine.join(data["decoder"], data["group"])
    return jsonify(ok=True, snap=snap)


@app.post("/api/leave")
def api_leave():
    data = request.get_json(force=True)
    snap = engine.leave(data["decoder"], data["group"])
    return jsonify(ok=True, snap=snap)


@app.post("/api/query")
def api_query():
    data = request.get_json(force=True)
    snap = engine.manual_query(data["port"], data["scope"])
    return jsonify(ok=True, snap=snap)


@app.post("/api/tick")
def api_tick():
    # 推进与快照原子完成：并发请求各自拿到自己那拍的结果
    snap = engine.tick()
    return jsonify(ok=True, snap=snap)


@app.post("/api/reset")
def api_reset():
    # 复位开新一轮（epoch + 1），返回新一轮第 0 拍快照
    snap = engine.reset()
    return jsonify(ok=True, snap=snap)


@app.errorhandler(ValueError)
def handle_value_error(err):
    return jsonify(ok=False, error=str(err)), 400


if __name__ == "__main__":
    # 容器内监听所有网卡，端口由 compose / 环境变量决定；
    # 显式开多线程，保证两个标签页的并发请求能同时进入引擎锁排队
    app.run(host="0.0.0.0", port=8000, threaded=True)
