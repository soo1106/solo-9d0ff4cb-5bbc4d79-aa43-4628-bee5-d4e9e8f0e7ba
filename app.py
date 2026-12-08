#!/usr/bin/env python3
"""块盘演练:两条模拟链路共用一个本地盘文件。

演示要点:
- 网页选链路(路径)和块号写入数据,可暂扣或放行写入;
- 随时发起刷盘:发起时已受理(序号 <= 边界)的每笔写入,须已同步到盘文件,
  或被同块后来受理且已同步的写入覆盖,刷盘才报成功;
- 刷盘发起后受理的写入不拖住本轮刷盘;
- 迟到的旧写放行时,若同块已有更新的数据落盘,则丢弃,不得回盖;
- 网页可读取真实盘面(直接从盘文件读出),并显示刷盘结果与仍在等待的写入。
"""
import os
import threading
import time

from flask import Flask, jsonify, render_template, request

DISK_FILE = os.environ.get("DISK_FILE", "/data/disk.img")
BLOCK_SIZE = int(os.environ.get("BLOCK_SIZE", "512"))
NUM_BLOCKS = int(os.environ.get("NUM_BLOCKS", "64"))
LINKS = ("link-a", "link-b")

app = Flask(__name__)
lock = threading.RLock()

STATE = {
    "next_seq": 1,                        # 下一个受理序号(全局递增)
    "writes": [],                         # 全部写入记录(HELD/SYNCED/COVERED)
    "block_seq": [0] * NUM_BLOCKS,        # 每块已落盘的最高受理序号
    "gate": {name: False for name in LINKS},  # True = 链路闸门暂扣中
    "flush": None,                        # 进行中的刷盘
    "flush_history": [],                  # 已完成的刷盘(新的在前)
    "next_flush_id": 1,
    "log": [],
}


def now():
    return time.time()


def ts(t):
    return time.strftime("%H:%M:%S", time.localtime(t))


def log_event(msg):
    STATE["log"].append({"t": ts(now()), "msg": msg})
    del STATE["log"][:-100]


def ensure_disk():
    """盘文件不存在则创建为零盘;已存在则保留真实盘面,只补齐长度。"""
    os.makedirs(os.path.dirname(DISK_FILE) or ".", exist_ok=True)
    size = BLOCK_SIZE * NUM_BLOCKS
    if not os.path.exists(DISK_FILE):
        with open(DISK_FILE, "wb") as f:
            f.truncate(size)
    elif os.path.getsize(DISK_FILE) < size:
        with open(DISK_FILE, "ab") as f:
            f.truncate(size)


def preview(text, n=24):
    return text if len(text) <= n else text[:n] + "…"


def write_public(w):
    return {
        "seq": w["seq"],
        "link": w["link"],
        "block": w["block"],
        "data": preview(w["data"]),
        "state": w["state"],
        "accepted_at": ts(w["accepted_at"]),
        "note": w.get("note", ""),
    }


def flush_blocking(fl):
    """本轮刷盘仍在等待的写入:序号在边界内且仍被暂扣。"""
    return [w for w in STATE["writes"]
            if w["seq"] <= fl["frontier"] and w["state"] == "HELD"]


def flush_public(fl):
    d = {
        "id": fl["id"],
        "frontier": fl["frontier"],
        "state": fl["state"],
        "started_at": ts(fl["started_at"]),
        "blocking": [write_public(w) for w in
                     sorted(flush_blocking(fl), key=lambda x: x["seq"])]
        if fl["state"] == "OPEN" else [],
    }
    if fl.get("finished_at"):
        d["duration_s"] = round(fl["finished_at"] - fl["started_at"], 1)
    return d


def update_flush():
    """边界内已无暂扣写(均已同步或被覆盖)则本轮刷盘成功。"""
    fl = STATE["flush"]
    if fl and fl["state"] == "OPEN" and not flush_blocking(fl):
        fl["state"] = "DONE"
        fl["finished_at"] = now()
        STATE["flush_history"].insert(0, fl)
        del STATE["flush_history"][10:]
        STATE["flush"] = None
        log_event(
            f"刷盘 #{fl['id']} 成功:序号<={fl['frontier']} 的写入均已落盘或被覆盖,"
            f"耗时 {fl['finished_at'] - fl['started_at']:.1f}s")


def apply_write(w):
    """放行一笔写入。迟到旧写直接丢弃;否则落盘并覆盖同块更旧的暂扣写。须持锁调用。"""
    b = w["block"]
    head = STATE["block_seq"][b]
    if w["seq"] <= head:
        # 同块已有更新的数据落盘,迟到旧写不得回盖
        w["state"] = "COVERED"
        w["resolved_at"] = now()
        w["note"] = f"迟到旧写:块 {b} 已落盘序号 {head},本笔丢弃"
        log_event(f"写入 #{w['seq']}(块{b})是迟到旧写,块上已有序号 {head},丢弃")
        update_flush()
        return
    payload = w["data"].encode("utf-8", "replace")[:BLOCK_SIZE]
    with open(DISK_FILE, "r+b") as f:
        f.seek(b * BLOCK_SIZE)
        f.write(payload.ljust(BLOCK_SIZE, b"\x00"))
        f.flush()
        os.fsync(f.fileno())
    STATE["block_seq"][b] = w["seq"]
    w["state"] = "SYNCED"
    w["resolved_at"] = now()
    w["note"] = (w["note"] + ";" if w["note"] else "") + "已同步到盘文件"
    log_event(f"写入 #{w['seq']}({w['link']} 块{b})已同步到盘文件")
    # 同块更旧的暂扣写被本笔覆盖,无需再落盘
    for o in STATE["writes"]:
        if o["state"] == "HELD" and o["block"] == b and o["seq"] < w["seq"]:
            o["state"] = "COVERED"
            o["resolved_at"] = now()
            o["note"] = f"被同块后来受理的序号 {w['seq']} 覆盖"
            log_event(f"暂扣写入 #{o['seq']}(块{b})被同块序号 {w['seq']} 覆盖,免除落盘")
    update_flush()


def prune_writes():
    """记录条数封顶,暂扣中的写永不清理。"""
    ws = STATE["writes"]
    excess = len(ws) - 300
    if excess <= 0:
        return
    kept = []
    for w in ws:
        if excess > 0 and w["state"] != "HELD":
            excess -= 1
            continue
        kept.append(w)
    STATE["writes"] = kept


# ---------------- 页面 ----------------

@app.route("/")
def index():
    return render_template("index.html", links=LINKS,
                           num_blocks=NUM_BLOCKS, block_size=BLOCK_SIZE)


# ---------------- API ----------------

@app.post("/api/write")
def api_write():
    body = request.get_json(force=True, silent=True) or {}
    link = body.get("link")
    data = body.get("data", "")
    mode = body.get("mode", "direct")
    if link not in LINKS:
        return jsonify({"ok": False, "msg": "未知链路"}), 400
    try:
        block = int(body.get("block"))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "msg": "块号须为整数"}), 400
    if not 0 <= block < NUM_BLOCKS:
        return jsonify({"ok": False, "msg": f"块号须在 0~{NUM_BLOCKS - 1} 之间"}), 400
    if not isinstance(data, str) or not data:
        return jsonify({"ok": False, "msg": "数据不能为空"}), 400
    with lock:
        w = {"seq": STATE["next_seq"], "link": link, "block": block,
             "data": data, "state": "HELD", "accepted_at": now(), "note": ""}
        STATE["next_seq"] += 1
        STATE["writes"].append(w)
        prune_writes()
        if len(data.encode("utf-8", "replace")) > BLOCK_SIZE:
            w["note"] = f"超过块长 {BLOCK_SIZE} 字节,落盘时截断;"
        if mode == "hold":
            w["note"] += "提交时暂扣"
            log_event(f"写入 #{w['seq']}({link} 块{block})已受理,按请求暂扣")
        elif STATE["gate"][link]:
            w["note"] += "链路闸门暂扣中"
            log_event(f"写入 #{w['seq']}({link} 块{block})已受理,链路闸门暂扣")
        else:
            log_event(f"写入 #{w['seq']}({link} 块{block})已受理,直接下发")
            apply_write(w)
        update_flush()
        return jsonify({"ok": True, "write": write_public(w)})


@app.post("/api/release/<int:seq>")
def api_release(seq):
    with lock:
        w = next((x for x in STATE["writes"] if x["seq"] == seq), None)
        if w is None:
            return jsonify({"ok": False, "msg": "写入不存在"}), 404
        if w["state"] != "HELD":
            return jsonify({"ok": False, "msg": "该写入不在暂扣队列"}), 409
        log_event(f"放行写入 #{w['seq']}({w['link']} 块{w['block']})")
        apply_write(w)
        return jsonify({"ok": True, "write": write_public(w)})


@app.post("/api/release_all")
def api_release_all():
    with lock:
        held = [w for w in STATE["writes"] if w["state"] == "HELD"]
        for w in held:
            apply_write(w)
        if held:
            log_event(f"全部放行:{len(held)} 笔暂扣写入已处理")
        return jsonify({"ok": True, "count": len(held)})


@app.post("/api/gate/<link>")
def api_gate(link):
    if link not in LINKS:
        return jsonify({"ok": False, "msg": "未知链路"}), 404
    body = request.get_json(force=True, silent=True) or {}
    held = bool(body.get("held"))
    with lock:
        STATE["gate"][link] = held
        log_event(f"链路 {link} 闸门:{'暂扣,新写入将排队' if held else '放行'}")
        return jsonify({"ok": True, "link": link, "held": held})


@app.post("/api/flush")
def api_flush():
    with lock:
        update_flush()
        if STATE["flush"] is not None:
            return jsonify({"ok": False, "msg": "已有进行中的刷盘",
                            "flush": flush_public(STATE["flush"])}), 409
        fl = {"id": STATE["next_flush_id"],
              "frontier": STATE["next_seq"] - 1,
              "started_at": now(), "state": "OPEN", "finished_at": None}
        STATE["next_flush_id"] += 1
        STATE["flush"] = fl
        log_event(f"发起刷盘 #{fl['id']}:序号<={fl['frontier']} 的已受理写入须落盘或被覆盖;"
                  f"之后受理的写入不阻塞本轮")
        update_flush()  # 无阻塞时立即成功
        return jsonify({"ok": True})


@app.get("/api/status")
def api_status():
    with lock:
        update_flush()
        held = sorted((w for w in STATE["writes"] if w["state"] == "HELD"),
                      key=lambda x: x["seq"])
        recent = sorted(STATE["writes"], key=lambda x: x["seq"], reverse=True)[:15]
        return jsonify({
            "ok": True,
            "meta": {"disk_file": DISK_FILE, "num_blocks": NUM_BLOCKS,
                     "block_size": BLOCK_SIZE, "next_seq": STATE["next_seq"]},
            "links": [{"name": n, "held": STATE["gate"][n]} for n in LINKS],
            "held": [write_public(w) for w in held],
            "flush": flush_public(STATE["flush"]) if STATE["flush"] else None,
            "last_flush": (flush_public(STATE["flush_history"][0])
                           if STATE["flush_history"] else None),
            "recent": [write_public(w) for w in recent],
            "log": STATE["log"][-30:][::-1],
        })


@app.get("/api/disk")
def api_disk():
    """读取真实盘面:直接从盘文件读出非零块。"""
    with lock:
        blocks = []
        with open(DISK_FILE, "rb") as f:
            for b in range(NUM_BLOCKS):
                f.seek(b * BLOCK_SIZE)
                raw = f.read(BLOCK_SIZE)
                if any(raw):
                    text = raw.split(b"\x00")[0].decode("utf-8", "replace")
                    blocks.append({
                        "block": b,
                        "seq": STATE["block_seq"][b],
                        "used": len(raw.rstrip(b"\x00")),
                        "text": text[:64],
                    })
        return jsonify({"ok": True, "read_at": ts(now()), "blocks": blocks})


@app.post("/api/reset")
def api_reset():
    """清零盘面与全部状态,重新开始一轮演练。"""
    with lock:
        STATE["writes"] = []
        STATE["block_seq"] = [0] * NUM_BLOCKS
        STATE["next_seq"] = 1
        STATE["flush"] = None
        STATE["flush_history"] = []
        STATE["next_flush_id"] = 1
        STATE["gate"] = {n: False for n in LINKS}
        with open(DISK_FILE, "r+b") as f:
            f.truncate(0)
            f.truncate(BLOCK_SIZE * NUM_BLOCKS)
            f.flush()
            os.fsync(f.fileno())
        log_event("演练重置:盘面清零,序号归一")
        return jsonify({"ok": True})


ensure_disk()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "5000")),
            threaded=True)
