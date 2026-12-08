#!/usr/bin/env python3
"""块盘演练:两条模拟链路共用一个本地盘文件。

演示要点:
- 网页选链路(路径)和块号写入数据,可暂扣或放行写入;
- 随时发起刷盘:发起时已受理(序号 <= 边界)的每笔写入,须已同步到盘文件,
  或被同块后来受理且已同步的写入覆盖,刷盘才报成功;
- 刷盘发起后受理的写入不拖住本轮刷盘;
- 迟到的旧写放行时,若同块已有更新的数据落盘,则丢弃,不得回盖;
- 网页可读取真实盘面(直接从盘文件读出),并显示刷盘结果与仍在等待的写入。

顺序写区(故障日志):
- 盘尾另辟 LOG_BLOCKS 个块作顺序写区,两条链路只能追加、不能选块;
- 一笔追加在 fsync 成功后才占用下一个空块,失败/暂停不占块;
- 两条链路争最后一块时,全局锁串行化"检查-落盘-推进",最多一笔成功;
- 追加可暂扣(沿用闸门/放行),也可停在落盘前再选择继续或模拟失败;
- 失败的追加可重试;成功日志始终从顺序写区首块连续排列;
- 同一次运行中重复放行已同步的日志,只返回原块号,不重复占块;
- 容器重启后扫描顺序写区恢复已写日志,从下一空块续写;重置清空整盘。
"""
import json
import os
import threading
import time

from flask import Flask, jsonify, render_template, request

DISK_FILE = os.environ.get("DISK_FILE", "/data/disk.img")
BLOCK_SIZE = int(os.environ.get("BLOCK_SIZE", "512"))
NUM_BLOCKS = int(os.environ.get("NUM_BLOCKS", "64"))     # 普通块数量
LOG_BLOCKS = int(os.environ.get("LOG_BLOCKS", "4"))     # 盘尾顺序写区块数
TOTAL_BLOCKS = NUM_BLOCKS + LOG_BLOCKS                  # 盘总块数
LINKS = ("link-a", "link-b")
# 日志 JSON 包装要留足余量,消息超长直接拒收,保证整块放得下
MAX_LOG_MSG = BLOCK_SIZE - 128

app = Flask(__name__)
lock = threading.RLock()

STATE = {
    "next_seq": 1,                        # 下一个受理序号(全局递增)
    "writes": [],                         # 全部普通写入记录(HELD/SYNCED/COVERED)
    "block_seq": [0] * TOTAL_BLOCKS,      # 每块已落盘的最高受理序号
    "gate": {name: False for name in LINKS},  # True = 链路闸门暂扣中
    "flush": None,                        # 进行中的刷盘
    "flush_history": [],                  # 已完成的刷盘(新的在前)
    "next_flush_id": 1,
    # ---- 顺序写区(故障日志) ----
    "next_lid": 1,                        # 下一个日志追加序号
    "log_appends": [],                    # 日志追加记录(HELD/PAUSED/FAILED/SYNCED)
    "log_next": NUM_BLOCKS,               # 下一空日志块(块号)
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
    size = BLOCK_SIZE * TOTAL_BLOCKS
    if not os.path.exists(DISK_FILE):
        with open(DISK_FILE, "wb") as f:
            f.truncate(size)
    elif os.path.getsize(DISK_FILE) < size:
        with open(DISK_FILE, "ab") as f:
            f.truncate(size)


def recover_log_area():
    """重启恢复:扫描顺序写区,已写日志从首块连续排列,定位下一空块。须持锁调用。"""
    recovered = []
    next_free = NUM_BLOCKS
    with open(DISK_FILE, "rb") as f:
        for b in range(NUM_BLOCKS, TOTAL_BLOCKS):
            f.seek(b * BLOCK_SIZE)
            raw = f.read(BLOCK_SIZE)
            if not any(raw):
                break  # 成功日志保证连续,遇到空块即末尾
            text_raw = raw.split(b"\x00")[0].decode("utf-8", "replace")
            lid, link, msg = None, "unknown", text_raw
            try:
                obj = json.loads(text_raw)
                lid = obj.get("lid")
                link = obj.get("link", "unknown")
                msg = obj.get("msg", text_raw)
            except (ValueError, TypeError):
                pass
            recovered.append({"block": b, "lid": lid, "link": link, "msg": msg})
            next_free = b + 1
    STATE["log_next"] = next_free
    max_lid = 0
    for r in recovered:
        lid = r["lid"] if isinstance(r["lid"], int) else 0
        max_lid = max(max_lid, lid)
        STATE["log_appends"].append({
            "lid": lid or 0,
            "link": r["link"],
            "msg": r["msg"],
            "state": "SYNCED",
            "block": r["block"],
            "accepted_at": now(),
            "resolved_at": now(),
            "attempts": 1,
            "note": "容器重启后从盘面恢复",
            "recovered": True,
        })
    STATE["next_lid"] = max_lid + 1
    if recovered:
        blocks = "、".join(str(r["block"]) for r in recovered)
        log_event(f"重启恢复:顺序写区发现 {len(recovered)} 条已同步日志(块 {blocks}),"
                  f"从块 {next_free} 续写")
    else:
        log_event(f"重启恢复:顺序写区为空,从首块 {NUM_BLOCKS} 开始追加")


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


def append_public(a):
    return {
        "lid": a["lid"],
        "link": a["link"],
        "msg": preview(a["msg"], 40),
        "state": a["state"],
        "block": a["block"],
        "attempts": a["attempts"],
        "accepted_at": ts(a["accepted_at"]),
        "resolved_at": ts(a["resolved_at"]) if a.get("resolved_at") else None,
        "note": a.get("note", ""),
        "recovered": a.get("recovered", False),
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


def land_append(a):
    """把一笔日志追加真正落盘。须持锁调用。

    - 已同步:幂等返回原块号,不重复占块;
    - 顺序写区已满或落盘异常:置 FAILED,不推进空块指针;
    - 成功:fsync 后才推进 log_next,成功日志因此始终连续。
    """
    if a["state"] == "SYNCED":
        return a
    a["attempts"] += 1
    if STATE["log_next"] >= TOTAL_BLOCKS:
        a["state"] = "FAILED"
        a["resolved_at"] = now()
        a["note"] = f"顺序写区已满({LOG_BLOCKS} 块全占用),未占用任何块"
        log_event(f"日志追加 L#{a['lid']}({a['link']})失败:顺序写区已满,未占块")
        return a
    b = STATE["log_next"]
    payload = json.dumps(
        {"lid": a["lid"], "link": a["link"], "msg": a["msg"]},
        ensure_ascii=False).encode("utf-8")
    try:
        with open(DISK_FILE, "r+b") as f:
            f.seek(b * BLOCK_SIZE)
            f.write(payload.ljust(BLOCK_SIZE, b"\x00"))
            f.flush()
            os.fsync(f.fileno())
    except OSError as exc:
        a["state"] = "FAILED"
        a["resolved_at"] = now()
        a["note"] = f"落盘异常:{exc},未占用任何块"
        log_event(f"日志追加 L#{a['lid']}({a['link']})落盘异常:{exc}")
        return a
    # fsync 成功之后才占用该块、推进指针
    STATE["log_next"] = b + 1
    a["block"] = b
    a["state"] = "SYNCED"
    a["resolved_at"] = now()
    a["note"] = f"已同步到顺序写区块 {b}(第 {a['attempts']} 次尝试)"
    log_event(f"日志追加 L#{a['lid']}({a['link']})已同步到块 {b},"
              f"下一空块 {STATE['log_next']}")
    return a


# ---------------- 页面 ----------------

@app.route("/")
def index():
    return render_template("index.html", links=LINKS,
                           num_blocks=NUM_BLOCKS, block_size=BLOCK_SIZE,
                           log_blocks=LOG_BLOCKS, total_blocks=TOTAL_BLOCKS)


# ---------------- API:普通块写入 ----------------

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
        return jsonify({"ok": False,
                        "msg": f"普通块号须在 0~{NUM_BLOCKS - 1} 之间;"
                               f"块 {NUM_BLOCKS}~{TOTAL_BLOCKS - 1} 是顺序写区,"
                               f"请用故障日志追加"}), 400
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
        log_event(f"链路 {link} 闸门:{'暂扣,新写入/追加将排队' if held else '放行'}")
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


# ---------------- API:顺序写区故障日志 ----------------

@app.post("/api/append")
def api_append():
    """提交一笔故障日志追加。mode: direct(默认)/ hold(暂扣)/ break(停在落盘前)。"""
    body = request.get_json(force=True, silent=True) or {}
    link = body.get("link")
    msg = body.get("msg", "")
    mode = body.get("mode", "direct")
    if link not in LINKS:
        return jsonify({"ok": False, "msg": "未知链路"}), 400
    if not isinstance(msg, str) or not msg.strip():
        return jsonify({"ok": False, "msg": "故障日志内容不能为空"}), 400
    if len(msg.encode("utf-8")) > MAX_LOG_MSG:
        return jsonify({"ok": False,
                        "msg": f"日志过长,UTF-8 字节须 ≤ {MAX_LOG_MSG}(块长 {BLOCK_SIZE})"}), 400
    if mode not in ("direct", "hold", "break"):
        return jsonify({"ok": False, "msg": "mode 须为 direct/hold/break"}), 400
    with lock:
        a = {"lid": STATE["next_lid"], "link": link, "msg": msg,
             "state": "HELD", "block": None, "accepted_at": now(),
             "resolved_at": None, "attempts": 0, "note": "", "recovered": False}
        STATE["next_lid"] += 1
        STATE["log_appends"].append(a)
        if mode == "hold":
            a["note"] = "提交时暂扣,等待放行"
            log_event(f"日志追加 L#{a['lid']}({link})已受理,按请求暂扣")
        elif mode == "break":
            a["state"] = "PAUSED"
            a["note"] = "已停在落盘前,未占用任何块;可继续或模拟失败"
            log_event(f"日志追加 L#{a['lid']}({link})已停在落盘前(断点),未占块")
        elif STATE["gate"][link]:
            a["note"] = "链路闸门暂扣中,等待放行"
            log_event(f"日志追加 L#{a['lid']}({link})已受理,链路闸门暂扣")
        else:
            log_event(f"日志追加 L#{a['lid']}({link})已受理,直接落盘")
            land_append(a)
        return jsonify({"ok": True, "append": append_public(a),
                        "log_next": STATE["log_next"],
                        "log_free": TOTAL_BLOCKS - STATE["log_next"]})


def _find_append(lid):
    return next((a for a in STATE["log_appends"] if a["lid"] == lid), None)


@app.post("/api/log-release/<int:lid>")
def api_log_release(lid):
    """放行一笔暂扣的日志追加;对已同步的追加幂等,只返回原块号。"""
    with lock:
        a = _find_append(lid)
        if a is None:
            return jsonify({"ok": False, "msg": "日志追加不存在"}), 404
        if a["state"] == "SYNCED":
            log_event(f"重复放行 L#{lid}:该日志早已同步,只返回原块号 {a['block']}")
            return jsonify({"ok": True, "append": append_public(a),
                            "idempotent": True, "block": a["block"]})
        if a["state"] == "PAUSED":
            return jsonify({"ok": False,
                            "msg": "该追加停在落盘前,请用「继续落盘」或「模拟失败」"}), 409
        if a["state"] == "FAILED":
            return jsonify({"ok": False, "msg": "该追加已失败,请用「重试」"}), 409
        log_event(f"放行日志追加 L#{lid}({a['link']})")
        land_append(a)
        return jsonify({"ok": True, "append": append_public(a)})


@app.post("/api/log-release-all")
def api_log_release_all():
    """放行全部暂扣(HELD)日志;暂停/失败的不动。"""
    with lock:
        held = [a for a in STATE["log_appends"] if a["state"] == "HELD"]
        for a in held:
            land_append(a)
        if held:
            log_event(f"日志全部放行:{len(held)} 笔暂扣追加已处理")
        return jsonify({"ok": True, "count": len(held)})


@app.post("/api/log-continue/<int:lid>")
def api_log_continue(lid):
    """断点继续:把停在落盘前的追加真正落盘。"""
    with lock:
        a = _find_append(lid)
        if a is None:
            return jsonify({"ok": False, "msg": "日志追加不存在"}), 404
        if a["state"] != "PAUSED":
            return jsonify({"ok": False, "msg": "该追加不在落盘前暂停状态"}), 409
        log_event(f"继续落盘日志追加 L#{lid}({a['link']})")
        land_append(a)
        return jsonify({"ok": True, "append": append_public(a)})


@app.post("/api/log-fail/<int:lid>")
def api_log_fail(lid):
    """模拟失败:暂停中的追加判失败,不占用任何块,之后可重试。"""
    with lock:
        a = _find_append(lid)
        if a is None:
            return jsonify({"ok": False, "msg": "日志追加不存在"}), 404
        if a["state"] != "PAUSED":
            return jsonify({"ok": False, "msg": "该追加不在落盘前暂停状态"}), 409
        a["state"] = "FAILED"
        a["resolved_at"] = now()
        a["attempts"] += 1
        a["note"] = "模拟失败:未落盘,未占用任何块,可重试"
        log_event(f"日志追加 L#{lid}({a['link']})模拟失败,未占块,等待重试")
        return jsonify({"ok": True, "append": append_public(a)})


@app.post("/api/log-retry/<int:lid>")
def api_log_retry(lid):
    """重试一笔失败的追加;若已同步则幂等返回原块号。"""
    with lock:
        a = _find_append(lid)
        if a is None:
            return jsonify({"ok": False, "msg": "日志追加不存在"}), 404
        if a["state"] == "SYNCED":
            return jsonify({"ok": True, "append": append_public(a),
                            "idempotent": True, "block": a["block"]})
        if a["state"] != "FAILED":
            return jsonify({"ok": False, "msg": "该追加不在失败状态,无需重试"}), 409
        log_event(f"重试日志追加 L#{lid}({a['link']})")
        land_append(a)
        return jsonify({"ok": True, "append": append_public(a)})


# ---------------- API:状态与盘面 ----------------

@app.get("/api/status")
def api_status():
    with lock:
        update_flush()
        held = sorted((w for w in STATE["writes"] if w["state"] == "HELD"),
                      key=lambda x: x["seq"])
        recent = sorted(STATE["writes"], key=lambda x: x["seq"], reverse=True)[:15]
        appends = STATE["log_appends"]
        held_logs = sorted((a for a in appends if a["state"] == "HELD"),
                           key=lambda x: x["lid"])
        paused_logs = sorted((a for a in appends if a["state"] == "PAUSED"),
                             key=lambda x: x["lid"])
        failed_logs = sorted((a for a in appends if a["state"] == "FAILED"),
                             key=lambda x: x["lid"])
        recent_logs = sorted(appends, key=lambda x: x["lid"], reverse=True)[:15]
        return jsonify({
            "ok": True,
            "meta": {"disk_file": DISK_FILE, "num_blocks": NUM_BLOCKS,
                     "log_blocks": LOG_BLOCKS, "total_blocks": TOTAL_BLOCKS,
                     "block_size": BLOCK_SIZE, "next_seq": STATE["next_seq"],
                     "log_first_block": NUM_BLOCKS,
                     "log_next": STATE["log_next"],
                     "log_free": TOTAL_BLOCKS - STATE["log_next"]},
            "links": [{"name": n, "held": STATE["gate"][n]} for n in LINKS],
            "held": [write_public(w) for w in held],
            "flush": flush_public(STATE["flush"]) if STATE["flush"] else None,
            "last_flush": (flush_public(STATE["flush_history"][0])
                           if STATE["flush_history"] else None),
            "recent": [write_public(w) for w in recent],
            "held_logs": [append_public(a) for a in held_logs],
            "paused_logs": [append_public(a) for a in paused_logs],
            "failed_logs": [append_public(a) for a in failed_logs],
            "recent_logs": [append_public(a) for a in recent_logs],
            "log": STATE["log"][-30:][::-1],
        })


@app.get("/api/disk")
def api_disk():
    """读取真实盘面:直接从盘文件读出非零块,普通块与顺序写区分开标注。"""
    with lock:
        blocks = []
        with open(DISK_FILE, "rb") as f:
            for b in range(TOTAL_BLOCKS):
                f.seek(b * BLOCK_SIZE)
                raw = f.read(BLOCK_SIZE)
                if not any(raw):
                    continue
                used = len(raw.rstrip(b"\x00"))
                if b >= NUM_BLOCKS:
                    text_raw = raw.split(b"\x00")[0].decode("utf-8", "replace")
                    lid, link, msg = None, "unknown", text_raw
                    try:
                        obj = json.loads(text_raw)
                        lid = obj.get("lid")
                        link = obj.get("link", "unknown")
                        msg = obj.get("msg", text_raw)
                    except (ValueError, TypeError):
                        pass
                    blocks.append({"block": b, "area": "log", "used": used,
                                   "text": preview(msg, 64), "link": link,
                                   "lid": lid, "seq": 0})
                else:
                    text = raw.split(b"\x00")[0].decode("utf-8", "replace")
                    blocks.append({"block": b, "area": "data",
                                   "seq": STATE["block_seq"][b], "used": used,
                                   "text": text[:64], "link": None, "lid": None})
        return jsonify({"ok": True, "read_at": ts(now()), "blocks": blocks,
                        "log_first_block": NUM_BLOCKS,
                        "log_next": STATE["log_next"]})


@app.post("/api/reset")
def api_reset():
    """清零盘面(含顺序写区)与全部状态,重新开始一轮演练。"""
    with lock:
        STATE["writes"] = []
        STATE["block_seq"] = [0] * TOTAL_BLOCKS
        STATE["next_seq"] = 1
        STATE["flush"] = None
        STATE["flush_history"] = []
        STATE["next_flush_id"] = 1
        STATE["gate"] = {n: False for n in LINKS}
        STATE["log_appends"] = []
        STATE["next_lid"] = 1
        STATE["log_next"] = NUM_BLOCKS
        with open(DISK_FILE, "r+b") as f:
            f.truncate(0)
            f.truncate(BLOCK_SIZE * TOTAL_BLOCKS)
            f.flush()
            os.fsync(f.fileno())
        log_event("演练重置:整盘(含顺序写区)清零,序号归一")
        return jsonify({"ok": True})


ensure_disk()
with lock:
    recover_log_area()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "5000")),
            threaded=True)
