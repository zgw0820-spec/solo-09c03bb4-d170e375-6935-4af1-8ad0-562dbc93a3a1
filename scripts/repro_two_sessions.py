#!/usr/bin/env python3
"""并发复现：重启后「正在收片的场次」不能等「旧场次」的 WAL 恢复。

两场录音的磁盘状态（``--prepare`` 直接写 WAL，或 ``--seed`` 经 HTTP 播种）：

- ``old_20261207``（旧场次）：双轨 1–12（故意缺 R:9，只剩 L:9 未配对）、
  外加一条写到一半的尾记录（模拟断电）。
- ``live_20261208``（正在收片）：第 1–6 段双轨已确认。

重启服务后，旧场次第一次被访问才开始恢复。复现脚本先打开旧场次（恢复
较慢），紧接着并发：

  · 对正在收片的场次补传第 7、8 段（新片）
  · 对正在收片的场次点播第 1 段（已有双轨片段）
  · 对正在收片的场次查询状态
  · 对旧场次查询 / 点播 / 补传旧片（允许 503 稍后重试或等待恢复）

断言（服务端 ``X-Server-Time`` 口径，不用客户端时钟）：

  · 正在收片场次的新片回执全部 201 stored（落盘后才回执），
    且每个回执的服务端时间早于旧场次恢复完成时间；
  · 正在收片场次的点播 200 audio/wav，覆盖第 1–6 段，
    且响应服务端时间早于旧场次恢复完成时间；
  · 旧场次恢复期间对它的请求快速 503 + Retry-After（不拖住别的会话）；
  · 恢复完成后旧场次：双轨 1–12 找回、半写尾丢弃、L:9 未配对仍在、
    点播正常、补片 201、重送 200 duplicate、冲突 409。

用法见 README；退出码非 0 表示断言失败。
"""

import argparse
import concurrent.futures
import json
import os
import sys
import threading
import time
import urllib.error

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import repro_common as rc  # noqa: E402

SEGMENT_BYTES = 32000  # 16000 Hz x 1 s x 2 bytes, the documented default spec
OLD = "old_20261207"
LIVE = "live_20261208"
OLD_SEGMENTS = range(1, 13)
LIVE_PRELOADED = range(1, 7)     # 重启前已确认
LIVE_NEW = (7, 8)                # 重启后正在收的新片
OLD_UNPAIRED = 9                 # 只有 L 的单轨
OLD_PATCH = ("R", 9)             # 恢复完成后再补的旧片（原来只有 L:9）

failures = []


def check(cond, msg):
    print(f"  [{'PASS' if cond else 'FAIL'}] {msg}")
    if not cond:
        failures.append(msg)


def read(path):
    with open(path, "rb") as f:
        return f.read()


# ---------------------------------------------------------------- prepare
def prepare_direct(data_dir, bulk=0):
    """用 WAL 层直接造两场的持久磁盘状态（含一条半写尾）。

    ``bulk`` 给旧场次多写一些真实记录（段号 100 起），这样它的恢复
    本身就要扫描很久，不依赖调试延时也能观察到并发。
    """
    sys.path.insert(0, os.path.join(rc.HERE, "..", "app"))
    from store import SegmentStore

    os.makedirs(data_dir, exist_ok=True)
    old = SegmentStore(os.path.join(data_dir, OLD), SEGMENT_BYTES)
    old.open()
    for s in OLD_SEGMENTS:
        for t, tr in (("L", 0), ("R", 1)):
            if t == "R" and s == OLD_UNPAIRED:
                continue
            old.put(tr, s, rc.sample_payload(t, s))
    if bulk:
        filler = rc.sample_payload("L", 1)
        for i in range(bulk):
            old.put(i % 2, 100 + i, filler)
    # 把一条「已开始写、没写完」的记录追加到尾部，不经过 append()，
    # 效果等同于断电前只写了一半。必须在 WAL 关闭前写，否则 close 后
    # 其他进程的 recover() 会先把它截掉。
    torn = old.wal.build_record(1, 90, rc.sample_payload("R", 1))[:30]
    with open(old.wal.path, "ab") as f:
        f.write(torn)
        f.flush()
        os.fsync(f.fileno())
    old.wal.close()

    live = SegmentStore(os.path.join(data_dir, LIVE), SEGMENT_BYTES)
    live.open()
    for s in LIVE_PRELOADED:
        for t, tr in (("L", 0), ("R", 1)):
            live.put(tr, s, rc.sample_payload(t, s))
    live.wal.close()
    print(f"prepare: {data_dir} 造好 {OLD}（含 {len(torn)} 字节半写尾、"
          f"缺 R:{OLD_UNPAIRED}）与 {LIVE}（双轨 1–6）")




# ----------------------------------------------------------------- verify
def verify(base, expect_slow, wait_bound):
    t0 = time.time()
    dbg = rc.get_debug_sessions(base)
    pre = dbg.get("sessions", {}).get(OLD, {})
    if pre.get("state") == "ready" or pre.get("finished_at"):
        print(f"注意：{OLD} 已恢复完成，无法再核对“早于恢复完成”。"
              f"本脚本是一次性复现，请重新 --prepare 并重启服务后立刻运行。")
        return None

    # 1) 先打开旧场次，触发（慢）恢复。
    old_first = rc.get_status(base, OLD)
    print(f"打开旧场次 -> {old_first['status']} 状态 "
          f"{json.loads(old_first['body']).get('state')}")

    # 2) 并发打两场请求；所有响应带服务端时间戳。
    def live_post(seq):
        return ("live POST %s:%d" % ("L", seq),
                rc.post_segment(base, LIVE, "L", seq,
                                rc.sample_payload("L", seq)))

    def live_mix():
        return ("live MIX start=1", rc.get_mix(base, LIVE, 1))

    def live_status():
        return ("live STATUS", rc.get_status(base, LIVE))

    def old_status():
        return ("old STATUS", rc.get_status(base, OLD))

    def old_mix():
        return ("old MIX start=1", rc.get_mix(base, OLD, 1))

    def old_patch():
        return ("old PATCH R:%d" % OLD_PATCH[1],
                rc.post_segment(base, OLD, *OLD_PATCH,
                                rc.sample_payload(*OLD_PATCH)))

    calls = [lambda s=seq: live_post(s) for seq in LIVE_NEW]
    calls += [live_mix, live_status, old_status, old_mix, old_patch]
    results = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(calls)) as ex:
        futs = [ex.submit(fn) for fn in calls]
        for f in futs:
            label, resp = f.result()
            results[label] = resp
            print(f"  {label}: {resp['status']}")

    # 3) 等旧场次恢复完成，取它自己的完成时间戳。
    deadline = time.time() + wait_bound
    while time.time() < deadline:
        st = rc.get_status(base, OLD)
        body = json.loads(st["body"])
        if body.get("state") == "ready":
            break
        time.sleep(0.05)
    else:
        raise TimeoutError(f"{OLD} 在 {wait_bound}s 内没有恢复完成")
    rec = body.get("recovery", {})
    finished_at = rec.get("finished_at")
    print(f"  旧场次恢复完成：{rec.get('duration_ms')} ms"
          f"（扫描 {rec.get('scan_ms')} ms），找回 {rec.get('recovered_records')} 条，"
          f"丢弃半写尾 {rec.get('recovered_truncated_bytes')} 字节，"
          f"finished_at={finished_at}")

    # 4) 正在收片场次：回执 / 点播必须早于旧场次恢复完成。
    live_labels = [k for k in results if k.startswith("live ")]
    for label in live_labels:
        r = results[label]
        check(r["status"] in (200, 201), f"{label} 得到正常结果")
    for label in [k for k in live_labels if k.startswith("live POST")]:
        r = results[label]
        body = json.loads(r["body"])
        check(r["status"] == 201 and body.get("status") == "stored",
              f"{label} 201 stored（实际 {r['status']} {body.get('status')}）")
    mix = results["live MIX start=1"]
    check(mix["status"] == 200 and
          mix["headers"].get("content-type", "").startswith("audio/wav"),
          "live 点播 200 audio/wav")
    check(mix["headers"].get("x-mix-start-segment") == "1" and
          int(mix["headers"].get("x-mix-end-segment", "0")) >= 6,
          "live 点播覆盖第 1–6 段双轨（%s–%s）" % (
              mix["headers"].get("x-mix-start-segment"),
              mix["headers"].get("x-mix-end-segment")))
    live_st = results["live STATUS"]
    check(json.loads(live_st["body"]).get("state") == "ready",
          "live 状态查询即时可用")

    if expect_slow and finished_at:
        for label in live_labels:
            ts = results[label]["server_time"]
            ok = ts is not None and ts < finished_at
            check(ok, f"{label} 服务端时间 {ts} 早于旧场次恢复完成 {finished_at}")
        for label in [k for k in results if k.startswith("old ")]:
            r = results[label]
            if label == "old STATUS":
                # status 是进度接口：恢复中也要立刻回 200，但不给轨列表
                body = json.loads(r["body"])
                check(r["status"] == 200 and body.get("state") != "ready"
                      and body.get("tracks") is None,
                      f"{label} 恢复期间即回 200 进度（实际 {r['status']}）")
            else:
                check(r["status"] == 503 and
                      r["headers"].get("retry-after") == "1",
                      f"{label} 恢复期间快速 503 + Retry-After"
                      f"（实际 {r['status']}）")
    elif expect_slow:
        print("  [SKIP] 旧场次没有慢恢复，跳过时序断言")

    # 5) 恢复完成后重试旧场次请求，核对内容完整性。
    st = rc.get_status(base, OLD)
    body = json.loads(st["body"])
    L, R = body["tracks"]["L"], body["tracks"]["R"]
    check(sorted(L)[:12] == list(range(1, 13)),
          "旧场次 L 轨 1–12 全部找回")
    check([s for s in R if s <= 12] == [s for s in OLD_SEGMENTS
                                        if s != OLD_UNPAIRED],
          f"旧场次 R 轨 1–12（除 R:{OLD_UNPAIRED}）找回")
    check(len(L) == len(set(L)) and len(R) == len(set(R)),
          f"恢复后索引无重复（L {len(L)} 段 / R {len(R)} 段）")
    check(OLD_UNPAIRED not in R and OLD_UNPAIRED in L,
          f"未配对单轨 L:{OLD_UNPAIRED} 跨重启仍在")

    check(rec.get("recovered_truncated_bytes", 0) > 0, "半写尾记录已丢弃")

    mix = rc.get_mix(base, OLD, 1)
    check(mix["status"] == 200, f"旧场次恢复后点播 200（实际 {mix['status']}）")
    check(int(mix["headers"].get("x-mix-end-segment", "0")) >= 8,
          "旧场次点播覆盖齐备前缀（%s–%s）" % (
              mix["headers"].get("x-mix-start-segment"),
              mix["headers"].get("x-mix-end-segment")))

    patch = rc.post_segment(base, OLD, *OLD_PATCH, rc.sample_payload(*OLD_PATCH))
    check(patch["status"] == 201 and
          json.loads(patch["body"]).get("status") == "stored",
          f"旧场次补片 R:{OLD_PATCH[1]} 落盘回执 201（实际 {patch['status']}）")
    check(int(rc.get_mix(base, OLD, 1)["headers"].get("x-mix-end-segment", "0"))
          >= 12, "补片后点播覆盖到第 12 段")

    dup = rc.post_segment(base, OLD, "L", 1, rc.sample_payload("L", 1))
    check(dup["status"] == 200 and
          json.loads(dup["body"]).get("status") == "duplicate",
          f"重送仍回 200 duplicate（实际 {dup['status']}）")
    bad = bytearray(rc.sample_payload("L", 2))
    bad[100:108] = b"\xff" * 8
    conflict = rc.post_segment(base, OLD, "L", 2, bytes(bad))
    check(conflict["status"] == 409,
          f"内容冲突仍回 409（实际 {conflict['status']}）")

    print(f"\n核验用时 {time.time() - t0:.2f}s（服务端时间口径）")
    return results


# -------------------------------------------------------------- seed (HTTP)
def _wait_session_ready(base, session, timeout, poll=0.2):
    """Rewrite of rc.wait_ready that tolerates 503/transient progress bodies."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = rc.get_status(base, session)
        body = json.loads(st["body"])
        if body.get("state") == "ready":
            return body
        time.sleep(poll)
    raise SystemExit(f"seed: {session} did not become ready in {timeout}s")


def seed_http(base, ready_timeout):
    """通过 HTTP 播种两场，并用 /debug/crash 写半条 WAL 后退出进程。

    这是 Docker Compose 下的标准流程：旧场次通过真实上传写入 WAL，
    最后一条记录写到一半后 os._exit，restart 策略拉起容器后再做恢复。

    注意 compose 演示里旧场次配了 ``DEBUG_SLOW_SESSION`` + 慢恢复延时，
    所以它**第一次被上传碰到的瞬间**就进入恢复，随后几秒内上传会拿到
    503。播种脚本按浏览器/SDK 的方式处理：503 时按 Retry-After 重试。
    """
    def post_retry(session, track, seq, payload, expect=(201,),
                   timeout=ready_timeout):
        deadline = time.time() + timeout
        delay = 0.25
        while time.time() < deadline:
            r = rc.post_segment(base, session, track, seq, payload)
            if r["status"] in expect:
                return r
            if r["status"] == 503:
                time.sleep(delay)
                delay = min(delay * 1.5, 1.0)
                continue
            raise SystemExit(
                f"seed: {session} {track}:{seq} -> {r['status']} "
                f"{r['body'][:160]}"
            )
        raise SystemExit(f"seed: {session} {track}:{seq} timed out")

    # 先播 live：它没有慢恢复，应立刻全部 201，作为“重启前已确认片段”。
    for s in LIVE_PRELOADED:
        for t in ("L", "R"):
            post_retry(LIVE, t, s, rc.sample_payload(t, s), timeout=30)

    # 再播 old：第一次上传触发慢恢复，之后按 Retry-After 重试直到完成。
    for s in OLD_SEGMENTS:
        for t in ("L", "R"):
            if t == "R" and s == OLD_UNPAIRED:
                continue
            post_retry(OLD, t, s, rc.sample_payload(t, s))

    # 重送 / 冲突规则在播种阶段也确认一次（此时 old 已 ready）。
    dup = rc.post_segment(base, OLD, "L", 1, rc.sample_payload("L", 1))
    if not (dup["status"] == 200 and
            json.loads(dup["body"])["status"] == "duplicate"):
        raise SystemExit(f"seed: duplicate check failed: {dup['status']}")
    bad = bytearray(rc.sample_payload("L", 2))
    bad[100:108] = b"\xff" * 8
    if rc.post_segment(base, OLD, "L", 2, bytes(bad))["status"] != 409:
        raise SystemExit("seed: conflict check failed")

    # 最后一条：写到一半（头 + 半个载荷）后 os._exit，模拟断电。
    # 该请求不会返回正常响应——进程直接退出，连接可能被重置。
    crash_url = (f"{base}/debug/crash?session={OLD}&track=R&seq=90&cut=30")
    try:
        rc._req("POST", crash_url, timeout=10)
    except (urllib.error.URLError, ConnectionError, OSError):
        pass  # 进程被杀，连接断开属于预期
    time.sleep(2.0)  # 等 restart 策略拉起
    print(f"seed: {LIVE} 双轨 1–6；{OLD} 双轨 1–12（缺 R:{OLD_UNPAIRED}）"
          f" + 半写尾 R:90（30 字节）")
    print("seed: 旧场次现在已带着半写尾；等 app 重启后运行 --verify。")




# ------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--base", default="http://127.0.0.1:8000")
    ap.add_argument("--data", default="data",
                    help="prepare 时直接写 WAL 的数据目录")
    ap.add_argument("--prepare", action="store_true",
                    help="直接写 WAL 造两场持久数据（服务须未运行或换数据目录）")
    ap.add_argument("--bulk", type=int, default=0,
                    help="prepare 时给旧场次额外追加多少真实记录（让恢复真变慢）")
    ap.add_argument("--seed", action="store_true",
                    help="通过 HTTP 播种两场并以断电方式退出（Compose 流程）")
    ap.add_argument("--ready-timeout", type=float, default=40.0,
                    help="seed 时等待慢恢复会话就绪的总时限")
    ap.add_argument("--verify", action="store_true")
    ap.add_argument("--no-slow", action="store_true",
                    help="旧场次并非慢恢复；跳过时序断言，只核对功能")
    ap.add_argument("--wait", type=float, default=90.0)
    args = ap.parse_args()

    if args.prepare:
        prepare_direct(args.data, args.bulk)
        return 0
    if args.seed:
        seed_http(args.base, args.ready_timeout)
        return 0
    if args.verify:
        verify(args.base, expect_slow=not args.no_slow, wait_bound=args.wait)
        if failures:
            print(f"\n{len(failures)} 项断言失败：")
            for m in failures:
                print("  -", m)
            return 1
        print("\n全部断言通过。")
        return 0
    ap.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
