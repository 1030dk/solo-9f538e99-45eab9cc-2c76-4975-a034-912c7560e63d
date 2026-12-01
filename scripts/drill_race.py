#!/usr/bin/env python3 -I
"""竞态恢复专项演练：/reconfigure 等待对端回执期间执行 /restore。

覆盖矩阵（需求逐条对应）：
  延时 delay_stage ∈ {before_commit, after_commit}
  恢复发起端      ∈ {A, B}（从任一端 /restore 都恢复两端）
  恢复后新改配发起端 ∈ {A, B}（任一端确认恢复后可立即新改配）

每个用例断言：
  1. 等待窗口内 VLAN 30 带标签帧双向照常交付（A->B 与 B->A）；
  2. /restore 返回两端确认 PVID=10；
  3. 旧 /reconfigure 明确返回 success=false、phase=aborted_by_restore；
  4. 恢复后立即新改配 10->20 成功，且旧请求迟到回执后两端仍稳定 20；
  5. 迟到旧 rollback（fencing 令牌已失效）空操作，不改配置；
  6. 恢复/新改配后无标签帧按当前 PVID 正常归类。
另含两个引擎级 fencing 单测（迟到 commit 409、迟到 rollback 空操作）。

用法:
  python3 -I scripts/drill_race.py
  BASE=http://127.0.0.1:18000 python3 -I scripts/drill_race.py
"""

from __future__ import annotations

import os
import site
import sys
import threading
import time

for _p in site.getsitepackages() + [site.getusersitepackages()]:
    if os.path.isdir(_p) and _p not in sys.path:
        sys.path.append(_p)

import httpx

BASE = os.environ.get("BASE", "http://127.0.0.1:18000").rstrip("/")
PEER = "http://127.0.0.1:18001"
DELAY = 2.0
TIMEOUT = 30.0

PASS = "\033[32mPASS\033[0m"
FAIL = "\033[31mFAIL\033[0m"
results: list[tuple[bool, str]] = []


def check(cond: bool, msg: str, detail: str = "") -> None:
    results.append((bool(cond), msg))
    print(f"[{PASS if cond else FAIL}] {msg}" + (f"  -- {detail}" if detail and not cond else ""))


def pvid(c: httpx.Client, base: str) -> int:
    return c.get(base + "/config").json()["default_vlan"]


def find_delivered(frames: list[dict], fid: str) -> dict | None:
    matches = [f for f in frames if f["frame_id"] == fid and f["delivered_vlan"] is not None]
    return matches[-1] if matches else None


def engine_unit_tests() -> None:
    """不依赖网络的引擎 fencing 单测。"""
    print("\n===== 0. 引擎级 fencing 单测（迟到 commit/rollback 不得改动配置） =====")
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from app.switch import SwitchEngine, TransactionStale

    e = SwitchEngine("A", "127.0.0.1", 0, "127.0.0.1", 0)
    prep = e.prepare(30)
    stale_txid = prep["txid"]
    e.restore_pvid_10()  # 人工恢复，清退活动事务
    # 迟到的旧 commit：必须拒绝且不改 PVID
    try:
        e.commit(stale_txid)
        check(False, "迟到旧 commit 被 TransactionStale 拒绝")
    except TransactionStale:
        check(True, "迟到旧 commit 被 TransactionStale 拒绝")
    check(e.snapshot()["default_vlan"] == 10, "拒绝提交后 PVID 仍为 10")
    # 恢复后新改配成功
    new_txid = e.prepare(20)["txid"]
    e.commit(new_txid)
    check(e.snapshot()["default_vlan"] == 20, "恢复后新改配 10->20 成功")
    # 迟到的旧 rollback：空操作，20 不被打回 10
    rb = e.rollback(stale_txid)
    check(rb["applied"] is False and e.snapshot()["default_vlan"] == 20,
          "迟到旧 rollback 空操作，新配置 PVID=20 保持不变")
    # 活动事务自己的 rollback 正常生效
    tx = e.prepare(30)["txid"]
    rb2 = e.rollback(tx)
    check(rb2["applied"] is True and e.snapshot()["default_vlan"] == 10,
          "活动事务自身 rollback 正常恢复 PVID=10")


def run_case(c: httpx.Client, delay_stage: str, restore_from: str, newcfg_from: str) -> None:
    title = f"延时={delay_stage} /restore由{restore_from}发起 新改配由{newcfg_from}发起"
    print(f"\n===== 用例: {title} =====")
    c.post(BASE + "/reset", params={"clear_logs": "true"}).raise_for_status()
    # 先建立"已生效的配置 PVID=20"基线
    r = c.post(BASE + "/reconfigure", json={"new_pvid": 20}).json()
    check(r["success"], "前置：两端已改配 PVID=20", str(r.get("logs")))

    old_result: dict = {}

    def old_request() -> None:
        rr = c.post(
            BASE + "/reconfigure",
            json={"new_pvid": 30, "delay_stage": delay_stage, "delay_seconds": DELAY},
            timeout=TIMEOUT,
        )
        old_result["status"] = rr.status_code
        old_result["body"] = rr.json()

    t = threading.Thread(target=old_request)
    t.start()
    time.sleep(0.6)  # 等旧请求进入对端延时窗口

    # 1) 窗口内 VLAN 30 带标签帧双向交付（带标签帧不被控制面事务影响）
    f_ab = c.post(BASE + "/send-frame",
                  json={"sender": "A", "vlan": 30, "text": f"v30 A->B {title}"}).json()
    f_ba = c.post(BASE + "/send-frame",
                  json={"sender": "B", "vlan": 30, "text": f"v30 B->A {title}"}).json()
    time.sleep(0.3)
    rx_b = find_delivered(c.get(BASE + "/frames/peer").json(), f_ab["frame_id"])
    rx_a = find_delivered(c.get(BASE + "/frames").json(), f_ba["frame_id"])
    check(rx_b is not None and rx_b["delivered_vlan"] == 30 and rx_b["tagged"],
          f"[{delay_stage}] 等待窗口 VLAN30 A->B 照常带标签交付")
    check(rx_a is not None and rx_a["delivered_vlan"] == 30 and rx_a["tagged"],
          f"[{delay_stage}] 等待窗口 VLAN30 B->A 照常带标签交付")

    # 2) 从指定端发起 /restore
    restore_base = BASE if restore_from == "A" else PEER
    rr = c.post(restore_base + "/restore", timeout=15).json()
    check(rr.get("restored") is True
          and rr["confirmed_default_vlans"] == {"A": 10, "B": 10},
          f"/restore（由 {restore_from} 发起）返回两端确认 PVID=10", str(rr))
    check(pvid(c, BASE) == 10 and pvid(c, PEER) == 10,
          "恢复后实测两端 PVID 均为 10")

    # 3) 两端确认恢复后，从指定端立即发起新改配 10 -> 20（不等旧回执）
    newcfg_base = BASE if newcfg_from == "A" else PEER
    new = c.post(newcfg_base + "/reconfigure", json={"new_pvid": 20}, timeout=15).json()
    check(new["success"] and new["final_default_vlans"] == {"A": 20, "B": 20},
          f"恢复后由 {newcfg_from} 立即新改配成功，两端 PVID=20", str(new.get("logs")))

    # 4) 等旧请求结束：必须明确"已被恢复中止"，不能误报成功
    t.join()
    body = old_result.get("body", {})
    check(old_result.get("status") == 200 and body.get("success") is False
          and body.get("phase") == "aborted_by_restore",
          "旧请求明确返回已被恢复中止（success=false, aborted_by_restore）",
          str(body))
    check(pvid(c, BASE) == 20 and pvid(c, PEER) == 20,
          "旧请求迟到回执处理完后，两端仍稳定 PVID=20（未被打回 10/30）")

    # 5) 用旧 txid 直接打内部回滚接口：fencing 必须使其空操作
    old_txid = body.get("txid")
    if old_txid is not None:
        for base, label in ((BASE, "A"), (PEER, "B")):
            rb = c.post(base + "/internal/rollback", params={"txid": old_txid}).json()
            check(rb.get("applied") is False,
                  f"迟到旧 rollback 在 {label} 端被 fencing 忽略（applied=false）")
        check(pvid(c, BASE) == 20 and pvid(c, PEER) == 20,
              "迟到旧 rollback 后两端 PVID 仍为 20")

    # 6) 数据面复核：无标签帧按当前 PVID=20 归类；VLAN30 仍通行
    u = c.post(BASE + "/send-frame",
               json={"sender": "A", "vlan": None, "text": "恢复+新改配后无标签帧"}).json()
    time.sleep(0.2)
    rx = find_delivered(c.get(BASE + "/frames/peer").json(), u["frame_id"])
    check(rx is not None and rx["delivered_vlan"] == 20,
          "新配置下无标签帧按 PVID=20 交付")
    check(c.get(BASE + "/config").json()["active_txid"] is None
          and c.get(PEER + "/config").json()["active_txid"] is None,
          "两端无悬挂事务（active_txid 均为 null）")


def main() -> int:
    with httpx.Client(timeout=TIMEOUT) as c:
        for base in (BASE, PEER):
            for _ in range(40):
                try:
                    if c.get(base + "/config").status_code == 200:
                        break
                except httpx.HTTPError:
                    time.sleep(0.5)
            else:
                raise SystemExit(f"服务 {base} 未就绪")

        engine_unit_tests()
        for stage in ("before_commit", "after_commit"):
            for restore_from in ("A", "B"):
                for newcfg_from in ("A", "B"):
                    run_case(c, stage, restore_from, newcfg_from)

        total = len(results)
        passed = sum(1 for ok, _ in results if ok)
        print(f"\n===== 汇总: {passed}/{total} 项断言通过 =====")
        for ok, msg in results:
            if not ok:
                print(f"  未通过: {msg}")
        return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
