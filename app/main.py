"""FastAPI 应用：/docs 操作面板 + 两交换机改配协调器。

每个容器运行本应用的一个实例（A 或 B，由环境变量 SWITCH_NAME 决定）。
对 /docs 的用户来说两端接口完全一致：选择 sender=A|B 即可指定由哪一端发帧，
非本端的请求由协调器 HTTP 转发到对端，对端再通过 UDP 把真实以太网帧发回来。
"""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException

from .models import (
    FrameLogEntry,
    HeldFrameInfo,
    HoldRequest,
    ReconfigureRequest,
    ReconfigureResult,
    ReleaseRequest,
    SendFrameRequest,
    SwitchConfig,
)
from .switch import (
    DEFAULT_PVID,
    ReconfigureRejected,
    SwitchEngine,
    TransactionStale,
)

NAME = os.environ.get("SWITCH_NAME", "A").upper()
HTTP_PORT = int(os.environ.get("HTTP_PORT", "8000"))
UDP_HOST = os.environ.get("UDP_HOST", "0.0.0.0")
UDP_PORT = int(os.environ.get("UDP_PORT", "9000"))
PEER_HTTP_URL = os.environ.get("PEER_HTTP_URL", "http://switch-b:8000")
PEER_UDP_HOST = os.environ.get("PEER_UDP_HOST", "switch-b")
PEER_UDP_PORT = int(os.environ.get("PEER_UDP_PORT", "9000"))

engine = SwitchEngine(
    name=NAME,
    udp_host=UDP_HOST,
    udp_port=UDP_PORT,
    peer_udp_host=PEER_UDP_HOST,
    peer_udp_port=PEER_UDP_PORT,
)
client: httpx.AsyncClient | None = None
# 演练延时最长允许 15s，留足余量取 30s，避免延时窗口内 HTTP 客户端先超时
HTTP_TIMEOUT = httpx.Timeout(30.0)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global client
    await engine.start_udp()
    client = httpx.AsyncClient(base_url=PEER_HTTP_URL, timeout=HTTP_TIMEOUT)
    yield
    if client:
        await client.aclose()
    await engine.stop_udp()


app = FastAPI(
    title=f"VLAN PVID 迁移演练 — 交换机 {NAME}",
    description=(
        "机房互联口默认 VLAN 10 → 20 的本地演练。两端各跑一个实例，"
        "通过 UDP 互发真实 802.1Q/无标签以太网帧，支持在途帧暂扣与两阶段改配。"
    ),
    version="1.0.0",
    lifespan=lifespan,
)


def _peer(path: str) -> str:
    return f"{PEER_HTTP_URL.rstrip('/')}{path}"


# ---------------------------------------------------------------- 概览

@app.get("/", tags=["0-概览"])
async def overview() -> dict:
    return {
        "switch": NAME,
        "docs": f"http://localhost:{HTTP_PORT}/docs",
        "endpoints": [
            "POST /send-frame        选择发送端 A/B 与 VLAN(10/20/30/无标签)",
            "POST /hold              开启在途帧暂扣（默认仅无标签帧）",
            "POST /held/release      放行/丢弃暂扣帧",
            "GET  /held              查看暂扣队列",
            "POST /reconfigure       两阶段修改两端默认 VLAN（可注入拒绝/演练延时）",
            "POST /restore           恢复：两端 PVID 无条件回到 10，并中止一切在途旧改配",
            "GET  /config            查本端配置",
            "GET  /config/peer       查对端配置",
            "GET  /frames            查本端每帧日志（含实收 VLAN）",
            "GET  /frames/peer       查对端每帧日志",
            "POST /reset             演练重置（两端恢复初始状态）",
        ],
    }


# ---------------------------------------------------------------- 发帧

@app.post("/send-frame", tags=["1-数据面-发帧"], response_model=FrameLogEntry)
async def send_frame(req: SendFrameRequest) -> dict:
    """选择发送端和 VLAN 发送一帧。vlan 留空 = 无标签帧。"""
    if req.sender != NAME:
        # 转发给对端，由对端的 UDP socket 实发
        try:
            payload = req.model_dump(mode="json")
            r = await client.post(_peer("/internal/send"), json=payload)
            r.raise_for_status()
            return r.json()
        except httpx.HTTPError as exc:
            raise HTTPException(502, f"转发对端 {req.sender} 失败: {exc}") from exc
    return engine.send_frame(
        vid=None if req.vlan is None else int(req.vlan),
        text=req.text,
    )


# ---------------------------------------------------------------- 暂扣

@app.post("/hold", tags=["2-数据面-暂扣"], response_model=SwitchConfig)
async def hold(req: HoldRequest) -> dict:
    """开启本端暂扣（对端的暂扣由对端自己的 /hold 控制；可通过 /hold/peer）。"""
    return engine.set_hold(req.tagged_too)


@app.post("/hold/peer", tags=["2-数据面-暂扣"])
async def hold_peer(req: HoldRequest) -> dict:
    try:
        r = await client.post(_peer("/hold"), json=req.model_dump())
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"对端暂扣设置失败: {exc}") from exc


@app.post("/hold/off", tags=["2-数据面-暂扣"], response_model=SwitchConfig)
async def hold_off() -> dict:
    return engine.clear_hold()


@app.post("/hold/off/peer", tags=["2-数据面-暂扣"])
async def hold_off_peer() -> dict:
    try:
        r = await client.post(_peer("/hold/off"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"对端关闭暂扣失败: {exc}") from exc


@app.get("/held", tags=["2-数据面-暂扣"], response_model=list[HeldFrameInfo])
async def held_list() -> list[dict]:
    return engine.list_held()


@app.get("/held/peer", tags=["2-数据面-暂扣"], response_model=list[HeldFrameInfo])
async def held_list_peer() -> list[dict]:
    try:
        r = await client.get(_peer("/held"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"查询对端暂扣队列失败: {exc}") from exc


@app.post("/held/release", tags=["2-数据面-暂扣"])
async def held_release(req: ReleaseRequest) -> dict:
    released = engine.release_held(discard=req.discard)
    return {
        "switch": NAME,
        "action": "discard" if req.discard else "deliver",
        "count": len(released),
        "entries": released,
    }


@app.post("/held/release/peer", tags=["2-数据面-暂扣"])
async def held_release_peer(req: ReleaseRequest) -> dict:
    try:
        r = await client.post(_peer("/held/release"), json=req.model_dump())
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"对端放行暂扣帧失败: {exc}") from exc


# ---------------------------------------------------------------- 改配

@app.post("/reconfigure", tags=["3-控制面-改配"], response_model=ReconfigureResult)
async def reconfigure(req: ReconfigureRequest) -> ReconfigureResult:
    """两阶段把两端默认 VLAN 改为 new_pvid；任一端拒绝则整体回滚。

    每次调用分配一个事务 ID（txid），随 prepare/commit/rollback 透传两端。
    等待对端回执期间若对端或本端执行了 /restore，活动事务会被清退：
    迟到的旧 commit 被引擎以 TransactionStale 拒绝（HTTP 409）、旧 rollback
    变为空操作，恢复后的配置（PVID=10 或之后的新改配）不会被旧请求改写。
    """
    logs: list[str] = []
    prepared: dict[str, int] = {}
    target = int(req.new_pvid)
    delay_stage = req.delay_stage or ""
    delay_seconds = float(req.delay_seconds or 0.0)

    async def _aborted(detail: str, phase: str = "aborted_by_restore") -> ReconfigureResult:
        return ReconfigureResult(
            success=False, phase=phase, txid=txid, prepared=prepared,
            final_default_vlans=await _snapshot_pvids(),
            detail=detail, logs=logs,
        )

    async def prepare_remote() -> dict:
        r = await client.post(
            _peer("/internal/prepare"),
            json={"new_pvid": target,
                  "reject": req.reject_at == engine.peer_name},
        )
        if r.status_code == 409:
            raise ReconfigureRejected(r.json()["detail"])
        r.raise_for_status()
        return r.json()

    # ---- 阶段 1：prepare 两端（本端 prepare 即生成本次事务 txid） ----
    try:
        local_prep = engine.prepare(target, reject=(req.reject_at == NAME))
        txid = int(local_prep["txid"])
        prepared[NAME] = local_prep["prepared_pvid"]
        logs.append(f"[prepare] 交换机 {NAME} 预备 PVID -> {target}（txid={txid}）")
    except ReconfigureRejected as exc:
        logs.append(f"[prepare] {exc}")
        await _restore_both(logs, context="prepare 阶段本端拒绝")
        return ReconfigureResult(
            success=False, phase="prepare", txid=None, prepared=prepared,
            final_default_vlans=await _snapshot_pvids(),
            detail=f"本端 {NAME} 拒绝改配，已回滚，两端恢复 PVID={DEFAULT_PVID}",
            logs=logs,
        )

    try:
        remote_prep = await prepare_remote()
        prepared[engine.peer_name] = remote_prep["prepared_pvid"]
        logs.append(f"[prepare] 交换机 {engine.peer_name} 预备 PVID -> {target}"
                    f"（对端 txid={remote_prep.get('txid')}）")
    except ReconfigureRejected as exc:
        logs.append(f"[prepare] {exc}")
        engine.abort(txid)
        await _restore_both(logs, context="prepare 阶段对端拒绝")
        return ReconfigureResult(
            success=False, phase="prepare", txid=txid, prepared=prepared,
            final_default_vlans=await _snapshot_pvids(),
            detail=f"对端 {engine.peer_name} 拒绝改配，已回滚，两端恢复 PVID={DEFAULT_PVID}",
            logs=logs,
        )
    except httpx.HTTPError as exc:
        logs.append(f"[prepare] 对端不可达: {exc}")
        engine.abort(txid)
        await _restore_both(logs, context="prepare 阶段对端不可达")
        return ReconfigureResult(
            success=False, phase="prepare", txid=txid, prepared=prepared,
            final_default_vlans=await _snapshot_pvids(),
            detail="对端不可达，本端取消事务并恢复 PVID=10",
            logs=logs,
        )

    # ---- 阶段 2：commit 两端（演练延时可插在对端提交前/回包前） ----
    try:
        local_commit = engine.commit(txid)
        logs.append(f"[commit] 交换机 {NAME} PVID 已提交为 {target}"
                    f"（epoch={local_commit['config_epoch']}）")
    except TransactionStale as exc:
        # 本端在等待期间已被 /restore 清退：旧请求必须明确失败，不能继续打对端
        logs.append(f"[commit] {exc}")
        return await _aborted(
            f"改配事务 txid={txid} 已被 /restore 中止，本端提交被拒绝；"
            f"两端保持恢复后的配置（PVID={DEFAULT_PVID}），旧改配不生效"
        )

    try:
        r = await client.post(
            _peer("/internal/commit"),
            params={"txid": remote_prep.get("txid"),
                    "delay_stage": delay_stage,
                    "delay_seconds": delay_seconds},
        )
        if r.status_code == 409:
            # 对端在延时窗口内已被 /restore 恢复：迟到的旧提交被 fencing 拒绝
            logs.append(f"[commit] 对端拒绝迟到提交: {r.json().get('detail')}")
            await _fenced_rollback(txid, logs)
            return await _aborted(
                f"对端 {engine.peer_name} 已执行 /restore，旧改配 txid={txid} "
                f"的迟到提交被拒绝（409）；两端保持恢复后的配置，旧请求中止"
            )
        r.raise_for_status()
        peer_commit = r.json()
        logs.append(f"[commit] 交换机 {engine.peer_name} PVID 已提交为 {target}"
                    f"（epoch={peer_commit.get('config_epoch')}）")
    except httpx.HTTPError as exc:
        logs.append(f"[commit] 对端提交异常: {exc}；触发带 fencing 的回滚")
        await _fenced_rollback(txid, logs)
        return ReconfigureResult(
            success=False, phase="commit", txid=txid, prepared=prepared,
            final_default_vlans=await _snapshot_pvids(),
            detail="提交阶段对端异常，已按事务回滚；若期间执行过 /restore，"
                   "迟到回滚会被 fencing 忽略，不覆盖恢复后的配置",
            logs=logs,
        )

    # ---- 阶段 3：回包后复核——防止"对端已 commit 但期间又被恢复"的误报 ----
    pvids = await _snapshot_pvids()
    if pvids.get(NAME) != target or pvids.get(engine.peer_name) != target:
        logs.append(f"[verify] 提交回执后复核发现两端 PVID={pvids}，与目标 {target} 不符"
                    "（等待期间发生过 /restore 或新改配）")
        await _fenced_rollback(txid, logs)
        return await _aborted(
            f"改配 txid={txid} 的提交回执到达时配置已被 /restore 取代，"
            f"当前两端 PVID={pvids}；旧请求按已中止处理，未改动恢复后的配置"
        )

    return ReconfigureResult(
        success=True, phase="committed", txid=txid, prepared=prepared,
        final_default_vlans=pvids,
        detail=f"两端默认 VLAN 已切换为 {target}；VLAN 10/20/30 带标签帧继续放行",
        logs=logs,
    )


async def _restore_both(logs: list[str], context: str) -> None:
    """prepare 阶段失败：两端无条件恢复 PVID=10 并清退在途事务。

    与 commit 阶段的 fenced rollback 不同：prepare 失败意味着协调器主动
    放弃本次事务，语义上等价于一次内部 /restore，因此不走 txid 校验。
    """
    local = engine.restore_pvid_10()
    logs.append(f"[restore] ({context}) 交换机 {NAME} 恢复 PVID=10，"
                f"清退 txid={local.get('aborted_txid')}")
    try:
        r = await client.post(_peer("/internal/restore"))
        r.raise_for_status()
        peer = r.json()
        logs.append(f"[restore] ({context}) 交换机 {engine.peer_name} 恢复 PVID=10，"
                    f"清退 txid={peer.get('aborted_txid')}")
    except httpx.HTTPError as exc:
        logs.append(f"[restore] 对端恢复失败: {exc}（请手动 POST /restore）")


async def _fenced_rollback(txid: int | None, logs: list[str]) -> None:
    """两端按事务 ID 回滚。txid 失效（已恢复/已被新事务取代）时两端均空操作，
    因此迟到的旧回滚不会把恢复后的新配置改回 10。"""
    if txid is None:
        return
    local = engine.rollback(txid)
    logs.append(f"[rollback] 交换机 {NAME} txid={txid} "
                f"{'已回滚 PVID=10' if local['applied'] else '迟到回滚被忽略，配置不变'}")
    try:
        r = await client.post(_peer("/internal/rollback"), params={"txid": txid})
        if r.status_code == 409:
            logs.append(f"[rollback] 交换机 {engine.peer_name} 拒绝迟到回滚: "
                        f"{r.json().get('detail')}")
            return
        r.raise_for_status()
        peer = r.json()
        logs.append(f"[rollback] 交换机 {engine.peer_name} txid={txid} "
                    f"{'已回滚 PVID=10' if peer.get('applied') else '迟到回滚被忽略，配置不变'}")
    except httpx.HTTPError as exc:
        logs.append(f"[rollback] 对端回滚失败: {exc}（请手动 POST /restore）")


async def _snapshot_pvids() -> dict[str, int]:
    """读取两端当前 PVID（不经 prepare/commit，任何状态下都可调用）。"""
    pvids = {NAME: engine.snapshot()["default_vlan"]}
    try:
        r = await client.get(_peer("/config"))
        r.raise_for_status()
        pvids[engine.peer_name] = r.json()["default_vlan"]
    except httpx.HTTPError:
        pvids[engine.peer_name] = -1
    return pvids


@app.post("/restore", tags=["3-控制面-改配"])
async def restore() -> dict:
    """显式恢复：两端 PVID 无条件回到 10，并清退一切在途改配事务。

    无论从 A 还是 B 调用，本端先恢复、再通知对端恢复；对端恢复后，该事务
    迟到的 commit 会被 409 拒绝、迟到的 rollback 会被忽略。返回两端确认 PVID。
    """
    local = engine.restore_pvid_10()
    peer = None
    error = None
    try:
        r = await client.post(_peer("/internal/restore"))
        r.raise_for_status()
        peer = r.json()
    except httpx.HTTPError as exc:
        error = str(exc)
    confirmed = {
        NAME: local["default_vlan"],
        engine.peer_name: peer["default_vlan"] if peer else -1,
    }
    return {
        "local": local,
        "peer": peer,
        "peer_error": error,
        "confirmed_default_vlans": confirmed,
        "restored": confirmed[NAME] == DEFAULT_PVID
                     and confirmed[engine.peer_name] == DEFAULT_PVID,
    }


# ---------------------------------------------------------------- 查询

@app.get("/config", tags=["4-查询"], response_model=SwitchConfig)
async def config() -> dict:
    return engine.snapshot()


@app.get("/config/peer", tags=["4-查询"], response_model=SwitchConfig)
async def config_peer() -> dict:
    try:
        r = await client.get(_peer("/config"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"查询对端配置失败: {exc}") from exc


@app.get("/frames", tags=["4-查询"], response_model=list[FrameLogEntry])
async def frames_log() -> list[dict]:
    return engine.get_logs()


@app.get("/frames/peer", tags=["4-查询"], response_model=list[FrameLogEntry])
async def frames_log_peer() -> list[dict]:
    try:
        r = await client.get(_peer("/frames"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"查询对端日志失败: {exc}") from exc


# ---------------------------------------------------------------- 重置

@app.post("/reset", tags=["5-演练控制"])
async def reset(clear_logs: bool = True) -> dict:
    local = engine.reset(clear_logs=clear_logs, release_held=True)
    peer = None
    error = None
    try:
        r = await client.post(
            _peer("/internal/reset"), params={"clear_logs": clear_logs}
        )
        r.raise_for_status()
        peer = r.json()
    except httpx.HTTPError as exc:
        error = str(exc)
    return {"local": local, "peer": peer, "peer_error": error}


# ---------------------------------------------------------------- 内部端点（供对端协调器调用）

@app.post("/internal/send", include_in_schema=False, response_model=FrameLogEntry)
async def internal_send(req: SendFrameRequest) -> dict:
    if req.sender != NAME:
        raise HTTPException(400, f"本端是 {NAME}，不能以 {req.sender} 身份发帧")
    return engine.send_frame(
        vid=None if req.vlan is None else int(req.vlan),
        text=req.text,
    )


@app.post("/internal/prepare", include_in_schema=False)
async def internal_prepare(payload: dict) -> dict:
    try:
        return engine.prepare(int(payload["new_pvid"]), reject=bool(payload.get("reject")))
    except ReconfigureRejected as exc:
        raise HTTPException(409, str(exc)) from exc


@app.post("/internal/commit", include_in_schema=False)
async def internal_commit(
    txid: int,
    delay_stage: str = "",
    delay_seconds: float = 0.0,
) -> dict:
    """对端提交入口。

    演练延时：
    - before_commit：真正执行 commit 之前暂停（模拟"对端提交前"窗口）；
    - after_commit：commit 完成后、回包前暂停（模拟"回包前"窗口）。
    延时期间对端仍可被 /restore 恢复，恢复后本调用在 fencing 下返回 409。
    """
    if delay_stage == "before_commit" and delay_seconds > 0:
        await asyncio.sleep(delay_seconds)
    try:
        out = engine.commit(txid)
    except TransactionStale as exc:
        raise HTTPException(409, str(exc)) from exc
    if delay_stage == "after_commit" and delay_seconds > 0:
        await asyncio.sleep(delay_seconds)
    return out


@app.post("/internal/abort", include_in_schema=False)
async def internal_abort(txid: int | None = None) -> dict:
    return engine.abort(txid)


@app.post("/internal/rollback", include_in_schema=False)
async def internal_rollback(txid: int) -> dict:
    """带 fencing 的回滚：txid 已失效时返回 applied=false 且不改配置。"""
    try:
        return engine.rollback(txid)
    except TransactionStale as exc:
        # rollback 内部对失效 txid 走空操作分支；保留防御性 409 映射
        raise HTTPException(409, str(exc)) from exc


@app.post("/internal/restore", include_in_schema=False)
async def internal_restore() -> dict:
    return engine.restore_pvid_10()


@app.post("/internal/reset", include_in_schema=False)
async def internal_reset(clear_logs: bool = True) -> dict:
    return engine.reset(clear_logs=clear_logs, release_held=True)
