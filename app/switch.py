"""交换机引擎：默认 VLAN(PVID) 状态、暂扣队列、UDP 收发与帧日志。

设计要点
--------
- 每台交换机一个 SwitchEngine，一个 asyncio UDP endpoint 收发原始以太网帧。
- 带标签帧：VID ∈ allowed_vlans 即按该 VID 交付，与 PVID 无关。
- 无标签帧：入端口时按当前 default_pvid 归类；改配窗口可暂扣，
  暂扣帧放行时按"受理时"记录的 VLAN 交付，而不是放行时的新 PVID。
- 改配采用两阶段（prepare / commit / abort），协调逻辑见 main.py。
"""

from __future__ import annotations

import asyncio
import itertools
import socket
import threading
import uuid
from collections import deque
from datetime import datetime
from typing import Optional

from . import frames
from .frames import DRILL_ETHERTYPE, MAC_SW_A, MAC_SW_B, build_frame, parse_frame

DEFAULT_PVID = 10
ALLOWED_VLANS = (10, 20, 30)
MAX_LOG = 500

_PEER = {"A": "B", "B": "A"}
_MAC = {"A": MAC_SW_A, "B": MAC_SW_B}
_PEER_MAC = {"A": MAC_SW_B, "B": MAC_SW_A}


def _now() -> str:
    return datetime.now().isoformat(timespec="milliseconds")


class ReconfigureRejected(Exception):
    """故障注入：该端拒绝改配。"""


class TransactionStale(Exception):
    """迟到的改配事务操作：该事务已被 /restore 或更新的事务取代。

    触发后调用方必须把旧请求按"已被恢复中止"处理，且不得再改动配置。
    """


class _UdpProtocol(asyncio.DatagramProtocol):
    def __init__(self, engine: "SwitchEngine"):
        self.engine = engine

    def datagram_received(self, data: bytes, addr) -> None:  # noqa: D401
        # 处理逻辑很短且全程在锁内，直接在事件循环线程里做
        try:
            self.engine.handle_inbound(data)
        except Exception as exc:  # pragma: no cover - 防御性
            self.engine.append_log_note(f"收包处理异常: {exc!r}")

    def error_received(self, exc) -> None:  # pragma: no cover - 防御性
        self.engine.append_log_note(f"UDP socket 错误: {exc!r}")


class SwitchEngine:
    def __init__(self, name: str, udp_host: str, udp_port: int,
                 peer_udp_host: str, peer_udp_port: int):
        assert name in ("A", "B")
        self.name = name
        self.peer_name = _PEER[name]
        self.mac = _MAC[name]
        self.peer_mac = _PEER_MAC[name]
        self.udp_host = udp_host
        self.udp_port = udp_port
        self.peer_endpoint = (peer_udp_host, peer_udp_port)

        self._lock = threading.RLock()
        self._default_pvid: int = DEFAULT_PVID
        self._allowed: tuple[int, ...] = ALLOWED_VLANS
        self._hold_untagged = False
        self._hold_all = False
        # frame_id -> {raw, accepted_vlan, tagged, held_since, meta...}
        self._held: dict[str, dict] = {}
        self._logs: deque[dict] = deque(maxlen=MAX_LOG)
        self._seq = itertools.count(1)
        self._tx_count = 0
        self._rx_count = 0
        # 两阶段改配事务：_active_txid 为 None 表示没有活动事务。
        # 每个 prepare 分配全局单调递增的 txid，commit/abort/rollback 都必须
        # 携带 txid 并与活动事务匹配——这是防止"迟到的旧提交/旧回滚"在
        # /restore 或新改配之后改动配置的 fencing 令牌。
        self._active_txid: Optional[int] = None
        self._prepared_pvid: Optional[int] = None
        # 配置纪元：commit/restore/reset 每次真实改动配置都递增，
        # 供协调器在对端回包后确认两端仍处于同一纪元。
        self._config_epoch = 0

        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._transport: Optional[asyncio.DatagramTransport] = None
        self._tx_sock: Optional[socket.socket] = None

    # ---------- 生命周期 ----------

    async def start_udp(self) -> None:
        self._loop = asyncio.get_running_loop()
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.udp_host, self.udp_port))
        sock.setblocking(False)
        # 发送用独立阻塞 socket（本地回环/容器网桥 sendto 实际不阻塞），
        # 与接收 endpoint 的 socket 分离，避免收发互相干扰
        self._tx_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        # create_datagram_endpoint 返回 (transport, protocol)，顺序不能反
        self._transport, _protocol = await self._loop.create_datagram_endpoint(
            lambda: _UdpProtocol(self), sock=sock
        )

    async def stop_udp(self) -> None:
        if self._transport:
            self._transport.close()
        if self._tx_sock:
            self._tx_sock.close()

    # ---------- 日志 ----------

    def _log(self, direction: str, frame_id: str, tagged: bool,
             wire_vlan: Optional[int], delivered_vlan: Optional[int],
             text: str, held: bool = False, note: str = "",
             raw_hex: str = "") -> dict:
        entry = {
            "seq": next(self._seq),
            "frame_id": frame_id,
            "direction": direction,
            "sender": self.name if direction == "tx" else self.peer_name,
            "receiver": self.peer_name if direction == "tx" else self.name,
            "tagged": tagged,
            "wire_vlan": wire_vlan,
            "delivered_vlan": delivered_vlan,
            "text": text,
            "held": held,
            "note": note,
            "raw_len": len(raw_hex) // 2 if raw_hex else 0,
            "raw_hex": raw_hex,
            "timestamp": _now(),
        }
        self._logs.append(entry)
        return entry

    def append_log_note(self, note: str) -> None:
        with self._lock:
            self._log("rx", f"note-{uuid.uuid4().hex[:8]}", False, None, None,
                      "", note=note)

    def get_logs(self) -> list[dict]:
        with self._lock:
            return list(self._logs)

    # ---------- 配置快照 ----------

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "name": self.name,
                "default_vlan": self._default_pvid,
                "allowed_vlans": list(self._allowed),
                "mac": self.mac,
                "peer": self.peer_name,
                "peer_mac": self.peer_mac,
                "hold_untagged": self._hold_untagged,
                "hold_all": self._hold_all,
                "prepared_pvid": self._prepared_pvid,
                "active_txid": self._active_txid,
                "config_epoch": self._config_epoch,
                "held_count": len(self._held),
                "tx_count": self._tx_count,
                "rx_count": self._rx_count,
                "drill_ethertype": f"0x{DRILL_ETHERTYPE:04x}",
            }

    # ---------- 发送 ----------

    def _new_frame_id(self) -> str:
        return f"{self.name}-{uuid.uuid4().hex[:8]}"

    def send_frame(self, vid: Optional[int], text: str,
                   frame_id: Optional[str] = None) -> dict:
        """构帧并通过 UDP 实发到对端。vid=None 发无标签帧。"""
        frame_id = frame_id or self._new_frame_id()
        meta = {
            "frame_id": frame_id,
            "sender": self.name,
            "sender_pvid": self._default_pvid,
            "sender_hold": self._hold_untagged,
        }
        raw = build_frame(self.peer_mac, self.mac, vid, meta, text)
        if self._tx_sock is None:
            raise RuntimeError("UDP 尚未启动")
        self._tx_sock.sendto(raw, self.peer_endpoint)
        with self._lock:
            self._tx_count += 1
            if vid is None:
                note = f"无标签帧出端口；对端将按其默认 VLAN 归类（本端当前 PVID={self._default_pvid}）"
            else:
                note = f"802.1Q 带标签帧，VID={vid}"
            entry = self._log("tx", frame_id, vid is not None, vid, None, text,
                              note=note, raw_hex=raw.hex())
        return entry

    # ---------- 接收 ----------

    def handle_inbound(self, data: bytes) -> dict:
        try:
            info = parse_frame(data)
        except frames.FrameError as exc:
            self.append_log_note(f"丢弃无法解析的帧: {exc}")
            raise
        frame_id = info["frame_id"] or "unknown"
        text = info.get("text", "")
        with self._lock:
            self._rx_count += 1
            if info["tagged"]:
                vid = info["vid"]
                if vid not in self._allowed:
                    return self._log(
                        "rx", frame_id, True, vid, None, text,
                        note=f"VLAN {vid} 未在放行列表 {list(self._allowed)}，丢弃",
                        raw_hex=data.hex(),
                    )
                if self._hold_all:
                    return self._hold_frame(frame_id, vid, True, data, text,
                                            f"带标签帧被暂扣（hold_all），受理 VLAN={vid}")
                return self._log(
                    "rx", frame_id, True, vid, vid, text,
                    note=f"802.1Q 标签匹配，按 VLAN {vid} 交付",
                    raw_hex=data.hex(),
                )
            # 无标签帧 → 按收端当前 PVID 受理
            accepted = self._default_pvid
            if self._hold_untagged:
                return self._hold_frame(
                    frame_id, accepted, False, data, text,
                    f"无标签帧在改配窗口被暂扣，受理 VLAN={accepted}（当前 PVID）",
                )
            return self._log(
                "rx", frame_id, False, None, accepted, text,
                note=f"无标签帧按收端默认 VLAN(PVID={accepted}) 交付",
                raw_hex=data.hex(),
            )

    def _hold_frame(self, frame_id: str, accepted_vlan: int, tagged: bool,
                    raw: bytes, text: str, note: str) -> dict:
        self._held[frame_id] = {
            "raw": raw,
            "accepted_vlan": accepted_vlan,
            "tagged": tagged,
            "held_since": _now(),
            "text": text,
        }
        return self._log("rx", frame_id, tagged,
                         accepted_vlan if tagged else None,
                         None, text, held=True, note=note, raw_hex=raw.hex())

    def list_held(self) -> list[dict]:
        with self._lock:
            return [
                {
                    "frame_id": fid,
                    "sender": self.peer_name,
                    "accepted_vlan": item["accepted_vlan"],
                    "tagged": item["tagged"],
                    "held_since": item["held_since"],
                    "text": item["text"],
                }
                for fid, item in self._held.items()
            ]

    def release_held(self, discard: bool) -> list[dict]:
        """放行（按受理时 VLAN 交付）或丢弃全部暂扣帧。"""
        results: list[dict] = []
        with self._lock:
            pending = list(self._held.items())
            self._held.clear()
            for frame_id, item in pending:
                raw_hex = item["raw"].hex()
                if discard:
                    results.append(self._log(
                        "rx", frame_id, item["tagged"],
                        item["accepted_vlan"] if item["tagged"] else None,
                        None, item["text"],
                        note=f"暂扣帧被人工丢弃（受理 VLAN={item['accepted_vlan']}）",
                        raw_hex=raw_hex,
                    ))
                    continue
                accepted = item["accepted_vlan"]
                if accepted not in self._allowed:
                    results.append(self._log(
                        "rx", frame_id, item["tagged"],
                        accepted, None, item["text"],
                        note=f"暂扣帧放行时 VLAN {accepted} 已不放行，丢弃",
                        raw_hex=raw_hex,
                    ))
                    continue
                results.append(self._log(
                    "rx", frame_id, item["tagged"],
                    accepted if item["tagged"] else None, accepted,
                    item["text"],
                    note=(f"暂扣帧放行：按受理时 VLAN {accepted} 交付"
                          f"（放行时 PVID={self._default_pvid}，不重新归类）"),
                    raw_hex=raw_hex,
                ))
        return results

    # ---------- 暂扣开关 ----------

    def set_hold(self, tagged_too: bool) -> dict:
        with self._lock:
            self._hold_untagged = True
            self._hold_all = tagged_too
            return self.snapshot()

    def clear_hold(self) -> dict:
        with self._lock:
            self._hold_untagged = False
            self._hold_all = False
            return self.snapshot()

    # ---------- 两阶段改配（txid fencing） ----------
    #
    # 不变式：
    # 1. 每次 prepare 分配一个新的单调 txid 并成为唯一活动事务；旧 txid 立即失效。
    # 2. commit/abort/rollback 只接受当前活动 txid；不匹配一律抛 TransactionStale，
    #    且绝不触碰 PVID——迟到的旧提交/旧回滚因此无法覆盖恢复后的配置。
    # 3. restore（人工 /restore 或内部恢复入口）无条件把 PVID 置回 10 并清退
    #    活动事务，使一切在途旧操作随后都落入第 2 条的失效分支。

    def prepare(self, new_pvid: int, reject: bool = False) -> dict:
        with self._lock:
            if reject:
                raise ReconfigureRejected(
                    f"交换机 {self.name} 拒绝改配（故障注入），保持 PVID={self._default_pvid}"
                )
            if new_pvid == self._default_pvid:
                # 允许幂等：准备一个无变化的事务
                pass
            self._active_txid = self._config_epoch + 1
            self._config_epoch = self._active_txid
            self._prepared_pvid = int(new_pvid)
            return {
                "name": self.name,
                "txid": self._active_txid,
                "prepared_pvid": self._prepared_pvid,
                "current_pvid": self._default_pvid,
                "config_epoch": self._config_epoch,
            }

    def _require_active(self, txid: int) -> None:
        if txid is None or self._active_txid != txid:
            raise TransactionStale(
                f"交换机 {self.name} 收到迟到的事务操作 txid={txid}，"
                f"当前活动事务 txid={self._active_txid}（已被 /restore 或更新的改配取代），"
                "拒绝执行且不改动配置"
            )

    def commit(self, txid: int) -> dict:
        with self._lock:
            self._require_active(txid)
            old = self._default_pvid
            target = self._prepared_pvid
            self._default_pvid = target
            self._prepared_pvid = None
            self._active_txid = None
            self._config_epoch += 1
            self._log("rx", f"cfg-{uuid.uuid4().hex[:8]}", False, None, None,
                      "", note=f"PVID 提交(txid={txid}): {old} -> {target}")
            return {"name": self.name, "txid": txid,
                    "default_vlan": self._default_pvid,
                    "config_epoch": self._config_epoch}

    def abort(self, txid: Optional[int] = None) -> dict:
        with self._lock:
            if txid is not None and self._active_txid != txid:
                # 迟到的 abort：事务已不存在（被恢复清退或已提交），空操作即可
                return {"name": self.name, "txid": txid, "aborted": False,
                        "default_vlan": self._default_pvid,
                        "note": "事务已失效，abort 空操作"}
            prepared = self._prepared_pvid
            self._prepared_pvid = None
            self._active_txid = None
            return {"name": self.name, "txid": txid, "aborted": True,
                    "aborted_prepared": prepared,
                    "default_vlan": self._default_pvid}

    def rollback(self, txid: int) -> dict:
        """带 fencing 的回滚：仅当 txid 仍是活动事务时才恢复 PVID=10。

        迟到的旧回滚（/restore 之后或新改配之后）命中失效分支并空操作，
        保证不会把恢复后的新配置改回 10。
        """
        with self._lock:
            if self._active_txid != txid:
                self._log("rx", f"cfg-{uuid.uuid4().hex[:8]}", False, None, None,
                          "", note=(f"忽略迟到的旧回滚(txid={txid})："
                                    f"当前活动事务 txid={self._active_txid}，"
                                    f"保持 PVID={self._default_pvid} 不变"))
                return {"name": self.name, "txid": txid, "applied": False,
                        "default_vlan": self._default_pvid,
                        "note": "stale rollback ignored"}
            old = self._default_pvid
            self._prepared_pvid = None
            self._active_txid = None
            self._default_pvid = DEFAULT_PVID
            self._config_epoch += 1
            self._log("rx", f"cfg-{uuid.uuid4().hex[:8]}", False, None, None,
                      "", note=f"改配回滚(txid={txid}): PVID {old} -> {DEFAULT_PVID}")
            return {"name": self.name, "txid": txid, "applied": True,
                    "default_vlan": self._default_pvid,
                    "config_epoch": self._config_epoch}

    def restore_pvid_10(self) -> dict:
        """人工恢复：无条件把 PVID 置回 10 并清退一切在途改配事务。

        清退后，该事务在两端的迟到 commit 会被 fencing 拒绝（409），
        迟到 rollback 会被忽略（空操作）。
        """
        with self._lock:
            old = self._default_pvid
            stale_txid = self._active_txid
            self._prepared_pvid = None
            self._active_txid = None
            self._default_pvid = DEFAULT_PVID
            self._config_epoch += 1
            note = f"人工/恢复入口清退事务 txid={stale_txid}，" if stale_txid else ""
            self._log("rx", f"cfg-{uuid.uuid4().hex[:8]}", False, None, None,
                      "", note=f"{note}PVID 恢复: {old} -> {DEFAULT_PVID}")
            return {"name": self.name, "default_vlan": self._default_pvid,
                    "config_epoch": self._config_epoch,
                    "aborted_txid": stale_txid}

    def reset(self, clear_logs: bool = True, release_held: bool = True) -> dict:
        """演练重置：恢复初始配置，可选清空日志与暂扣队列。"""
        with self._lock:
            if release_held:
                self.release_held(discard=True)
            self._default_pvid = DEFAULT_PVID
            self._prepared_pvid = None
            self._active_txid = None
            self._hold_untagged = False
            self._hold_all = False
            self._config_epoch = 0
            if clear_logs:
                self._logs.clear()
            self._tx_count = 0
            self._rx_count = 0
            return self.snapshot()
