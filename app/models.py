"""Pydantic 请求/响应模型。"""

from __future__ import annotations

from enum import Enum
from typing import Literal, Optional

from pydantic import BaseModel, Field


class VlanChoice(int, Enum):
    """允许在链路上带标签通行的 VLAN。"""

    v10 = 10
    v20 = 20
    v30 = 30


class SendFrameRequest(BaseModel):
    sender: Literal["A", "B"] = Field(..., description="发送端：A 或 B")
    vlan: Optional[VlanChoice] = Field(
        default=None,
        description="选择 10/20/30 发 802.1Q 带标签帧；留空发无标签帧（按收端默认 VLAN 交付）",
    )
    text: str = Field(default="", max_length=256, description="载荷文本，便于在日志里辨认")


class ReconfigureRequest(BaseModel):
    new_pvid: int = Field(..., ge=1, le=4094, description="目标默认 VLAN（演练目标为 20）")
    reject_at: Optional[Literal["A", "B"]] = Field(
        default=None, description="故障注入：指定哪一端拒绝改配"
    )
    delay_stage: Optional[Literal["before_commit", "after_commit"]] = Field(
        default=None, description="演练延时：对端提交前/回包前暂停"
    )
    delay_seconds: float = Field(default=0.0, ge=0.0, le=15.0,
                                 description="演练延时时长（秒）")


class HoldRequest(BaseModel):
    tagged_too: bool = Field(
        default=False,
        description="默认只暂扣无标签帧（演练场景）；置 true 时带标签帧也暂扣",
    )


class ReleaseRequest(BaseModel):
    discard: bool = Field(default=False, description="true = 丢弃暂扣帧；false = 放行")


class FrameLogEntry(BaseModel):
    seq: int
    frame_id: str
    direction: Literal["tx", "rx"]
    sender: str
    receiver: str
    tagged: bool
    wire_vlan: Optional[int]
    delivered_vlan: Optional[int]
    text: str
    held: bool = False
    note: str = ""
    raw_len: int = 0
    raw_hex: str = ""
    timestamp: str


class HeldFrameInfo(BaseModel):
    frame_id: str
    sender: str
    accepted_vlan: int
    tagged: bool
    held_since: str
    text: str


class SwitchConfig(BaseModel):
    name: str
    default_vlan: int
    allowed_vlans: list[int]
    mac: str
    peer: str
    peer_mac: str = ""
    hold_untagged: bool
    hold_all: bool
    prepared_pvid: Optional[int] = None
    active_txid: Optional[int] = Field(
        default=None, description="当前活动改配事务 ID；None 表示无在途事务（已恢复/已提交）"
    )
    config_epoch: int = Field(
        default=0, description="配置纪元：每次 commit/restore/reset 递增，用于检测迟到操作"
    )
    held_count: int
    tx_count: int
    rx_count: int
    drill_ethertype: str = ""


class ReconfigureResult(BaseModel):
    success: bool
    phase: str = Field(
        description="committed / prepare / commit / aborted_by_restore"
    )
    txid: Optional[int] = Field(default=None, description="本次改配事务 ID（fencing 令牌）")
    prepared: dict[str, int]
    final_default_vlans: dict[str, int]
    detail: str
    logs: list[str]
