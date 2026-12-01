# VLAN PVID 迁移本地演练（FastAPI + UDP 802.1Q）

机房两台交换机互联口默认 VLAN（PVID）从 **10 改到 20** 的本地演练环境。
两个 FastAPI 实例各模拟一台交换机（A/B），数据面走 **本地 UDP 双向实发以太网帧**
（UDP payload 即不含 FCS 的原始以太网帧，支持 802.1Q 单标签与无标签帧），
控制面提供两阶段改配、在途帧暂扣与失败恢复；所有操作都能从 `/docs` 完成。

## 演练规则（与需求逐条对应）

| 规则 | 实现 |
| --- | --- |
| 两端接收 VLAN 10/20/30 的 802.1Q 带标签帧 | 放行列表恒为 `[10, 20, 30]`，带标签帧按标签 VID 交付，与 PVID 无关 |
| 无标签帧按收端默认 VLAN 交付 | 入端口无标签帧按收端当前 `default_vlan`(PVID) 归类 |
| 改配时已受理帧仍须送到对端相同 VLAN | 暂扣帧记录**受理时 VLAN**，放行时按该 VLAN 交付，不按新 PVID 重新归类 |
| 旧无标签帧可暂扣 | `/hold` 开启后，无标签帧入端口即暂扣（带标签帧默认照常通行） |
| VLAN 30 也要照常通行 | 暂扣窗口只拦无标签帧；带标签帧（含 30）全程即时交付，测试已覆盖 |
| 成功后两端用无标签帧收发 VLAN 20 | 改配提交后新无标签帧 `delivered_vlan=20`，测试已覆盖 |
| 可让一端拒绝改配 | `/reconfigure` 支持 `reject_at: "A"|"B"` 故障注入 |
| 失败时两端恢复默认 VLAN 10 | prepare/commit 任一失败触发回滚，PVID 强制回 10，暂扣帧仍可放行 |
| 等待回执期间 /restore 不被旧请求覆盖 | 事务 txid + epoch fencing：/restore 无条件恢复并清退活动事务，迟到旧 commit 收 409、旧 rollback 空操作 |
| 任一端 /restore 都恢复两端且无需等旧回执 | 本端先恢复再通知对端 `/internal/restore`，返回 `confirmed_default_vlans` 两端确认 |
| 恢复后可立即新改配，旧请求明确报中止 | 提交回执后复核两端 PVID；旧请求返回 `phase=aborted_by_restore`，绝不误报成功 |
| 等待期间 VLAN 30 带标签帧双向交付 | 控制面事务不触碰数据面放行列表，带标签帧全程即时交付，竞态演练已覆盖 |
| 从 /docs 注入演练延时 | `/reconfigure` 支持 `delay_stage=before_commit|after_commit` + `delay_seconds` |
| Docker Compose 启动 | 见下文；`docker compose up --build` 即可 |
| 从 /docs 查两端配置和每帧实收 VLAN | `/config`、`/config/peer`、`/frames`、`/frames/peer` |

## 目录结构

```
app/
  frames.py    # 802.1Q 以太网帧 build/parse（TPID 0x8100、TCI/VID、EtherType 0x88B5）
  switch.py    # SwitchEngine：PVID/暂扣/两阶段改配原语（txid+epoch fencing）、UDP endpoint、帧日志
  models.py    # Pydantic 请求/响应模型（含演练延时字段）
  main.py      # FastAPI 路由 + 两交换机协调器（prepare/commit/fenced rollback/restore）
scripts/
  run_local.sh / stop_local.sh   # 无 Docker 时的双 uvicorn 进程启停
  drill.py                       # 端到端自动演练（77 条断言）
  drill_race.py                  # 竞态恢复专项演练（109 条断言，含引擎 fencing 单测）
Dockerfile / docker-compose.yml
```

## 快速开始

### 方式一：Docker Compose（交付目标环境）

```bash
docker compose up --build
# 交换机 A 的 Swagger:  http://localhost:18000/docs
# 交换机 B 的 Swagger:  http://localhost:18001/docs
```

容器内：HTTP 8000（API）、UDP 9000（以太网帧），两容器接入同一 bridge 网络，
通过服务名 `switch-a`/`switch-b` 互访。

### 方式二：本地双进程（本仓库实测所用，无 Docker 环境）

```bash
bash scripts/run_local.sh          # A: HTTP 18000/UDP 19000，B: HTTP 18001/UDP 19001
python3 -I scripts/drill.py        # 全自动演练 + 断言
bash scripts/stop_local.sh
```

## /docs 操作手册（成功路径）

1. `POST /reset`：两端恢复 PVID=10、清空日志与暂扣队列。
2. `POST /send-frame`：`sender` 选 A/B，`vlan` 选 10/20/30 发带标签帧；
   `vlan` 留空（null）发无标签帧。
3. `POST /hold` + `POST /hold/peer`：两端开启无标签帧暂扣（改配窗口）。
4. 再发若干无标签帧 → `GET /held`、`GET /held/peer` 可见暂扣队列及每帧受理 VLAN。
5. 期间发 VLAN 10/20/30 带标签帧，`GET /frames*` 可见它们照常即时交付。
6. `POST /reconfigure`，body `{"new_pvid": 20}`：两阶段 prepare→commit。
7. `POST /held/release` 与 `/held/release/peer`（`{"discard": false}`）：
   旧帧按受理时 VLAN 10 交付；日志 note 明确写"不重新归类"。
8. `POST /hold/off`、`/hold/off/peer` 关暂扣，再发无标签帧 → 实收 VLAN 20。
9. 失败演练：`POST /reconfigure` body `{"new_pvid": 30, "reject_at": "B"}`，
   响应与两端 `/config` 均显示 PVID 回到 10。

## /docs 竞态恢复演练（本次修复主线）

`POST /reconfigure` 新增两个可选字段（Swagger 直接可见可填）：

| 字段 | 含义 |
| --- | --- |
| `delay_stage` | `before_commit`：对端**执行提交前**暂停；`after_commit`：对端**提交后、回包前**暂停 |
| `delay_seconds` | 暂停秒数（0–15），默认 0 即无延时 |

手工演练步骤（以 A 的 `/docs` 为例，从 B 操作完全对称）：

1. `POST /reset` 后先 `POST /reconfigure` `{"new_pvid": 20}` 建立已生效配置。
2. 再发 `POST /reconfigure` `{"new_pvid": 30, "delay_stage": "after_commit", "delay_seconds": 3}`，
   请求会挂在对端延时窗口里等待回执。
3. 窗口内从 A 或 B 任一端 `POST /restore`：响应 `restored=true`、
   `confirmed_default_vlans={"A":10,"B":10}`，无需等旧请求回包。
4. 窗口内可发 VLAN 30 带标签帧（A→B、B→A），`GET /frames*` 确认照常即时交付。
5. 两端确认恢复后，立即从任一端 `POST /reconfigure` `{"new_pvid": 20}`，立即成功。
6. 旧请求返回后核对：`success=false`、`phase="aborted_by_restore"`、
   `final_default_vlans` 为恢复后的实际值；两端 PVID 稳定在 20，未被旧请求改动。
7. `GET /config` 可见 `active_txid=null`（无悬挂事务）与单调递增的 `config_epoch`。

全自动：`python3 -I scripts/drill_race.py`，覆盖
**2 种延时 × 恢复发起端 A/B × 新改配发起端 A/B 共 8 个组合**，外加引擎级 fencing 单测。

## 帧日志字段（`GET /frames`）

`direction`(tx/rx)、`tagged`、`wire_vlan`(链路上的标签 VID)、
`delivered_vlan`(**实际交付 VLAN**)、`held`、`note`、`raw_len`、`raw_hex`
（完整原始帧十六进制，可直接核对 0x8100 标签位置）、时间戳。

## 实测结果

- `python3 -I scripts/drill.py` → **77/77 断言通过**（原有全部断言无回归），覆盖：

  - 基线：VLAN 10/20/30 带标签帧按标签交付；无标签帧按 PVID=10 交付；
    `raw_hex` 校验带标签帧含 `8100`、无标签帧无 802.1Q 头。
  - 成功路径：暂扣旧无标签帧（受理 VLAN=10）→ 改配 PVID 10→20 →
    放行后旧帧仍交付 VLAN 10（不重新归类）；新无标签帧交付 VLAN 20；
    VLAN 10 与 VLAN 30 带标签帧全程通行；暂扣窗口内 VLAN 30 即时交付。
  - 失败恢复：B（及 A）拒绝注入均可触发 prepare 阶段中止，两端 PVID 回 10、
    无悬挂事务；在途暂扣帧按受理 VLAN 继续交付；回滚后新无标签帧重新按 VLAN 10 交付。
  - 健壮性：UDP 双向收发计数正确；畸形/空 UDP 数据报被丢弃并记日志，服务不中断。

- `python3 -I scripts/drill_race.py` → **109/109 断言通过**（本次修复新增），覆盖：

  - 引擎 fencing 单测：迟到旧 commit 抛 `TransactionStale` 且不改 PVID；
    迟到旧 rollback `applied=false` 空操作；活动事务自身 rollback 正常生效。
  - 8 个竞态组合（before/after-commit 两种延时 × restore 从 A/B 发起 ×
    新改配从 A/B 发起）：
    - 等待窗口 VLAN 30 带标签帧 A→B、B→A 均即时交付；
    - `/restore` 返回两端确认 PVID=10，无需等待旧回执；
    - 恢复后任一端立即新改配 10→20 成功；
    - 旧请求一律 `success=false / phase=aborted_by_restore`，两种延时下均无误报；
    - 旧请求收尾后两端稳定 PVID=20，未被打回 10 或 30；
    - 用旧 txid 直打 `/internal/rollback` 两端均 `applied=false`，配置不变；
    - 新配置下无标签帧按 PVID=20 交付，两端 `active_txid=null`。

## 本次修复内容（旧实现缺陷 → 修复）

1. **缺陷一：迟到的旧提交把恢复后的配置改回去 / 误报成功。**
   旧引擎只有一个无主的 `_prepared_pvid` 槽，`commit()` 不校验事务归属，
   协调器收到对端 200 就直接报成功。修复：每次 `prepare` 分配单调 **txid**，
   `commit/abort/rollback` 必须匹配当前活动 txid，否则抛 `TransactionStale`
   （HTTP 409）且绝不触碰 PVID；协调器在**提交回执后复核两端 PVID**，
   与目标不符即按 `aborted_by_restore` 明确返回失败。
2. **缺陷二：迟到的旧回滚覆盖恢复后的新配置。**
   旧 `restore_pvid_10()` 与回滚共用一条无条件重置路径。修复：区分
   ——人工 `/restore` 与 prepare 阶段失败走**无条件恢复**（清退活动事务）；
   commit 阶段失败走 **fenced rollback**（仅活动 txid 可执行，否则空操作）。
3. **缺陷三：无法在对端提交前/回包前制造演练窗口。**
   `/reconfigure` 新增 `delay_stage` + `delay_seconds`，延时注入在对端
   `/internal/commit` 内实现，延时期间恢复会让随后的提交被 fencing 拒绝。
4. **顺带修复**：`create_datagram_endpoint` 返回值解包顺序颠倒
   （`(transport, protocol)` 被反接），导致优雅关闭时
   `'_UdpProtocol' object has no attribute 'close'`。
5. `/config` 新增 `active_txid`、`config_epoch`（原 `config_generation` 更名），
   `/restore` 响应新增 `confirmed_default_vlans`/`restored` 便于两端确认。

## 待补项 / 简化说明

1. **未在真实 Docker 守护进程中验证**：当前环境无 Docker 守护进程，
   仅完成 compose/Dockerfile 静态检查与容器内启动命令导入验证；
   等价行为用本地双 uvicorn 进程实测（两套脚本全绿）。有 Docker 时执行
   `docker compose up --build` 后 `BASE=http://localhost:18000 python3 -I scripts/drill_race.py` 即可复测。
2. 以太网帧为**模拟封装**：EtherType 0x88B5 是演练自定义值，payload 是 JSON 元数据；
   未接真实 AF_PACKET/网卡，不含 FCS，不模拟 STP/VTP/LLDP 等控制平面协议。
3. 放行 VLAN 列表固定 [10,20,30]，未做动态 allowed-VLAN 增删与 tag 剥离/重打（egress untag）。
4. 两阶段改配是应用层协调，fencing 只在单实例内存状态内生效；没有 Raft/Paxos 共识、
   租约或持久化，进程重启后 txid/epoch 归零，跨重启的脑裂场景仍需人工 `/restore` 兜底。
5. 状态仅在内存，重启即丢；帧日志环形缓冲上限 500 条，无持久化与鉴权（仅本地演练用途）。
6. 暂扣为按端口全量暂扣（默认只拦无标签帧），未实现按 ACL/流表的选择性暂扣与限流。
7. 演练延时为应用层 `asyncio.sleep`，最大 15s；不模拟真实网络分区/丢包，
   commit HTTP 超时等传输层故障只做了尽力回滚，未做重试与幂等重放。
