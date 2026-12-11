# Switch 家长控制 v2.1 · 单服务器多设备改造

三台 Switch、一个服务器。除「多设备」外，原有功能全部保持不变：
双 Token 认证、长轮询、4 种指令（加时/当日限额/重置/周配额）、负数加时、cmd_id 去重与回执、
周一 01:00 定时回收、PIN、Web 面板布局、Docker 端口 8888。

---

## 1. 两个仓库各自的角色（务必分清）

| 目录 | 产物 | 作用 | 本次是否改动 |
|---|---|---|---|
| `switch-parental-timer/` | `parental_control_manager.nro` | 纯本机工具（PIN + 手动设置家长控制），**没有网络代码** | 未改动 |
| `switch-pctltcp-remoteandlocal/` | `pctltcp-sysmodule.nsp`（Switch 侧） + `server/`（FastAPI） | 开机自启的心跳客户端 + 服务端，远程控制真正走这里 | 已改为多设备 |

> 你三台机器上「两个都装了」：NRO 继续按原样用；联网被控的是 sysmodule，改造落在它身上。
> **联网组件编译出来是 `.nsp`（不是 `.nro`）**，`.nro` 只是本机工具。

---

## 2. 设备号怎么来的

`source/device_id.c` 在 sysmodule 启动时自动算好，之后每次心跳都上报，**不需要你在每台机器上填设备号**：

1. `tunnel.conf` 里显式写了 `device_id` → 用它（可选，用来起好记的名字）
2. 否则读电池批号 `BatteryLot`：`setcalGetBatteryLot()`（`set:cal`），失败回退 `setsysGetBatteryLot()`（`set:sys`）
3. 把 24 字节批号 + SD 卡上一份持久盐一起做 FNV-1a 哈希 → `BAT-xxxxxxxxxxxx`
4. 批号读不到/全是 0/全同字符 → 退到 SD 卡随机 ID `SD-xxxxxxxxxxxx`

要点：

- **绝不读取主机序列号**（`GetSerialNumber` 一次都没调用）
- 盐存于 `sdmc:/switch/pctltcp-sysmodule/device.salt`，首次启动生成。同一台机器重启、换 IP、换网络，ID 不变；**不要删这个文件**，删了 ID 会变（变成一台"新设备"）
- 同批次电池批号相同的两台机器，因为盐不同也不会撞号；心跳里同时上报 `battery_lot` 原始字符串便于核对
- NPDM 的 `service_access: ["*"]` 已允许 `set:cal`，无需改权限配置

心跳新增字段（`POST /heartbeat`）：

```json
{
  "uptime": 123, "version": "2.1.0",
  "device_id": "BAT-A1B2C3D4E5F6",
  "device_name": "客厅",
  "battery_lot": "LOT-1234",
  "today_limit": 60, "today_played": 25, ...
}
```

同时加了 HTTP 头 `X-Device-Id`。老版本客户端不带这些字段时，服务端把它归到 `default` 兼容设备，行为与 v2.0 一致。

---

## 3. 服务端改了什么

`server/app.py`：原来的 `last_seen / active_commands / _pending_queue / cmd_event` 是全局单份，
现在改为 `devices: dict[device_id → DeviceState]`，每台设备独立持有：

- 最后一次心跳状态（今日额度/已玩/剩余/周配额、在线判断）
- 命令队列与命令记录（PENDING → DELIVERED → ACKED/FAILED/EXPIRED）
- ACK 回执、超时重投、长轮询 `asyncio.Event`
- 审计日志、命令历史

其他变化：

- 首次心跳**自动登记设备**，`GET /admin/devices` 可列出
- `POST /admin/command` 新增 `device_id`：**默认只作用于选中设备**（不填则落到 `default`，绝不误伤另外两台）；显式填 `"all"` 才广播，且每台生成独立 `cmd_id`
- `GET /admin/status?device=<id>` 按设备返回；同时返回 `devices[]` 供面板下拉
- 周一 01:00 定时回收改为**每台设备各一条**（含离线排队），按设备做当日幂等
- Web 面板顶部新增设备下拉，状态/配额/命令记录随选中设备刷新；命令记录表增加「设备」列
- `server/db.py`：`commands` / `audit_log` 增加 `device_id` 列，启动时对旧库自动 `ALTER TABLE` 迁移，重启后按设备恢复未完成任务

`docker-compose.yml` 新增可选 `DEVICE_ALIASES`（`设备号:显示名,...`），不填则用心跳自带的 `device_name`。

---

## 4. 三台机器部署步骤

### 4.1 服务端（只部署一份）

```bash
cd switch-pctltcp-remoteandlocal/server
# 先改 docker-compose.yml 里的 PSK_SWITCH / PSK_ADMIN（三台机器共用同一个 PSK_SWITCH）
docker compose up -d --build
curl http://127.0.0.1:8888/health
# → {"devices_total": 0, "devices_online": 0, ...}
```

> 只想要「一个服务器」：三台 Switch 的 `tunnel.conf` 都指向同一 `host`/`port`；
> 原来的 `local_host` / `local_port` 删掉即可（保留但它指向另一个进程时，那台服务器是独立的一份状态）。

### 4.2 每台 Switch 的 SD 卡

1. 编译产物 `pctltcp-sysmodule.nsp` 放到
   `sdmc:/atmosphere/contents/010000000000BD23/exefs.nsp`，同目录放 `toolbox.json` 和 `flags/boot2.flag`
2. `tunnel.conf` 放 `sdmc:/switch/pctltcp-sysmodule/tunnel.conf`，三台内容可以完全一样：

```json
{
  "host": "1.2.3.4",
  "port": 9090,
  "psk": "sw-和服务端一致",
  "device_id": "",
  "device_name": ""
}
```

想给三台起好记的名字，就分别填 `device_id: "switch-a/b/c"` 或 `device_name: "客厅/卧室/书房"`；
**修改后需重启 Switch**。留空则自动生成 `BAT-…`。

3. 本机 NRO 工具：`parental_control_manager.nro` 放 `sdmc:/switch/`，从相册/Homebrew Menu 启动，用法不变。
4. 重启三台 Switch，浏览器打开 `http://<服务器>:8888/?key=adm-你的PSK_ADMIN`，顶部下拉会出现 3 台设备。

### 4.3 验证

```bash
curl -H "Authorization: Bearer adm-xxx" http://127.0.0.1:8888/admin/devices
curl -H "Authorization: Bearer adm-xxx" "http://127.0.0.1:8888/admin/status?device=BAT-xxxxxxxxxxxx"
# 只给一台加 30 分钟
curl -X POST -H "Authorization: Bearer adm-xxx" -H "Content-Type: application/json" \
  -d '{"action":"add_minutes","value":30,"device_id":"BAT-xxxxxxxxxxxx"}' \
  http://127.0.0.1:8888/admin/command
```

---

## 5. 编译说明

本机没有 devkitPro / Docker，`pkg.devkitpro.com` 被网络策略拦截，因此**没有在本地真编译**：

- `switch-parental-timer/dist/parental_control_manager.nro` 是官方 v11.5 Release 的 CI 产物，
  与仓库源码一致，SHA256 `075747e5afeeac9911696cec713b25716e8bd895b9c4aa167268f089b7b942ef`（已校验）。该文件**未改动**。
- 改过的 sysmodule 必须重新编译才生效，两种方式任选：
  1. **GitHub Actions（推荐）**：把整个 `multi-device/` 目录推到仓库，`.github/workflows/build-all.yml`
     会自动用 `devkitpro/devkita64` 容器编译 NRO + NSP，并打包好 SD 卡目录结构（Artifact `switch-multi-device`；打 tag 时自动发 Release）
  2. **本机编译**：装好 devkitPro + libnx 后运行 `bash build.sh`，产物汇总到 `out/`

> 注意：只更新服务端是不够的 —— 三台 Switch 上的 `exefs.nsp` 也要换成新编译的版本，否则心跳不会带 `device_id`。

---

## 6. 自测

`tests/smoke_test.py` 模拟三台设备心跳、单设备下发、ACK、旧客户端兼容、广播、SQLite 迁移，已全部通过：

```bash
pip install fastapi uvicorn apscheduler aiosqlite httpx
python tests/smoke_test.py
```

---

## 7. 已知注意点

- 电池批号来自 CAL0 校准数据，极少数机器可能为空/全 0，此时自动退到 `SD-` 随机 ID，功能不受影响
- 三台机器如果都保留 `local_host` 且指向另一台服务器，那台服务器是**独立的第二份状态**；要严格「一个服务器」就删掉 `local_host`
- 定时回收在服务端重启后靠 `per_device` 当日幂等表判断，同日不会重复下发
- WAF 白名单规则（`/heartbeat` + `key=sw-`）无需修改；`X-Device-Id` 只是附加头
