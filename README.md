# Lighter (Robinhood Chain) ↔ Entropy 极速对冲刷分机器人（v2.0 融合增强版）

本仓库在经过实盘 1,659 笔真实双边成交（40.9 万美元成交额、零单腿留仓）验证的底层架构基础上，针对实盘日志（`events.jsonl`）中暴露的 **Entropy 下单延迟、紧限价踏空率、多账号管理、静态私钥加密与付费高速行情接入** 做了全面融合升级。

- **Lighter (Robinhood Chain)**：https://robinhoodchain.lighter.xyz（USDG 保证金，标准账户 0 手续费）
- **Entropy**：https://entropy.io/trade（Hyperliquid HIP-3 子所 `io`，USDC 保证金；24 个主力合约开启 **1折 Growth Mode**，吃单仅 `0.009% = 0.9bp`）

> ⚠️ **风险提示**：实盘使用真实资金。请先用纸面模式验证参数，实盘从小额（建议单笔 `$50～$100`、最多 2~3 单）起步。

---

## 一、服务器一键拉库安装（一条命令，60 秒完成）

推荐 **日本东京（Tokyo）** 的 `x86_64` Linux 服务器（Ubuntu 22.04 / 24.04 / 26.04 或 Debian 12 / 13，2核 2G 即可；阿里云/腾讯云/Vultr/LightNode 东京节点均可，无需折腾 AWS）：

```bash
apt update && apt install -y git && git clone https://github.com/Tttyyyy361/arb-bot-google--.git && cd arb-bot-google-- && ./install.sh
```

安装脚本会自动完成：
1. 下载并 SHA-256 校验独立版 CPython `3.11.18`（不污染系统 Python）与哈希锁定的依赖包；
2. 下载并 SHA-256 校验 Lighter 官方签名库 `lighter-signer-linux-amd64.so` (`v1.0.16`)；
3. 生成自签 HTTPS 证书与高强度面板登录密码（**密码仅打印一次，请妥善记录**）；
4. 自动运行全套离线单元测试；
5. 注册开机自启、权限隔离的 `systemd` 后台服务（`hedgebot.service`）。

| 常用操作 | 命令 |
| :--- | :--- |
| **拉取最新更新并升级** | `cd arb-bot-google-- && git pull && ./install.sh` |
| **本地 SSH 隧道模式（最安全，不开放公网端口）** | `./install.sh --local` |
| **更换面板端口（默认 `8910`）** | `./install.sh --port 9000` |
| **重置面板登录密码** | `./install.sh --reset-password` |
| **查看实时运行日志** | `journalctl -u hedgebot -f` |
| **重启 / 停止后台服务** | `systemctl restart hedgebot` / `systemctl stop hedgebot` |
| **卸载服务（保留 `data/` 密钥与记录）** | `./install.sh --uninstall` |

*(注：停止或重启服务**不会自动平仓**，已有对冲仓位保持原样，下次启动自动接管。)*

---

## 二、v2.0 融合增强版的核心升级亮点

1. **⚡ Hyperliquid 持久 WebSocket `post` 极速下单通道**
   - 独立常驻保活 WS 通道直接发单，跳过每次 HTTP POST 的 L7 路由开销；断线自动无缝降级回热连接池 HTTP，确保零中断。
2. **⚡ 高频实时捕捉模式 (`eval_mode = fresh`) + 盘口防插针保护 (`fast_move_bp`)**
   - 保留原版 `sync` 严格同步窗口，同时新增 `fresh` 高频捕捉模式：只要双边盘口都新鲜且通过 `lag_guard` 时间对齐校验，任一边变动即刻触发评估（捕捉有效机会提升 5～15 倍），配合 300ms 盘口暴动防插针保护避免接飞刀。
3. **🎯 智能动态紧限价 (`smart_tight`)**
   - 解决固定 `0bp` 紧限价 45% 以上踏空的问题：自动拿出一半「超额利润缓冲」动态放宽 Entropy IOC 限价，在**数学上仍严格锁定目标 `profit_bp`** 的前提下大幅提高成交率。
4. **🛡️ Lighter 第二腿自动追补 (`lt_chase_retry`) + 单腿硬停机双保险**
   - 先发 Entropy 成交后，若 Lighter 首次 IOC 遇瞬时跳价未成交/部分成交，立刻以最新盘口 + 2 倍应急滑点毫秒级追补 1 次剩余缺口；若追补后仍有敞口，立即触发硬停机 `异常停机` 并读取双边链上真实持仓，绝不盲目裸奔。
5. **🔒 真正静态加密的多账号保险库 (`AES-256-GCM`)**
   - 所有账号私钥与付费行情源 API Key 均通过独立 32 字节主密钥（`data/.master.key`，权限 `0600`）经 **AES-256-GCM** 加密落盘，硬盘上零明文私钥；支持在前端保存最多 30 套账号配置一键切换。
6. **🚀 原生支持接入付费高速行情源（Supanode / QuickNode / Dwellir）**
   - 高级参数里直接支持填写自定义 Entropy/HL 与 Lighter 高速 WebSocket 地址及 `Bearer` / `subprotocol` 鉴权 Key，保存即热重连生效。
7. **📊 内置实盘体检 + 原生 SVG 基差曲线 + `1折 Growth` 费率识别**
   - 面板实时计算双边总成交额、每万美金真实磨损（`$/万`）、双腿成交耗时 P50、单腿开仓滑点拆解，并给出实时中文参数调优建议；
   - 币种总览表自动标注 **`1折 Growth`**（仅 `0.9bp`）与 **`全价(贵10倍)`**（如 `io:PRL`），防止误选高费率币种；内置 `OAI -> OPENAI`、`ANTH -> ANTHROPIC` 自动别名配对；
   - 新增 **⏭ 跳过预热**、**🔄 重采基线**、**刷新余额** 与 **一键下载 `events.jsonl` / `trades.csv`**。

---

## 三、实盘推荐起步参数（结合真实 40 万成交额日志总结）

- **选币**：优先选带 **`1折 Growth`** 且样本活跃的合约（如 `NVDA`、`OAI`、`AAPL`、`META`、`AMD`），避开未开 Growth Mode 的全价币（如 `PRL`）。
- **Entropy Builder Code**：**保持留空（0 前端费）**，否则每单会多花 `4bp` 前端费（比底层贵 5 倍）。
- **单笔金额 (`order_usd`)**：建议 **`$50 ~ $200`**（避免 `$20` 部分成交后剩下 `<$10` 无法单独平仓的零头）。
- **每单利润 (`profit_bp`)**：
  - 稳健 0 磨损 / 微利刷分：**`+0.5 ~ +2.0 bp`**；
  - 开启 **`smart_tight`（智能动态紧限价）** + **`hl_ws_order`（WS 极速下单）** + **`lt_chase_retry`（第二腿追补）**；
  - 想要更高成交频率：把信号捕捉模式切为 **`fresh`**（保持 `lag_guard` 开启）。
- **最多几单 (`max_units`)**：按可用保证金设置（如 `10 ~ 30` 单），达到上限自动锁死开仓只平不开；想慢慢平仓出场随时点顶部 **「有序退出」**。
