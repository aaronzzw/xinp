# Prediction Bot

## Overview

This Rust-based prediction bot automates trading on Polymarket, integrating with Ethereum blockchain networks via Ethers-rs. Its core purpose is to execute prediction market operations, aiming for automated and strategic participation. The project includes a real-time dashboard for monitoring and operates in dry-run and live modes, focusing on robust decision-making and execution.

## User Preferences

Preferred communication style: Simple, everyday language.

## System Architecture

### UI/UX Decisions
The application includes a real-time dashboard accessible at `http://localhost:5000` for monitoring live round information, YES/NO prices from WebSocket feed, account balance, PnL, win rate, and recent trades. It features a single shared CLOB WebSocket for process-wide connection to Polymarket, providing real-time `best_bid`/`best_ask` prices.

### Technical Implementations
The bot is built with Rust (version 1.88.0) and leverages the Ethers-rs ecosystem for Ethereum interaction, including `ethers-core`, `ethers-contract`, and `ethers-providers`. Cryptographic operations utilize `coins-bip32`, `coins-bip39`, `eth-keystore`, `k256`, SHA2, and Keccak. Network communication is handled by Reqwest with rustls TLS backend and a Tokio-based async runtime. Data serialization uses Serde with JSON support.

### Feature Specifications
- **Dry-Run Mode**: Simulates trading with real CLOB prices and full state machine execution without placing on-chain orders. It logs intended actions for validation.
- **Live Mode**: Executes real trades on Polymarket using predefined profiles (Conservative, Core, Aggressive) with configurable trigger thresholds, hedge targets, and time windows.
- **State Machine**: Manages trading states (FLAT, LEG1_OPEN, HEDGED) with explicit triggers for transitions.
- **Parameter Regimes**: Fixed profiles define `move_pct`, `sum_target`, `window_min`, and `escape_sec` for strategy customization.
- **Governance System**: Implements a three-layer governance system including a daily loss governor, market quality filter, and a consecutive failure kill-switch to ensure responsible trading.
- **Round Switch Integrity**: Ensures seamless and safe transitions between prediction rounds, including auto-abandonment of cycles, state clearing, and token ID validation.
- **Strategy Logic**: Accurate `move_pct` trigger, `FOK` order type, `sumTarget` hedging, and `ForcedHedge` with retry logic.
- **System Stability**: Features robust WebSocket and REST client implementations with reconnect mechanisms, exponential backoff, and error handling. Process stability is managed via a supervisor pattern, panic hooks, and heartbeat logging.

### System Design Choices
- **Asynchronous Architecture**: Built on Tokio for efficient concurrent operations.
- **Contract-first Development**: Utilizes `abigen` for compile-time smart contract bindings.
- **Parameter Regimes**: Enforces distinct trading profiles for controlled strategy execution.
- **Robust Error Handling**: Comprehensive handling for network errors, API rate limits, and process panics.

## External Dependencies

### Blockchain Services
- **Ethereum RPC**: For connecting to Ethereum nodes.
- **Etherscan API**: For contract verification and fetching chain data.

### Cryptographic Libraries
- `AES/CTR`: For keystore encryption.
- `RLP encoding`: For Ethereum transaction serialization.

### Third-party Integrations
- **Polymarket CLOB WebSocket**: `wss://ws-subscriptions-clob.polymarket.com/ws/market` for real-time orderbook data.
- **Polymarket Gamma API**: `https://gamma-api.polymarket.com` for dynamic token_id per round.
- **Polymarket CLOB REST API**: `https://clob.polymarket.com/order` for order submission.

## Dry-Run Validation System

### Profile Parameters
| Profile | move_pct | sum_target | window_min | escape_sec |
|---------|----------|------------|------------|------------|
| CONSERVATIVE | 0.18% | 0.97 | 1 | 45s |
| CORE (default) | 0.15% | 0.95 | 2 | 30s |
| AGGRESSIVE | 0.12% | 0.93 | 3 | 20s |

### Warmup Period
- 每个 cycle 开始后有 10 秒预热期
- 预热期间不触发任何交易信号
- 日志标识: `WARMUP(Ns)` → `[WARMUP] Complete. Baseline price set`

### YES-Only Price Filter (Critical Fix 2026-01-04)
- WebSocket 同时订阅 YES 和 NO token
- `process_message_with_filter()` 只处理 YES token 的价格更新
- 避免 YES/NO 价格混淆导致虚假套利信号

### Dashboard WebSocket Stability Fix (2026-01-05)
- 修复连接循环问题：关闭连接时会触发 on('close') 自动重连
- `isIntentionalClose` 标志绑定到 ws 实例而非全局变量，避免竞态条件
- 连接现在稳定，不再每5秒断开

### TUI 控制台 (2026-01-05)
- 新增终端控制界面 `cargo run --bin console`
- 使用 ratatui/crossterm 构建
- 面板: 市场信息、对冲状态、活跃订单、历史记录、API配置状态、状态日志
- API配置面板：显示各环境变量配置状态（OK/未配置），不暴露实际值
- 键盘控制: [Q]退出 [S]启动/停止 [D]DryRun [1/2/3]策略 [+/-]下注额

### Validation Scenarios
- **A:STABLE** - 市场平稳，价格在 baseline 附近
- **B:DROP** → **B:HEDGE_OK** - 暴跌触发，sum 达标成功套利
- **C:WAIT_ESCAPE** - 等待逃生超时
- **D:ROUND_SWITCH** - Round 切换瞬间终止当前 cycle

---

## Production Deployment Guide (2026-01-05)

### Required Environment Variables

```bash
export POLYMARKET_API_KEY="your_api_key"
export POLYMARKET_API_SECRET="your_api_secret"
export POLYMARKET_PASSPHRASE="your_passphrase"
export WALLET_PRIVATE_KEY="your_private_key_without_0x"
```

### Available Binaries

| Binary | Purpose | Command |
|--------|---------|---------|
| `dry-run` | Validate strategy with real prices, no orders | `./dry-run <cycles> <size> <profile>` |
| `simulate` | Simulation with live prices | `./simulate <trades> <size> <profile>` |
| `mainnet_live` | LIVE TRADING | `./mainnet_live <size> <profile>` |
| `live_unit_test` | Test order execution | `./live_unit_test <size>` |

### Deployment Steps

1. **Copy binaries to your server**:
   ```bash
   scp target/release/dry-run target/release/mainnet_live user@server:/path/to/bot/
   ```

2. **Set environment variables** (use `.env` file or export):
   ```bash
   source .env
   ```

3. **Run dry-run first** to validate:
   ```bash
   ./dry-run 10 10 core
   ```

4. **Run live unit test** (small $5 order) to verify API access:
   ```bash
   ./live_unit_test 5
   ```

5. **Start live trading**:
   ```bash
   ./mainnet_live 10 core
   ```

### Profile Selection

- **conservative**: Lower risk, slower triggers (move_pct=0.18%)
- **core**: Balanced (move_pct=0.15%) - RECOMMENDED
- **aggressive**: Higher frequency (move_pct=0.12%)

### Important Notes

1. **Cloudflare Blocking**: The CLOB REST API (`clob.polymarket.com`) blocks cloud provider IPs (AWS, GCP, Replit). Deploy on residential IP or use proxy.

2. **WebSocket Data**: Always works regardless of IP.

3. **Recommended Setup**:
   - Use `screen` or `tmux` for persistent sessions
   - Monitor logs for `[HALT]` or `[ERROR]` messages
   - Daily loss limit triggers automatic shutdown

### Log Monitoring

```bash
# Watch live output
./mainnet_live 10 core 2>&1 | tee bot.log

# Search for errors
grep -E "\[ERROR\]|\[HALT\]|\[WARN\]" bot.log
```

### Governance Limits

- Daily loss limit: $100 (configurable in governor.rs)
- Consecutive failure kill-switch: 5 failures
- Market quality filter: Requires valid bid/ask spread

---

## 持久后台运行 (Persistent Background Running)

在服务器上运行时，即使关闭终端或网页，bot 也需要持续运行。以下是推荐的方法：

### 方法一：使用 tmux（推荐）

```bash
# 安装 tmux (如未安装)
sudo apt install tmux

# 创建新的 tmux 会话
tmux new -s polybot

# 在 tmux 会话中启动 bot
source .env
./mainnet_live 10 core

# 分离会话（bot 继续在后台运行）
# 按 Ctrl+B，然后按 D

# 重新连接到会话
tmux attach -t polybot

# 查看所有会话
tmux ls

# 关闭会话
tmux kill-session -t polybot
```

### 方法二：使用 screen

```bash
# 安装 screen
sudo apt install screen

# 创建新会话
screen -S polybot

# 启动 bot
source .env
./mainnet_live 10 core

# 分离会话：按 Ctrl+A，然后按 D

# 重新连接
screen -r polybot
```

### 方法三：使用 systemd（生产环境推荐）

创建 systemd 服务文件 `/etc/systemd/system/polybot.service`：

```ini
[Unit]
Description=Polymarket Prediction Bot
After=network.target

[Service]
Type=simple
User=your_username
WorkingDirectory=/path/to/bot
EnvironmentFile=/path/to/bot/.env
ExecStart=/path/to/bot/mainnet_live 10 core
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
```

然后：

```bash
# 重载 systemd
sudo systemctl daemon-reload

# 启动服务
sudo systemctl start polybot

# 设置开机自启
sudo systemctl enable polybot

# 查看状态
sudo systemctl status polybot

# 查看日志
journalctl -u polybot -f
```

### 环境变量文件 (.env)

创建 `.env` 文件保存环境变量：

```bash
POLYMARKET_API_KEY=your_api_key
POLYMARKET_API_SECRET=your_api_secret
POLYMARKET_PASSPHRASE=your_passphrase
WALLET_PRIVATE_KEY=your_private_key_without_0x
```

**安全提示**：确保 `.env` 文件权限为 600：
```bash
chmod 600 .env
```
