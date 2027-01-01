# Locus Gold, Forex & NQ Local Gateway（黄金 / 外汇 / 纳指历史档案 + 实时行情轻量网关）

面向 [Locus](https://github.com/HZXJason/Locus) 桌面看盘终端的极轻量本机行情网关（Python 单文件服务，常驻内存 ~90 MB），无需在 macOS 上常驻 Wine + MT5，即可在 Locus 中直接查看 **黄金、纳指期货与 5 大主流外汇货币对** 的 **11 年本地分钟级历史档案（2015–2025）+ 2026 至今实时行情**。

---

## 一、数据来源说明

仓库 `data/` 目录仅包含以下 **7 个品种** 的预处理历史档案（按年/周期/月拆分为 `gzip` 压缩 JSON 分块，索引与 SHA-256 校验信息位于 `data/manifest.json`）：

| 品种 | Yahoo 代码 / 加密通道代码 | 本地档案范围 | 本地 1 分钟 K 线数 | 数据来源与处理说明 |
| --- | --- | --- | ---: | --- |
| **黄金 `XAUUSD`** | `GC=F` / `XAUUSDT` | `2015–2025` | `3,844,387` | [HistData](https://www.histdata.com/f-a-q/data-files-detailed-specification/) Generic ASCII M1 Bid 报价 |
| **欧元/美元 `EURUSD`** | `EURUSD=X` / `EURUSDT` | `2015–2025` | `4,043,104` | HistData Generic ASCII M1 Bid 报价 |
| **英镑/美元 `GBPUSD`** | `GBPUSD=X` / `GBPUSDT` | `2015–2025` | `4,041,766` | HistData Generic ASCII M1 Bid 报价 |
| **美元/日元 `USDJPY`** | `USDJPY=X` (`JPY=X`) / `USDJPYUSDT` | `2015–2025` | `4,040,502` | HistData Generic ASCII M1 Bid 报价 |
| **澳元/美元 `AUDUSD`** | `AUDUSD=X` / `AUDUSDT` | `2015–2025` | `4,028,957` | HistData Generic ASCII M1 Bid 报价 |
| **美元/加元 `USDCAD`** | `USDCAD=X` (`CAD=X`) / `USDCADUSDT` | `2015–2025` | `4,021,753` | HistData Generic ASCII M1 Bid 报价 |
| **纳指期货 `NQ`** | `NQ=F` / `NQUSDT` | `2015–2025` | `3,806,072` | 主源：Hugging Face [`danielharkin21/futuresss`](https://huggingface.co/datasets/danielharkin21/futuresss)；2025-10-26~31 缺口由 Kaggle [`tgtanalytics/nq-futures-1min-bar-2022-2025`](https://www.kaggle.com/datasets/tgtanalytics/nq-futures-1min-bar-2022-2025) 经重叠核对补齐（6,900 根） |

- **本地档案格式**：所有品种均预聚合为 `1m / 5m / 15m / 60m / 1440m` 月度 `.bin` 分块（`gzip` 压缩的 `[time_sec, open, high, low, close, volume]` JSON 数组）。HistData 源按官方规范由固定 EST（UTC−5）转为 UTC，无伪造成交量；NQ 期货源按 `America/Chicago` 分钟结束时间转 UTC 对齐分钟开盘时间，保留合约成交量。
- **2026 至今与实时行情**：直连 Yahoo Finance `/v8/finance/chart`（`GC=F`、`NQ=F`、`EURUSD=X`、`GBPUSD=X`、`USDJPY=X`、`AUDUSD=X`、`USDCAD=X`），网关做短 TTL 缓存与后台异步刷新（stale-while-revalidate），并将最新 `regularMarketPrice` 折叠进当前未收盘 K 线。
  - `1h / 2h / 4h / 1d / 1w / 1M`：Yahoo 覆盖 2 年小时线与全量日线，与本地 2015–2025 档案跨年无缝拼接；
  - `5m / 15m / 30m` 提供近 60 天实时历史、`1m` 提供近 7 天实时历史，向左翻到 2025 年及更早自动无缝读取本地分钟档案。
- **合规说明**：本仓库数据仅供个人本地研究、复盘与技术方案演示，请遵守各原始数据源的使用条款。

---

## 二、网关工作原理

```text
                        ┌──────────────────────────────────────────────┐
                        │  Locus 桌面端（自定义 API / 私有网关）         │
                        │  http://127.0.0.1:18899                      │
                        └──────────────────────┬───────────────────────┘
                                               │
                                               ▼
┌──────────────────────────────────────────────────────────────────────────────────┐
│                        locus-gateway/server.py (FastAPI)                         │
│                                                                                  │
│  1. Yahoo Finance 兼容层（推荐 · 接入 Locus「美股 / 外盘期货」通道）                │
│     • GET /v8/finance/chart/{GC=F | NQ=F | EURUSD=X | GBPUSD=X | ...}            │
│       → 合并本地 2015–2025 档案 + 2026–实时 Yahoo K 线（不补周末平盘线）            │
│     • GET /v8/finance/chart/{其他美股如 AAPL/NVDA}、/v7/finance/quote 等           │
│       → 透明透传至官方 query1.finance.yahoo.com，不破坏原有美股行情                 │
│                                                                                  │
│  2. Binance Spot 兼容层（备选 · 接入 Locus「加密」通道）                           │
│     • REST: /api/v3/ping, /time, /exchangeInfo, /klines, /ticker/24hr, /price    │
│     • WS:   /ws, /ws/{stream}, /stream                                           │
│     • 针对加密通道 7×24 连续性校验，自动对休市/维护时段补零量平盘过渡 K 线           │
└──────────────────────────────┬─────────────────────────┬─────────────────────────┘
                               │                         │
                               ▼                         ▼
                  本地 LRU 缓存分块读取             Yahoo Finance 实时拉取
                  data/{XAUUSD,NQ,FX}              期货/外汇 + 透传美股
                  （gzip JSON，毫秒级响应）          （内存缓存 + 后台异步刷新）
```

### 实践总结（给 Locus 作者的参考）
1. **为什么最终推荐走「美股 / 外盘期货（Yahoo 兼容）」而不是「加密（Binance 兼容）」**：
   - Locus 的「加密」通道严格按 **7×24 小时无休**校验 K 线连续性，遇到 CME 每日 1 小时休市维护或周末休市会触发 `incomplete candle history: Missing regular-session candles after ...`；即便在网关侧补零成交量平盘线绕过校验，图表上也会在周六周日多出连续平盘横线。
   - 而 Locus 的 **「外盘期货 / 美股」Yahoo 通道**原生按传统市场日历渲染，直接跳过周末和休市时段，周五收盘无缝连到周一开盘，体验非常干净。
2. **建议**：
   - 如果未来 Locus 的「离线历史」能支持直接导入本地标准 OHLCV 档案，或在「外盘期货 / 外汇」市场下开放自定义 HTTP/WS 轻量网关接口（无需依赖本机 Wine + MT5），macOS 用户的资源占用和黄金/外汇看盘体验会大幅提升。

---

## 三、快速启动与接入 Locus

### 1. 安装依赖并启动网关

需要 Python 3.10+：

```bash
pip install -r requirements.txt
./start.sh
```

默认监听 `http://127.0.0.1:18899`（可通过环境变量 `LOCUS_GW_PORT` 修改端口，`LOCUS_GW_ARCHIVE_ROOT` 自定义数据目录）。停止服务运行 `./stop.sh`。

### 2. 在 Locus 中配置（推荐：美股 / 外盘期货通道）

1. 打开 Locus **「行情连接 → 接口与代理 → 添加自定义 API 或私有网关」**；
2. 顶部标签选择 **「美股」**；
3. **API 根地址** 填入 `http://127.0.0.1:18899`，访问令牌留空，点击 **「保存并启用」**；
4. 回到主界面搜索：
   - 外盘期货：**`GC=F`**（黄金）、**`NQ=F`**（纳指）
   - 外汇（Yahoo 代码）：**`EURUSD=X`**、**`GBPUSD=X`**、**`USDJPY=X`**、**`AUDUSD=X`**、**`USDCAD=X`**

---

## 四、目录结构

```text
.
├── server.py           # 网关主程序（Yahoo Finance + Binance Spot 双协议兼容）
├── start.sh            # 一键后台启动脚本
├── stop.sh             # 一键停止脚本
├── requirements.txt    # Python 依赖
├── data/
│   ├── manifest.json   # 7 个品种的历史档案索引与 SHA-256 校验
│   ├── XAUUSD/         # 2015–2025 黄金分钟及多周期档案
│   ├── NQ/             # 2015–2025 纳指分钟及多周期档案
│   ├── EURUSD/         # 2015–2025 欧元/美元档案
│   ├── GBPUSD/         # 2015–2025 英镑/美元档案
│   ├── USDJPY/         # 2015–2025 美元/日元档案
│   ├── AUDUSD/         # 2015–2025 澳元/美元档案
│   └── USDCAD/         # 2015–2025 美元/加元档案
└── README.md
```
