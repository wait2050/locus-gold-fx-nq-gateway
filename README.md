# Locus Gold, Forex & NQ Local Gateway

面向 [Locus](https://github.com/HZXJason/Locus) 的极轻量本机行情网关（Python 单文件，常驻内存 ~90 MB），无需在 macOS 上常驻 Wine + MT5，即可查看 **黄金、纳指期货及 5 大主流外汇** 的 **2015–2025 历史档案 + 实时行情**。

---

## 一、数据来源与说明

### 1. 历史数据（2015–2025，共 7 个品种，位于 `data/`）

| 品种 | Yahoo 代码 | 1m 条数 | 来源 |
| --- | --- | ---: | --- |
| 黄金 `XAUUSD` | `GC=F` | 3,844,387 | [HistData](https://www.histdata.com/f-a-q/data-files-detailed-specification/) M1 Bid（免费零售源，成交量为 0） |
| 5 大外汇 (`EURUSD` / `GBPUSD` / `USDJPY` / `AUDUSD` / `USDCAD`) | `EURUSD=X` 等 | 各 ~400 万 | HistData M1 Bid（免费零售源，成交量为 0） |
| 纳指期货 `NQ` | `NQ=F` | 3,806,072 | Hugging Face [`danielharkin21/futuresss`](https://huggingface.co/datasets/danielharkin21/futuresss) + Kaggle [`tgtanalytics/nq-futures-1min-bar-2022-2025`](https://www.kaggle.com/datasets/tgtanalytics/nq-futures-1min-bar-2022-2025) 补档（与 TopstepX CME 数据抽样比对约 97% OHLC 一致） |

- **格式**：已预处理为 `1m / 5m / 15m / 60m / 1440m` 月度 gzip JSON 分块（索引见 `data/manifest.json`）。
- **边界**：以上均为**免费公开零售/社区数据**，非交易所官方付费权威源；适合复盘、画线与结构研究，不建议用于精密实盘回测或商用再分发。

### 2. 实时与近期数据（2026 至今）

- **来源**：**Yahoo Finance 免费公开图表接口**（`query1.finance.yahoo.com/v8/finance/chart`，免 Key、免账号，与 Locus 内置美股/外盘期货源一致）。
- **边界**：
  - 期货（`GC=F`、`NQ=F`）存在约 **10–30 分钟延迟**，不适合秒级短线实盘盯盘；
  - 非商用公开接口（网关已做本地缓存 + 后台异步刷新，单人看盘不限流）；
  - 黄金 2015–2025 为现货 `XAUUSD`，2026 至今接 COMEX 期货 `GC=F`，交界处存在正常期现基差。
  - `1h / 4h / 1d / 1w` 全程无缝拼接；`5m / 15m / 30m` 提供近 60 天、`1m` 提供近 7 天实时历史，向左翻至 2025 年及更早自动读本地档案。

---

## 二、网关工作原理

```text
Locus (自定义 API: http://127.0.0.1:18899)
   │
   ▼
server.py (FastAPI)
 ├── Yahoo 兼容层（推荐 · 接入「美股 / 外盘期货」通道）
 │    ├── 命中 GC=F / NQ=F / 5 大外汇 → 合并本地 2015–2025 档案 + Yahoo 实时（跳过周末，无平盘横线）
 │    └── 其他美股（如 AAPL / NVDA）→ 自动透传官方 Yahoo，不影响原有看盘
 └── Binance Spot 兼容层（备选 · 接入「加密」通道，含 REST + WS，自动补休市平盘线）
```

> **给 Locus 作者的实践参考**：
> 1. 加密通道按 7×24 校验连续性，期货/外汇休市会触发 `incomplete candle history`，补平盘线又会在图表出现周末横线；改走 **Yahoo 兼容通道（美股 / 外盘期货）** 可天然跳过周末、周五直连周一。
> 2. 实测在自定义 Yahoo 网关下，Locus 客户端仍会对分时周期套用官方 Yahoo 的历史截断窗口（`60m` 约 725 天、`5m/15m` 约 60 天、`1m` 约 7 天），导致本地 2015–2024 分钟/小时档案在左拖时不会被继续请求。**建议对自定义 Yahoo 网关放开客户端硬截断**（由网关自身决定可返回的历史深度）。
> 3. 如果后续 Locus 支持「离线历史导入本地 OHLCV」或「外盘期货 / 外汇自定义轻量接口」，macOS 用户即可彻底告别 Wine + MT5。

---

## 三、快速使用

```bash
pip install -r requirements.txt
./start.sh   # 启动（默认 http://127.0.0.1:18899），停止运行 ./stop.sh
```

**Locus 配置**：
1. **行情连接 → 接口与代理 → 添加自定义 API 或私有网关**；
2. 选 **「美股」**，API 根地址填 `http://127.0.0.1:18899`，令牌留空，点 **保存并启用**；
3. 搜索 **`GC=F`**（黄金）、**`NQ=F`**（纳指）或 **`EURUSD=X` / `GBPUSD=X` / `USDJPY=X` / `AUDUSD=X` / `USDCAD=X`** 即可看图。
