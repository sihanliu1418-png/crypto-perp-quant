# 加密货币永续合约截面多空策略：从研究到模拟交易

> **English summary.** An end-to-end quant project on Binance USDT-margined perpetual futures (20 large coins, 2021–2026). The research moves from minute-level ML forecasting (the signal is real but cannot pay for trading costs) to a daily cross-sectional long–short strategy that combines 14-day momentum with 7-day funding rates. The strategy is selected on the first half of the sample, tested out-of-sample on the second half with full costs (taker fee, slippage, funding), and put through nine robustness checks whose pass criteria were fixed before running them. It is deployed on a cloud server as an automated paper-trading system: a redundant WebSocket market-data recorder, fills simulated by walking the live order book, a ledger reconciled period-by-period against the backtest formula, and a live web dashboard. No real money is traded.

用币安 USDT 永续合约 20 个大币 2021–2026 年的数据，从分钟级的机器学习预测一路做到日频的多空策略，再到部署在云服务器上 7×24 小时自动运行的模拟交易系统。

**主要结果**（真实数据，样本外，扣除手续费、滑点和资金费）：

- 样本外期间（2024-06 至 2026-10）夏普 1.56，t = 2.41，最大回撤 −24%，83% 的月份赚钱。
- 9 项事先定好标准的稳健性检验：6 项通过、3 项说不清、0 项不通过。
- 把"做多大币、做空山寨币"的影响回归掉之后，超额收益仍然显著（t = 2.43）。
- 资金费和动量两个信号赚钱的年份互补，组合后每一年都是正收益。

这些数字有明确的局限，见[已知局限](#已知局限)。

---

## 研究路线

每一步都是被上一步的结论推着走的，包括失败的结论。

| # | Notebook | 要回答的问题 | 结论 |
|---|---|---|---|
| 01 | [分钟级信号与 LightGBM](notebooks/01_minute_signals_lightgbm.ipynb) | 能不能预测 15 分钟后 20 个币谁强谁弱？ | 有一点预测力，"短期涨多了会回落"最明显 |
| 02 | [滚动验证](notebooks/02_walk_forward.ipynb) | 复杂模型能不能稳定赢过简单规则？ | 每月滚动考试四十来次：模型略好于简单规则 |
| 03 | [交易成本](notebooks/03_trading_costs.ipynb) | 扣掉手续费还能赚钱吗？ | **不能。** 每成交 1 万元纸面上只赚 0.23 元，最便宜的手续费也要 2 元 |
| 04 | [日频因子与策略](notebooks/04_daily_factors_and_strategy.ipynb) | 把预测拉长到 1–14 天，加上资金费、持仓量等线索呢？ | 前一半时间挑出"动量 + 资金费"组合、每 3 天换仓；后一半样本外扣费后仍然赚钱 |
| 05 | [稳健性检查](notebooks/05_robustness_checks.ipynb) | 是挑参数挑出来的，还是运气？ | 见下文 |

## 策略

- **股票池**：币安 USDT 永续合约里的 20 个大币：BTC ETH BNB SOL XRP DOGE ADA TRX AVAX LINK DOT LTC BCH ATOM ETC XLM FIL UNI NEAR AAVE。
- **打分**：每天 UTC 0 点（北京时间 8 点）给每个币打分：
  `分数 = 平均( 过去 14 天涨幅的横截面名次 , −过去 7 天资金费之和的横截面名次 )`
- **持仓**：分数最高的 4 个做多，最低的 4 个做空，每个占本金的 1/4。每 3 天换一次仓，做完决定 1 小时后再成交。
- **成本**：吃单手续费 0.05%，加滑点 0.01%；资金费按实际结算记账，做多的付钱，做空的收钱。
- **直觉**：
  - 资金费高，说明做多的人太拥挤，之后容易跌，而且做空它还能收资金费。
  - 动量是指 1–4 周的涨跌趋势容易延续。

## 主要结果

时间分三段：

- **早期**（2021-02 至 2022-01）：从没用来挑选任何东西。
- **前一半**（2022-02 至 2024-05）：用来挑信号和参数。
- **后一半**（2024-06 至 2026-10）：样本外检验。

表里是扣除全部成本后的年化收益（单利），括号里是 t 值：

| 信号 | 早期 | 前一半 | 后一半（样本外） |
|---|---|---|---|
| **动量 + 资金费（选中）** | +241%（2.65） | +58%（2.42） | **+72%（2.41）** |
| 只用资金费 | +240%（2.53） | +18%（0.76） | +49%（1.74） |
| 只用动量 | +96%（1.09） | +76%（2.35） | +34%（1.01） |

**+72% 是偏运气好的那一种设置。** 换仓的钟点和起始日都可以随便定，同样的策略换个起始日，结果差别很大。72 种合理的组合里，这一种排第 16；所有组合的中位数是一年 +50%，最差 +7%。

### 两个信号互补

| 年份 | 动量 + 资金费 | 只用资金费 | 只用动量 | 对照：做多 BTC+ETH、做空其余 18 个 |
|---|---|---|---|---|
| 2021 | +224% | +228% | +86% | −84% |
| 2022 | +61% | +26% | +88% | +11% |
| 2023 | +60% | +4% | +72% | −9% |
| 2024 | +104% | +60% | +78% | −15% |
| 2025 | +45% | +57% | +10% | +29% |
| 2026（1–10 月） | +52% | +21% | +19% | −6% |

2022–2023 年资金费几乎不赚钱，靠动量撑着；2025 年正好反过来。两个各自不稳的信号，因为赚钱的年份错开了，组合后每一年都是正的。

### 稳健性检查（通过标准在运行之前写死）

| # | 检查 | 结果 | 判定 |
|---|---|---|---|
| 1 | 换决定的钟点和起始日（24 × 3 = 72 种） | 72 种全部赚钱，中位数一年 +50% | ✓ |
| 2 | 附近的参数（每 2/3/4 天换仓 × 多空各 3/4/5 个） | 9 种全部赚钱 | ✓ |
| 3 | 回看天数（资金费 3/7/14 天 × 动量 7/14/28 天） | 9 种里 8 种赚钱 | ? |
| 4 | 只用资金费 | 一年 +49%，t = 1.74 | ? |
| 5 | 往前多看一年（从没用来挑选） | 一年 +241%，t = 2.65 | ✓ |
| 6 | 去掉最好的 2 个月 | 一年 +49%，t = 2.19 | ✓ |
| 7 | 收益是不是靠一个币 | XLM 一个币占 31%（标准是 30% 以下） | ? |
| 8 | 回归"做多大币、做空山寨币"这个因子 | β = −0.42（t = −5.7），α 一年 +68.5%（t = 2.43） | ✓ |
| 9 | 和 1000 个随机选币的组合比（扣费前） | 比 99.9% 的随机组合好 | ✓ |

**第 1–3 项只能说明不是挑参数挑出来的，不能说明不是运气。** 这些变体买的基本是同一批币，彼此高度相关。在纯随机的模拟数据上测试过：在 t ≈ 1.7 的情况下，这些变体同样会 100%"赚钱"（见 notebook 05 第 5 节）。真正能防运气的，只有第 5 项（从未用过的时间段）和第 8 项。

## 已知局限

1. **幸存者偏差。** 这 20 个币是按"到 2026 年还是大币"挑出来的。期间退市或掉出前列的币没有包括进来，收益会被高估。这是最大的问题。
2. **样本外只有约 2.4 年、一个时间段**，t ≈ 2.4，不算很强的证据。
3. **起始日的运气成分大。** 见上文，更现实的预期是一年 +50% 左右，不是 +72%。
4. **收益集中。** 后一半 31% 的利润来自 XLM，主要是 2024 年 11 月那一轮暴涨；前 3 个币合计占 71%。
5. **做空可能被拉爆。** 2023-07-11 做空 XRP 时赶上 Ripple 案判决，3 天涨了 65%，这一个持仓就亏掉本金的 16%。
6. **动量对回看天数敏感。** 只用动量时，看 14 天一年 +28%，看 28 天一年 −43%。
7. **没研究容量。** 这个策略能放多少钱、大单的冲击成本有多大，都没做；模拟盘只按前 20 档挂单估算。
8. **2021 年的 +241% 是极端行情**，同期最大回撤 −48%，不代表常态。

---

## 模拟交易系统（`live/`）

部署在一台云服务器（Ubuntu）上，三个程序互相独立，只用币安公开接口，不需要 API key，也不碰任何账户。

```mermaid
flowchart LR
  V[data.binance.vision<br/>历史数据] --> N[notebooks 01–05<br/>研究与回测]
  N --> S{选定的策略}
  B[币安 WebSocket / REST] --> REC[recorder.py<br/>行情记录器 7×24]
  B --> P[paper.py<br/>模拟盘，每小时运行]
  S --> P
  REC --> L[(live.db<br/>每分钟价格)]
  P --> PD[(paper.db<br/>账本)]
  L --> D[dashboard.py<br/>网页看板]
  PD --> D
```

**`recorder.py`：行情记录器**

- 同时开 2 条 WebSocket 连接互为备份，谁先收到用谁的。
- 30 秒收不到消息就重连，重连等待时间逐次加倍。
- 币安每条连接最多保持 24 小时，这里提前主动换线，两条线换线的时间错开。
- 每 20 秒检查一次缺失的分钟，用 REST 补上；重启后自动补回停机期间的数据。
- 每条数据都记下收到时间和来源（实时推送 / 事后补），之后能比较"实时拿到的数据"和"历史数据"差多少。

**`paper.py`：模拟盘**

- 本金分成 3 份，每天轮流换其中一份。这样不赌某一个起始日，结果接近回测里 3 个起始日的平均。
- **成交价**：按成交那一刻真实的挂单簿一档一档吃，算出成交均价，而不是直接用收盘价。
- **下单数量**按交易所规定的最小单位取整；低于最低下单金额的单子不下。
- **资金费**按每次结算的真实费率乘以当时的标记价格记账。
- **异常处理**：数据取不到就下个小时重试；超过 20 小时还没成交，这次换仓算错过；所有记账在一个数据库事务里完成，中途出错就全部不算。
- **和回测对账**：用回测的公式把每个持仓期再算一遍，把模拟盘和回测的差距拆成价格涨跌、资金费、成交价偏差、手续费四项。

**`dashboard.py`：网页看板**

只读，显示收益曲线（每分钟更新）、回撤、20 个币的实时价格、持仓、成交记录和每日打分。

![看板总览](docs/dashboard_overview_demo.png)
*界面示意。图中是测试用的合成数据，不是真实收益。*

**状态**：模拟盘从 2026-11-28 开始运行。几个月的模拟盘证明不了策略能赚钱，它的价值在于检验整条流水线能否自动运行，以及真实成交和回测假设差多少。

## 测试（`tests/`）

| 文件 | 测什么 |
|---|---|
| `mock_fapi.py` | 一个假的币安接口：合成行情、可以控制的"假时钟"，可以注入故障 |
| `test_paper_vs_backtest.py` | 让模拟盘按小时跑一个多月，再用 notebook 里的回测函数原样算一遍：**选币 29/29 一致，逐期收益误差小于 1e-7** |
| `test_paper_robustness.py` | 停机 30 小时、挂单簿接口连续失败、两个进程同时运行；用两种独立的算法核对账本，误差小于 1e-11 |
| `mock_binance_vision.py` | 测试下载脚本：缺失的小时、表头不一致、校验和错误、时间格式不统一 |
| `make_dashboard_demo_data.py` | 生成看板演示用的合成数据 |

```bash
python tests/test_paper_vs_backtest.py tight 0
python tests/test_paper_robustness.py
```

## 目录结构

```
├── download_binance.py          # 1 分钟 K 线（notebook 01–03 用）
├── download_binance_hourly.py   # 1 小时 K 线 + 资金费 + 溢价 + 持仓量（notebook 04–05 用）
├── notebooks/                   # 研究，01–05
├── live/
│   ├── recorder.py   setup_server.sh      # 行情记录器
│   ├── paper.py      setup_paper.sh       # 模拟盘
│   ├── dashboard.py  setup_dashboard.sh   # 网页看板
│   └── dashboard_src.html  build_dashboard.py  dashboard.html   # 看板网页（build 后内嵌 uPlot）
├── tests/
└── docs/
```

## 怎么复现

```bash
pip install -r requirements.txt

# 1. 下载数据（来自 data.binance.vision，免费，不需要账号）
python download_binance_hourly.py --probe   # 先试下几个文件，检查格式
python download_binance_hourly.py           # 正式下载并整理，约半小时到一小时

# 2. 打开 notebooks/ 依次运行。原始结果是在 Kaggle 上跑的：数据上传成 Dataset，Add Input 即可
```

部署到服务器（Ubuntu 22.04 / 24.04，服务器所在地区不能被币安限制）：

```bash
bash live/setup_server.sh       # 行情记录器
bash live/setup_paper.sh        # 模拟盘（会先测试接口能不能访问）
bash live/setup_dashboard.sh    # 网页看板，默认只允许本机访问，用 SSH 隧道打开
```

## 免责声明

仅用于学习和研究。不进行真实交易，不构成任何投资建议。加密货币合约波动极大，可能在短时间内损失全部本金。

## License

MIT。`live/dashboard.html` 内嵌了 [uPlot](https://github.com/leeoniya/uPlot)（MIT License）。
