# 量化回测

## 工作台隔夜日线模拟

工作台新建回测提交 `BACKTEST`，固定使用 T+1 买入、T+2 卖出的日线模拟。填写一个日期区间和交易成本，候选使用已归档的短期排名。

```json
{
  "assetType": "STOCK",
  "group": "MAIN",
  "mode": "overnightDaily",
  "strategy": "short",
  "dateRange": {"startDate": "2026-12-01", "endDate": "2026-12-07"},
  "costs": {"buyCommission": 0.0001, "sellCommission": 0.0001, "minCommission": 0, "sellTax": 0.0005, "slippagePerShare": 0.01}
}
```

每天取收盘后至下一交易日 09:30 前实际完成的最新可见研究批次，读取全部短期入选候选。原批次的信号时点限制 ATR20 所用历史行情的可见性，T+1 与 T+2 使用任务开始时已归档的日线。T+1 回踩后站回确认位时，两种日线路径均触发才模拟买入。T+2 按跳空、目标位、失效位或收盘规则退出。T 是盘后信号日。T+1 与 T+2 按实际交易日历顺延，跳过周末和休市日。三个交易日均在所选区间内时才模拟撮合。

每个候选信号独立模拟，以每笔 100 股折算最低佣金。摘要给出成交数、胜率、平均单笔净收益和最大单笔亏损。`coverage` 记录每日排名来源、迟到、缺少窗口以及未触发或数据不足的数量，`trades` 记录模拟成交和候选行锚点，`evidence` 记录行情版本。此模式展示独立单笔结果，通过「日线模拟」标识区分三段式正式回测。

## 三段式 API 与历史报告

三段式请求由现有 API 接收。Python 加载冻结的历史证券、行情和开盘证据，再调用 AKQuant 0.4.7 日频引擎。旧请求可传已归档研究任务或有可比历史状态的自选标的。只支持 `frequency=daily`、`signalTime=close`；第一个交易日的收盘信号最早于下一交易日开盘尝试买入，买入后最早下一交易日卖出。证券范围为沪深主板 A 股，比较基准为沪深 300。

回测收盘信号使用与选股研究相同的 `2.0.0` 评分。确认因子缺失时按 0.5 位次计入，入选所需的原策略因子和交易证据仍须齐备。[因子口径](data-and-factors.md)

### 撮合输入

- `strategy`：`short`、`medium`、`long`；`assetType` 为 `STOCK`，`group` 为 `MAIN`；`dataVersion`、`factorVersion`：非空版本标识。
- `coverage`：`calendar`、`universe`、`statuses`、`limits`、`openLiquidity`、`corporateActions`、`benchmark`、`factors` 全为布尔 `true`，同时提供非空 `evidenceVersion`。覆盖状态由后台逐日核验后内部传递给引擎。
- `costs`：`buyCommission`、`sellCommission`、`sellTax`、`slippage` 均为小于 1 的非负费率，`minCommission` 为单笔最低佣金（元）。不得省略或预置成本。
- `days`：交易日按日期递增，服务端读取已验证的完整交易日历；每一天提供 `date`、`benchmarkClose`、带时区的 `benchmarkAvailableAt` 和 `items`。
- `items`：每个交易日均包含整个回测区间证券集合的状态，上市前及退市后也需提供 `listed=false` 记录。每条包括 `symbol`、`assetType`、`group`、`listed`、`st`、`suspended`、`statusAvailableAt`、`corporateActions`。状态必须在当天 09:30 前可见，权益事件必须显式传入空数组；非空则拒绝。
- 在市证券还需提供不复权 `close`、`closeAvailableAt` 以及 `signal`：`eligible`、0 到 1 的 `score`（入选时必需）、`trendBelow`、`availableAt`；信号和收盘价只能当日 15:00 后可见。停牌证券若缺当日收盘价，使用有证据的最近收盘价估值，结果保留 `valuationFrom` 所对应的证据日期；缺估值则该区间不可用。
- 在市且不停牌证券还需提供不复权 `open`、`high`、`low`、`volume`（股）、`upperLimit`、`lowerLimit`；另外必须有已核验当日 09:30 时可执行的 `openBuyVolume`、`openSellVolume`（股）及 `openAvailableAt`。全天最高、最低、成交量只用于数据一致性检查，不用于判断开盘成交。日K 本身不能证明开盘可执行数量，缺少证据时应拒绝。
- 时间格式示例：`2024-01-02T09:30:00+08:00`。信号、行情、状态和基准的历史可见性均必须有独立依据；上游不得用最新修订数据冒充历史可见数据。

### 输出与限制

- 缺少上述任意必需字段、历史数据不完整、有权益事件、输入非日频等情况返回 `{"status":"INVALID","reasons":["..."]}`。
- 满足输入约束后输出 `status=LIMITED`、`reasons`、`assumptions`、`orders`、`trades`、`equity`、`positions`、`metrics`；即使盘口数量有证据，开盘价格与滑点仍是近似撮合，无法保证排队成交。
- 每日按次日开盘依次尝试已有卖单和前一交易日信号买单，涨停买入与跌停卖出保守记作未成交，卖单继续等待；买单有效期为下一交易日。持仓上限两只，每只购买预算为上日净值的 45%，买入数量为 100 股整数倍。
- 从买入后第一个交易日起计持有天数；持有到策略上限时下一次可成交开盘退出，跌破均线在最短持有期后于收盘触发次日卖出。短/中/长收盘止损触发为 5%/8%/12%，组合净值较高点回撤 10% 暂停买入且不自动恢复。
- 不支持分红、拆分、配股等权益事件处理，存在事件的区间必须拒绝，不能当作零事件。持仓退市后无处置资料亦拒绝。跨时间股票池和指数成分、证据真实性、数据复权和因子重算由上游保证。
- `metrics` 年化按 252 个交易日、夏普无风险利率为零，波动或样本不足时值为 `null`；换手率为买卖成交额合计除以平均净值；`recoveryDays=null` 可能表示尚未恢复或没有回撤。
- 盈亏比是已平仓盈利交易平均收益率除以亏损交易平均收益率的绝对值，单笔收益率以含买入佣金的投入成本为分母，收益扣除买卖费用和卖出税费；无盈利或无亏损交易时 `profitLossRatio` 为 `null`，`profitLossRatioReason` 说明原因。
