# 新浪盘后量化工作台

## 职责与运行依赖

Python 负责新浪 AKShare 采集、MySQL 入库、日频因子、回测、任务持久化及 DeepSeek。Java 通过内部接口传递已认证账号并展示结果。Redis 继续负责共享日历、来源执行配额、冷却和限频。量化资产行情由 AKShare 的新浪接口采集，回测由 AKQuant 执行。

使用 Python 3.12、AKShare 1.20.70、AKQuant 0.4.7 及 MySQL 8.0 以上。部署前在独立研究库执行 `sql/quant_research.sql`，为 Python 配置该库读写权限。数据库启用 MySQL 的默认 `caching_sha2_password` 时由 PyMySQL 的 RSA 依赖支持。真实 MySQL 密码和 DeepSeek Key 放私有 `.env.dev` 或 `.env.prod`。配置样例见 `.env.example`。没有设置 `QUANT_MYSQL_HOST` 时，量化 v2 返回未配置，不影响其他采集任务。

日常采集和研究不再依赖逐只配置的证券池。每个交易日收盘后按交易所公开资料生成沪深主板 A 股名单，统一使用 `MAIN` 比较组和 `sh000300` 基准，并保存带来源和可见时间的当日证券状态。科创板、创业板和北交所标的由交易所清单及板块字段排除；ST、*ST、退市整理和停牌标的记录排除原因，资料缺失或冲突时标记待核验，同批证据完整的标的仍可参评。ETF 默认关闭，开启后按 `BROAD`（宽基）或 `THEME`（行业与主题）类别，依据交易所产品资料及拟合指数核验后自动纳入，类别内独立排名。历史日期的整组研究使用当时已冻结的证券池；没有归档池时返回证据缺口。单只补采按代码发起。

上海时间 17:30 后且共享日历确认当日为交易日才排队系统采集，同一交易日使用稳定申请 UUID。采集先冻结当日证券池（`UNIVERSE` 版本，含成员、资格状态和缺口），再按 121 个交易日预热窗口刷新当日日线、复权锚点和同期基准；首次覆盖空白数据时用同一冻结证券池分批回补三年历史，每批 100 只，任务重领后按已保存进度续跑。深市无停牌公告的标的还要用交易所收盘成交记录确认当日可交易，确认结果作为当日状态证据保存。普通交易日从最早未覆盖日开始补采，有证据的未上市及停牌日不视为缺口。部分标的数据不可用时保留前次记录并报告覆盖。成功提交系统采集结论后在同一事务排队该日隔夜研究，研究完成后再续跑历史回补分片。人工日线可指定代码或日期范围重新比对历史修订，首版以原始收盘日线完成研究。分钟与成交明细仅按需、收盘后采集，实际覆盖取新浪返回窗口。

## 清洁重建

升级时先停止所有旧量化写入者，确认所选库是量化专库。在本仓库根目录通过 MySQL 客户端执行 `source sql/rebuild_quant_research.sql`。脚本仅删除 `quant_analysis_row`、`quant_analysis_job`、`quant_data_revision`、`quant_data_series` 和 `quant_data_payload`，随后用新版 DDL 重建。该动作不可逆，任务、因子、报告与行情证据均需重新生成。全新数据库直接导入 `sql/quant_research.sql`。

启动后可先提交主板日线采集或等待夜间自动任务。用于历史回测的可见时点证据按下文独立导入，重新拉取行情只会记录实际拉取时刻。

## 数据版本、缺口与回测

- `quant_data_payload` 保存内容去重的 JSON，`quant_data_revision` 保存标的、日期、来源、可见时点及修订链。对同一证券序列使用 MySQL 行锁比较版本。日线只存不复权 OHLCV 和源提供的字段。股票复权因子用 `qfq-factor` 和 `hfq-factor` 独立采集；公式采用新浪固定版口径，前复权以价格除以因子，后复权以价格乘以因子。量额、成交不随复权变化。
- 新浪日线抓取以实际观察时间作为已知可见时间，历史行情下载日期不回填为市场当时的可见时间。ETF 日线成交额缺少一致性证据时留空，股票按已校验来源字段保存。即使行情已回补，缺乏历史资产状态、可见时间、基准或成交量证据仍会降低质量。分钟/逐笔的有限覆盖和空返回不代表完整交易日或零成交。
- 可从有依据的历史文件补充状态、权益、交易日历和模拟成交证据。导入前应独立核对证据出处、时间和单位，程序只能验证结构及交易口径。未知 ETF 组别、基准、无权益事件声明、涨跌停或开盘可成交量均不从行情推算。导入的历史 OHLCV 在进行回测前须核验成交量单位为股或份。
- 因子使用同日可见的数据，先筛选再同策略同组比较。回测仅支持现有日频规则及三段时间区间，对无法确证权益或开盘的区间输出原因。AKQuant 策略适配器目前不支持分红等权益入账。
- 行情按上海交易日期滚动保留三个自然年，保留窗口起点所需的前序复权锚点。任务及结果明细按完成日期保留三年。后台以小批量清理，输入到期后原报告可读，无法再按原版本重放。
- 夜间自动计算当前交易日。数据修订只在其可见时间之后影响新的计算；夜间自动研究的可见截止取任务实际开始时刻，即使采集跨过零点完成，也能用该交易日收盘后的完整数据计算，手动提交的历史日期研究仍以该日末为截止。若新补充的是具备原始可见时间的证据，可以人工重新申请对应的历史研究日期以比较修订版。代码策略版本更新后新申请使用新公式。旧结果始终保存旧版本及其证据；目前没有全历史批量重新排队。

可信历史证据使用本地命令导入：

```bash
python -m app quant-import-evidence --file /path/to/reviewed-evidence.json
```

文件为 JSON 数组。通用字段为 `series`、`assetType`、`symbol`、`tradeDate`、有时区的 `availableAt`、具体 `source` 和 `body`。每条表示一个历史日期或一个生效版本：

| series | body | 约束 |
| --- | --- | --- |
| `UNIVERSE` | `group`、`complete: true`、`members`（每项含 `symbol` 和 `benchmark`） | 类型为 `STOCK` 或 `ETF`，顶层证券代码为空。成员须来自该研究日的完整、已核验范围。 |
| `STATUS` | `listed`、`st`、`suspended` 三个布尔值，以及 `group`、`benchmark` | 每交易日的历史状态。需要参与回测时应当在开盘前可见。 |
| `DAILY` | `open`、`high`、`low`、`close`、`volume`。可选 `amount`、`turnover` | 价格未复权，时间真实可追溯。 |
| `QFQ`、`HFQ` | `factor` 正数 | 使用对应新浪因子口径，附公开生效日期及可见时间。 |
| `ACTIONS` | 事件数组，有事件时包含 `type`，已确认无事件时为空数组 | 缺记录表示未知，不能默认确认无事件。 |
| `EXECUTION` | `upperLimit`、`lowerLimit`、`openBuyVolume`、`openSellVolume` | 回测要求实际能证明 09:30 的可成交量。 |
| `CALENDAR` | `tradeDate` | 类型为 `MARKET`、代码为空，表示单日可见交易日。 |
| `CALSPAN` | `complete: true`、`startDate`、`endDate`、完整递增的 `tradeDates` | 类型为 `MARKET`、代码为空，注明提供方明确覆盖的完整区间，与回测日期逐一对照。 |

手动研究固定使用申请的 `asOf`。历史日的信号截止为该日上海时间 23:59:59，只读取该时点前可见的版本。补齐历史日时，需导入当日证券池、成员历史状态与交易日历，并保证用于因子的日线、复权与基准证据在信号截止前可见。证券池成员资格与 `STATUS` 分别验证。今天采集的名单或行情保留实际采集时点，不能填作历史可见证据；`availableAt` 要来自可核验来源的原始发布时间。

## 内部异步契约

所有路径均位于 `/internal/quant/v2/jobs`，使用 `X-Internal-Token`。请求和结果均为原始 JSON。查询带 Java 转发的 `ownerId`。手动任务按账户隔离，系统发布的任务可由获授权的业务用户查询。

- `POST /internal/quant/v2/jobs` 接收 `{requestId, ownerId, kind, parameters}`。同账户同小写 UUID 与同请求返回同一任务，不同请求返回 409。成功接收返回 202。
- `GET /internal/quant/v2/jobs` 接收 `ownerId,pageNum,pageSize,kind?,status?`。详情为 `GET /internal/quant/v2/jobs/{jobId}`。任务状态为 `QUEUED`、`RUNNING`、`SUCCEEDED`、`FAILED`，数据质量独立于任务完成状态。研究任务在提交、列表和详情中返回原申请的 `researchDate`，已完成的重放任务按归档结果返回研究日。未知或非本人任务返回 404。
- `GET /internal/quant/v2/jobs/{jobId}/rows` 支持 `ownerId,pageNum,pageSize,section?`，候选区段可传 `strategy`，因子区段可传 `symbol`，返回 `{list,total}`。分区为 `coverage`、`marketData`、`candidates`、`factors`、`orders`、`trades`、`equity` 和 `evidence`。原始行情明细按不可变数据版本读取，不复制到任务明细表。日线明细以原始 OHLC 为主，采集版本保存了相应因子时附动态计算的 `qfq` 和 `hfq` 价格对象。
- `GET /internal/quant/v2/jobs/universe` 返回当前支持的 ETF 类别 `etfGroups`，每项含 `value` 和 `label`。
- `GET /internal/quant/v2/jobs/backtest-options` 接收 `ownerId,assetType,group,startDate,endDate,keyword?,pageNum,pageSize`，返回 `{list,total}`。按历史开盘可见状态筛选证券。每项的 `startDate`、`endDate` 是目录内观测到的覆盖边界，回测仍会逐日校验。

| kind | parameters | 用途 |
| --- | --- | --- |
| `COLLECT` | `{dataType:"DAILY",mode?,assetType?,group?,symbol?,startDate?,endDate?}` 或 `{dataType:"MINUTE"或"TRADES",assetType:"STOCK",symbol,tradeDate,period?}` | 日线的开始与结束日期成对传入，指数须传证券代码。默认 `FILL_GAPS` 只写缺口，`RECHECK` 重新核对指定区间并在内容变化时新增修订。日线结果使用 `requestedStartDate`、`requestedEndDate`、`coverageFrom`、`coverageTo`。分钟周期为 1/5/15/30/60。 |
| `RESEARCH` | `{asOf,strategy?,assetType?,group?}` | 对该日冻结的自动证券池生成隔夜候选。股票省略参数即为沪深主板；ETF 须传类别。 |
| `BACKTEST` | `{assetType,group,strategy,sampleIn,validation,sampleOut,costs,sourceJobId 或 symbols}` | 时间段各传 `{startDate,endDate}`，成本传佣金、最低佣金、卖出税费和滑点。选择本人或公开的归档研究任务，或传入自选的证券代码。归档证券池必须在样本内首日开盘前可见。回测使用同一资产类型、可比组和基准，首领任务时固定范围。 |
| `AI_ANALYSIS` | `{resultJobId,symbol?}` | 解读本人或公开系统结果。单标的解读仅用于选股研究。 |

`RESEARCH` 结果直接给出 `universeCount`（研究池标的）、`verifiedCount`（通过资格核验）、`insufficientDataCount`（数据不足）和 `eligibleCount`（入选），`strategyCounts` 分别记录各策略的 `candidateCount` 与 `eligibleCount`。候选分页的 `total` 覆盖所选策略的全部结果，不随单页截断；`reasons` 区分「无合格候选」与「覆盖不足」。历史批次沿用归档的证券池和数据版本查询或重放。

`RESEARCH` 和 `BACKTEST` 另接受单独的 `{replayJobId}`。原任务必须是可见的同类完成任务。Python 只用归档的研究池、参数、时刻、计算版本和原始修订 ID，重算后校验相同 `dataVersion`。原始数据到期、缺少证据、归档策略版本不支持时返回任务失败原因。新结果记录 `replayedFromJobId`。

后台执行通过 MySQL 租约领取，失去租约的执行者无法提交结果，宕机后由新租约恢复。DeepSeek Key 设置在 Python 私有配置，模型输入是固定字段的已保存证据和缺口。返回证据编号必须出自相同请求，AI 失败不会影响原结果或候选排名。
