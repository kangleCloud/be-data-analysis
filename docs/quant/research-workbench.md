# 盘后量化工作台

## 职责与运行依赖

Python 负责行情采集、MySQL 入库、日频因子、回测、任务持久化及 DeepSeek。Java 通过内部接口传递已认证账号，Vue 管理端展示结果。Redis 继续负责共享日历、来源执行配额、冷却和限频。日线以 AKShare 新浪为主，沪深主板不复权日线的缺口可由腾讯证券补采。工作台新建回测使用 T+1 买入、T+2 卖出的日线模拟。三段式 API 使用 AKQuant，旧报告可查阅。 [回测口径](backtest.md)

使用 Python 3.12、AKShare 1.20.70、AKQuant 0.4.7 及 MySQL 8.0 以上。研究库通过 SQLAlchemy 与 PyMySQL 访问。部署前在独立研究库执行 `sql/quant_research.sql`，为 Python 配置该库读写权限。数据库启用 MySQL 的默认 `caching_sha2_password` 时由 PyMySQL 的 RSA 依赖支持。真实 MySQL 密码和 DeepSeek Key 放私有 `.env.dev` 或 `.env.prod`。配置样例见 `.env.example`。量化开启但未设置 `QUANT_MYSQL_HOST` 时，依赖研究库的接口返回未配置。

`QUANT_ENABLED=false` 会关闭量化后台、全部量化内部接口和量化 CLI。仅补跑量化的配置和启动方式见 [本地仅启动量化补跑](../../README.md#本地仅启动量化补跑)。

日常采集和研究不再依赖逐只配置的证券池。每个交易日收盘后按交易所公开资料生成沪深主板 A 股名单，统一使用 `MAIN` 比较组和 `sh000300` 基准，并保存带来源和可见时间的当日证券状态。科创板、创业板和北交所标的由交易所清单及板块字段排除；ST、*ST、退市整理和停牌标的记录排除原因，资料缺失或冲突时标记待核验，同批证据完整的标的仍可参评。历史日期的整组研究使用当时已冻结的证券池；没有归档池时返回证据缺口。单只补采按代码发起。

上海时间 17:30 后且共享日历确认当日为交易日才排队系统采集，同一交易日使用稳定申请 UUID。每日采集优先复用库内完整日历、冻结证券池和当日资格，先补基准，再核验深市收盘成交并补所需日线及前复权。目标窗口为最近 121 个交易日。同一标的多个缺口合并为一次日线调用，已有覆盖和有明确当日排除证据的标的跳过必要性已消失的请求。新浪日线和复权每波最多四个调用在途，深交所核验最多两个，任务重领后按标的和阶段续跑。采集结论与该日隔夜研究在同一事务提交。

行情采集持有 60 秒 MySQL 租约并每 15 秒续租。MySQL 短时断连时在有效期内加快续租。连接故障使采集中断时，先回收当前源进程，再将同一任务延迟入队。进程退出或租约失效后由健康 Worker 接管，换领后从已有断点续跑。最多自动重试三次，间隔依次为 2、5、15 秒。Redis 入口释放无法确认时，等待该入口已有的 30 秒租约到期后再重试。耗尽后任务标记失败，保留已提交进度和最后的失败原因。

盘后系统采集对交易所主板上市、风险警示和停复牌资料的临时故障，从首次失败起在 30 秒、2 分钟和 5 分钟复查。成功的来源资料随任务断点保存，复查结束后冻结证券池。跨日恢复只使用已保存的当日资格资料。基准日线首次缺失时继续采集个股，个股阶段完成后只复查缺失的基准交易日。北京时间 18:00、19:00、20:30 为复查时点，已过去的时点合并检查。同日个股阶段跨过 20:30 时，完成后做最后一次检查。

关键资料等待复查时，原任务延迟入队并释放租约和源名额。数据复查与连接重试分别计数，均遵守现有源冷却和限速。关键资料齐全或复查结束后提交一次研究。仍缺资料时保存已取到的证据，并记录未补齐的市场或基准日期。没有可用证券池时，采集结果标为不可用。

三年初始化由有运行权限的用户在工作台以「历史日线 → 补齐缺口」选择日期范围后启动。每次申请冻结证券池、已核验交易日和日期范围。低优先级任务在同一任务编号内按批处理和续跑，界面显示一条申请和最终结果。

定时增量、历史回补、手动补缺与重新校验都先完成整个任务的新浪阶段，再按断点从腾讯补仍缺的已核验交易日。日历未核实的日期保留缺证状态。已确认全天停牌及上市前免采，部分停牌或范围不明时保留证据和待核验状态。腾讯只读同一证券的原始 `day`，成交量从手换算为股，成交额从万元换算为元。补新浪缺失的成交额要求同日开高低收完全一致，两源成交量均为正，股数绝对差不超过 50 股。原新浪成交量保留，超限、价格冲突和源失败按日期记录。腾讯共享六路全局配额并独立限为两路，每次实际 HTTP 至少间隔一秒。指数、复权、分钟及大单沿用现有来源。

历史日线补缺的新浪日线和复权因子均最多两路在途。腾讯补缺每批加载最多十只标的的归档与缺口资料。量化后台执行和调度线程共用最多两条 MySQL 业务连接，续租独立建连。每只标的的数据和断点在同一事务提交，源调用结束后回收该次子进程。

「按日对账」和「查询已归档交易日」只查研究库。用户选择缺口后才提交重新校验任务。「采集最近窗口」按新浪返回的上海时间日期分别归档，各日保留已有时点；任务明细仍展示所选日。新浪大单按指定日期读取，校验证券代码，成交量单位为股，仅供盘后复盘。

验收分别测量日常增量与首次 121 个交易日预热。用日志中的量化 `jobId` 统计「量化HTTP」实际发送事件，用自动采集创建时间和排名完成时间测量总耗时，以三小时为目标，同时核对交易日覆盖和排名。新浪全表行情仍仅供旁路比较，单次函数可能发出多个分页请求；股票日线的日期裁剪发生在日线及股本资料下载后。真实源的覆盖、收盘最终性和性能由现场验证。

## 部署与清洁重建

已有量化库在发布 Python 前执行尚未应用的 `sql/add_quant_row_indexes.sql`、`sql/add_quant_security_names.sql`、`sql/add_quant_fundamentals.sql` 和 `sql/add_quant_collection_retries.sql`。发布采集重试版本时先停止旧 Python Worker，再启动新版。新库由 `sql/quant_research.sql` 初始化。迁移保留原研究库、任务结果和历史证据。

需要清洁重建时，先停止所有旧量化写入者，确认所选库是量化专库。在本仓库根目录通过 MySQL 客户端执行 `source sql/rebuild_quant_research.sql`。脚本删除量化任务、行情证据、名称字典及基本面表，随后用新版 DDL 重建。该动作不可逆，任务、因子、报告与行情证据均需重新生成。

启动后可先提交主板日线采集或等待夜间自动任务。用于历史回测的可见时点证据按下文独立导入，重新拉取行情只会记录实际拉取时刻。

### 证券简称同步与回填

以已有管理库中可读的现行股票字典和核心指数为初始来源。将下列 SQL 的唯一结果值以 UTF-8 导出为 JSON 文件。MySQL 客户端可用 `--default-character-set=utf8mb4 --batch --raw --skip-column-names`，通过已有只读凭据选择管理库。

```sql
SELECT JSON_OBJECT(
    'observedAt', DATE_FORMAT(UTC_TIMESTAMP(6), '%Y-%m-%dT%H:%i:%s.%fZ'),
    'securities', COALESCE(JSON_ARRAYAGG(JSON_OBJECT(
        'assetType', asset_type, 'symbol', symbol, 'securityName', name
    )), JSON_ARRAY())
)
FROM (
    SELECT 'STOCK' AS asset_type, code AS symbol, name
    FROM stock_symbol_dictionary
    WHERE is_deleted = 0 AND TRIM(name) <> '' AND (
        (market = 'SH' AND code REGEXP '^(600|601|603|605)[0-9]{3}$')
        OR (market = 'SZ' AND code REGEXP '^(000|001|002|003)[0-9]{3}$')
    )
    UNION ALL
    SELECT 'INDEX', LOWER(code), name
    FROM market_index_config
    WHERE is_deleted = 0 AND TRIM(name) <> '' AND LOWER(code) REGEXP '^(sh|sz)[0-9]{6}$'
) AS securities;
```

用与待发布 Python 服务一致的私有量化库配置执行。以下示例选择已单独授权的生产发布环境。`--dry-run` 以文件与库中已有字典合并后的结果预览，无写入。导入文件和回填可重跑，回填每批最多修改 500 条。中断后使用日志最后一个成功完成的 `lastCompletedJob` 接续。任务内已提交的结果会保留，先前的 `CURRENT` 只有找到归档简称时才升级为 `ARCHIVED`。

```bash
APP_ENV=prod python -m app quant-backfill-security-names --file /path/to/security-names.json --dry-run
APP_ENV=prod python -m app quant-backfill-security-names --file /path/to/security-names.json
APP_ENV=prod python -m app quant-backfill-security-names --after-job "$last_completed_job"
```

先应用迁移并导入名称，再发布 Python。在确认 12 月 1 日的旧排名、任务行情明细和按日对账都由 Python 返回 `securityName` 后切换 Spring Boot。核对抽样行的排名、分数和 `dataVersion`，以及字典仍无法匹配的行数。运行中可能由旧 Python 刚完成的任务可在切换后再执行一次回填确认。

## 数据版本、缺口与回测

- `quant_data_payload` 保存内容去重的 JSON，`quant_data_revision` 保存标的、日期、来源、可见时点及修订链。对同一证券序列使用 MySQL 行锁比较版本。日线只存不复权 OHLCV 和源提供的字段。股票复权因子用 `qfq-factor` 和 `hfq-factor` 独立采集；公式采用新浪固定版口径，前复权以价格除以因子，后复权以价格乘以因子。量额、成交不随复权变化。
- 上游日线抓取以实际观察时间作为已知可见时间，历史行情下载日期不回填为市场当时的可见时间。股票成交额按已校验来源保存，缺少一致性证据时留空。即使行情已回补，缺乏历史资产状态、可见时间、基准或成交量证据仍会降低质量。分钟/逐笔的有限覆盖和空返回不代表完整交易日或零成交。
- 日线修订保留价格行的 `source`、`sourceFunction` 与实际观察时间。跨源补额另保存 `amountSource`、`amountObservedAt`、`amountSourceVolume`（腾讯股数）和 `amountVolumeDifference`（腾讯减新浪股数，保留正负）。其修订从所需证据均已可见时生效。`sourceCounts` 按价格来源统计本次新保存的修订，`amountSupplementCount` 单列补额次数，`remainingGapCount` 只计仍缺数据的应采日期。`fallbackFailures` 记录仍未补齐的日期和原因。
- 可从有依据的历史文件补充状态、权益、交易日历和模拟成交证据。导入前应独立核对证据出处、时间和单位，程序只能验证结构及交易口径。基准、无权益事件声明、涨跌停或开盘可成交量均不从行情推算。导入的历史 OHLCV 在进行回测前须核验股票成交量单位为股。
- 因子使用同日可见的数据，先筛选再同策略同组比较。隔夜回测使用一个日期区间，按实际交易日历选择 T+1 和 T+2。三段式 API 按归档证据核对各区间，缺少开盘或权益证据时说明原因。
- 新研究归档覆盖规则 `1.1.0`。已核验上市日前与确认全天停牌的交易日免采，复牌后重新计算连续窗口。缺少应交易日行情或必需基准、前复权、成交额证据时，显示缺口或待核验。证据齐全但观察天数不足时显示观察期未满，满足自身窗口的策略仍可参评。已确认 ST、*ST 和退市整理的证券显示风险状态并排除排名。归档保留计算使用的状态修订号。新研究与回测使用因子及策略版本 `2.0.0`，旧版归档可查，支持的研究任务可按原证据重放。
- 行情按上海交易日期滚动保留三个自然年，保留窗口起点所需的前序复权锚点。任务及结果明细按完成日期保留三年。后台以小批量清理，输入到期后原报告可读，无法再按原版本重放。
- 夜间自动研究固定采集完成时刻为可见截止。手动提交的普通历史研究仍以研究日末为截止。经证据补采的受控重算继续使用原研究日及固定范围，可指定更晚的证据截止，结果标注 `recomputedAfterBackfill` 和 `signalAt`。只纳入研究日及之前的交易数据，旧结果和重放输入继续保留。

可信历史证据使用本地命令导入：

```bash
python -m app quant-import-evidence --file /path/to/reviewed-evidence.json
```

文件为 JSON 数组。通用字段为 `series`、`assetType`、`symbol`、`tradeDate`、有时区的 `availableAt`、具体 `source` 和 `body`。每条表示一个历史日期或一个生效版本：

| series | body | 约束 |
| --- | --- | --- |
| `UNIVERSE` | `group`、`complete: true`、`members`（每项含 `symbol` 和 `benchmark`）及可选的成员 `listingDate`、`securityName` | 类型为 `STOCK`，组为 `MAIN`，基准为 `sh000300`，顶层证券代码为空。成员须来自该研究日的完整、已核验范围，上市日和证券简称须有正式出处。 |
| `STATUS` | `listed`、`st`、`suspended` 三个布尔值，`group`、`benchmark`，以及可选的 `fullDaySuspended` | 沪深主板股票每交易日的历史状态，组为 `MAIN`。仅有明确全天停牌证据时填 `fullDaySuspended: true`，未知时省略。需要参与回测时应当在开盘前可见。 |
| `DAILY` | `open`、`high`、`low`、`close`、`volume`。可选 `amount`、`turnover` | 价格未复权，换手率为小数，时间真实可追溯。 |
| `QFQ`、`HFQ` | `factor` 正数 | 使用对应新浪因子口径，附公开生效日期及可见时间。 |
| `ACTIONS` | 事件数组，有事件时包含 `type`，已确认无事件时为空数组 | 缺记录表示未知，不能默认确认无事件。 |
| `EXECUTION` | `upperLimit`、`lowerLimit`、`openBuyVolume`、`openSellVolume` | 回测要求实际能证明 09:30 的可成交量。 |
| `CALENDAR` | `tradeDate` | 类型为 `MARKET`、代码为空，表示单日可见交易日。 |
| `CALSPAN` | `complete: true`、`startDate`、`endDate`、完整递增的 `tradeDates` | 类型为 `MARKET`、代码为空，注明提供方明确覆盖的完整区间，与回测日期逐一对照。 |

手动研究固定使用申请的 `asOf`。历史日的信号截止为该日上海时间 23:59:59，只读取该时点前可见的版本。补齐历史日时，需导入当日证券池、成员历史状态与交易日历，并保证用于因子的日线、复权与基准证据在信号截止前可见。证券池成员资格与 `STATUS` 分别验证。今天采集的名单或行情保留实际采集时点，不能填作历史可见证据；`availableAt` 要来自可核验来源的原始发布时间。

自动证券池归档当日股票的官方简称和基准指数名称，并在量化库刷新现行名称。候选、覆盖、因子、委托和成交明细在任务完成时按 `ARCHIVED` 或 `CURRENT` 保存展示名称。行情明细和对账为当前页先取归档名称，再对缺名证券批量读取现行字典。接口仅在找到名称时返回 `securityName`。证券代码、排名、因子结果和证据版本继续从原归档读取。

## 基本面与公告

上海时间每天 08:00–09:00 独立串行推进。先增量查询巨潮已结束的自然日，再补最近四个已结束报告期内的公告和逐股财务指标。正式报告或财务更正优先触发同花顺刷新。在等待新报告期或发生来源故障时保留已存指标。发生量化行情、排名或回测任务时暂停本轮，已提交的公告日期和证券进度保留。

同花顺的营业总收入、归母净利润或明确标注口径的净利润按元展示。同比和加权平均净资产收益率以百分点字面值返回，每股经营现金流以元每股返回。指标从采集和已知正式披露均已发生后可见。巨潮公告具备可靠时间时按来源时间可见，只有日期时使用已核验下一交易日 09:30；无法核验日期边界时保留待核验状态。界面同时显示可核验的原文链接和来源。基本面与风险提示仅供查看。

展示按归档任务的 `signalAt` 截止。公告覆盖仍补齐时返回 `UNAVAILABLE`，保留已可见的公告。标题明确提示预亏、下修或非标准审计意见时显示相应风险，通用标题可打开原文。同报告期正式披露或明确转盈更正后撤销先前对应的预亏提示，保留历史公告。发布后可用两天连续完成的任务核对采集前后可见的指标和上午续跑水位。

单股基本面补采全天排队，优先让出资源给已有量化任务。新申请在库内使用单股基本面专用排队和运行状态，旧版通用 worker 不会领取，接口仍显示 `QUEUED` 或 `RUNNING`。请求取四个已结束报告期的指标，以及从最早一期期末到任务执行日的巨潮公告。两路独立保存，单路失败时返回完成且数据受限，两路均失败时返回失败。公告仍按归档可见时点生效，单股查询不推进全市场日覆盖。完成摘要中的报告期数包括本次新写或复用的有效期间，公告数为本次通过校验的条数。

实时核验直接返回两路当前来源快照，共用 12 秒总预算、现有源配额与冷却。管理端按登录用户和证券执行 5 秒防重复提交。单路成功仍可查看，双路或 Redis 不可用时内部接口返回 503。不写任务或归档。巨潮已返回且日期为今天或之前的日期级公告可立即查看，保留日期精度，精确未来时间不展示。

## 隔夜板块联合候选

共享日历确认的交易日从上海时间 15:00 起通过独立租约通道准备申万行业证据。17:30、18:00、19:00 和 20:30 对未齐的正式收盘证据复查。原盘后短期研究成功后，沿用同批主板池、资格、日线和短期因子。先判断沪深300与主板涨跌家数，再核验申万一级行业的当日超额和个股所属行业。同行上涨占比剔除候选自身，未知成分可能改变结论时显示待核验。评分中的六个原短期分项合计60%，其余按个股近5日对行业超额20%、行业近20日对沪深300超额10%和个股近20日对行业超额10%计算。

沪深 300 收跌且主板下跌家数占优时，若未核验股票全部上涨也无法改变结论，`marketStatus` 为 `WEAK`，原因记录在 `marketReason`。自 `short-sector-tail-5` 起，界面显示「市场偏弱 · 仅供观察」，筛选沿用正常市场的行业、个股和尾盘条件。通过全部条件的股票列入弱市观察榜，按正向尾盘形态、联合评分、原短期排名和证券代码排序，`decision=WATCH`、`rank=null`、`weakMarketRank` 从 1 起。联合入选为零，`weakMarketWatchCount` 计入观察总数 `watchCount`。其他候选保留判定及原因。市场本身待核验时停止筛选。上证指数只用于展示，仍按交易日历核验前后两个交易日的收盘价，缺失时不影响市场判断。

申万正式收盘优先取 `index_analysis_daily_sw`。19:00 起日报缺日时，按此前已核验的申万一级行业清单，用同源 `index_hist_sw` 逐个核对目标日、指数代码和清单日收盘价。单个行业核验通过即保存断点，遇到缺口暂停，31 个行业齐全后才生成同日收盘证据。日报缺日或临时故障时，每隔 5 分钟复查，遵守来源冷却、固定复查时点及 20:59 截止。已有完整证据直接复用。

正式收盘缺失时保留当日成分和同业宽度，列明缺失的交易日期。所有候选均因此无法核验时，联合结果标为不可用。补证重算沿用原交易日成分和分时，晚到的正式收盘按实际可见时间另存，原发布批次仍可重放。

仅对通过板块及个股筛选的股票采集或补齐新浪1分钟行情，并对账开高低收、成交量和分时均价。申万分时需覆盖14:30与连续竞价尾段，14:57 附近的分时末价不能代替正式收盘。新浪日线成交量和成交额可以高于盘中分钟的汇总值。在日线与分钟均为新浪、常规分钟逐点齐全且开高低收一致时，以实际分钟量额计算分时均价，并记录日线与分钟的股数差；证据不足仍标记待核验。尾盘结构优先级及行业尾盘联动决定最终排名，量比、换手率、涨幅和流通市值区间提供观察标签。

证据截止为 20:59，21:00 起发布同日结果。截止时短期研究尚未完成也会发布一条带原因的不可用结果，继承实际数据库完成时点。联合任务类型为 `TAIL_RESEARCH`。使用 `kind=TAIL_RESEARCH&researchDate=YYYY-MM-DD` 按日期查找当日任务，也可用 `sourceJobId=<父研究ID>` 查找已关联的任务。候选和次日对照分别通过 `rows` 的 `candidates`、`comparison` 分区读取。手动提交 `{replayJobId}` 按原始证据和版本重放，保留原发布时间。`{recomputeJobId}` 用当前版本重算原批次的冻结证据。`{repairJobId}` 补采原批次缺口。重算和补采均单独归档并使用实际数据库完成时点，次日开盘后才完成的输出标记迟到。

旧版因弱市跳过筛选的原定时批次，即使归档质量为 `AVAILABLE`，也可补证生成新版观察榜。补证复用原短期研究、证券池、已有行业成分和分时，按实际可见时间冻结新证据，原归档仍可按原版本重放。次日对照的尾盘组在弱市按 `weakMarketRank` 取样，正常市场使用联合排名。短期、板块和尾盘三组各取相同数量的靠前候选，后续缺少次日行情的证券不补位。次日 09:30 起发布的批次标为 `LATE_SIGNAL`。

## 内部异步契约

所有路径均位于 `/internal/quant/v2/jobs`，使用 `X-Internal-Token`。请求和结果均为原始 JSON。查询带 Java 转发的 `ownerId`。手动任务按账户隔离，系统发布的任务可由获授权的业务用户查询。

- `POST /internal/quant/v2/jobs` 接收 `{requestId, ownerId, kind, parameters}`。同账户同小写 UUID 与同请求返回同一任务，不同请求返回 409。成功接收返回 202。
- `GET /internal/quant/v2/jobs` 接收 `ownerId,pageNum,pageSize,kind?,status?,sourceJobId?,researchDate?,view?`。`view=COMPACT` 在本人及系统的筛选结果内，按研究日和原短期任务编号合并已完成的隔夜联合研究。优先保留最新可用的实际发布或补证结果，也支持仅有重放或不可用归档的情况。活动任务按状态筛选保留。精简视图默认省略失败记录，传 `status=FAILED` 可查看。省略 `view` 时按原方式分页。每个历史版本仍可用任务编号读取。
- 详情为 `GET /internal/quant/v2/jobs/{jobId}`。任务状态为 `QUEUED`、`RUNNING`、`SUCCEEDED`、`FAILED`，数据质量独立于任务完成状态。研究任务在提交、列表和详情中返回原申请的 `researchDate`，已完成的重放任务按归档结果返回研究日。已完成的隔夜任务在 `result.tailSummary` 提供全量归档候选数 `candidateCount`、通过板块初筛数 `sectorQualifiedCount`、涉及行业数 `industryCount`、已证实尾盘转弱的行业数 `fallingIndustryCount`、普通观察数 `ordinaryWatchCount`、可核验的空榜原因 `emptyReason` 和真实发布时点状态 `signalStatus`。对已知下一交易日，09:30 起发布标为 `LATE_SIGNAL`，此前为 `ON_TIME`，时点或日历不足时为 `UNKNOWN`。摘要为查询时计算。未知或非本人任务返回 404。
- `GET /internal/quant/v2/jobs/{jobId}/rows` 支持 `ownerId,pageNum,pageSize,section?`。候选区段可组合 `strategy` 和 `keyword`，纯数字匹配证券代码前缀，其他关键词匹配页面显示的简称，最多 100 字，去除首尾空白后为空则忽略。结果按原归档顺序分页，返回筛选后的 `{list,total}`。因子区段可传 `symbol`。分区为 `coverage`、`marketData`、`candidates`、`factors`、`orders`、`trades`、`equity` 和 `evidence`。日线明细按任务归档的修订读取原始 OHLC、价格来源及可见时间，存在跨源成交额时附 `amountSource`，存在相应因子时附 `qfq` 和 `hfq` 价格对象。
- 隔夜 `candidates` 可加 `candidateGroup`，分页和总数使用同一筛选。`RANKED` 包含正式入选和带正数 `weakMarketRank` 的弱市观察，`WATCH` 为其余观察，`UNVERIFIED` 为待核验，`EXCLUDED` 为排除。可叠加 `keyword`，省略分组则读取全部候选。
- `GET /internal/quant/v2/jobs/{jobId}/fundamentals` 接收 `ownerId,symbol`。仅接受可见的已完成研究中归档的股票，返回 `symbol,signalAt,report,announcementStatus,announcements,risks`。信号时点没有可见财报时，`report` 为 `null`，同时可返回独立展示的当前最近归档财报 `latestReport`。公告与风险仍按原信号时点读取。
- `GET /internal/quant/v2/jobs/fundamentals/preview` 接收 `ownerId,symbol`，返回 `symbol,checkedAt,report,announcementStatus,announcements,risks,sourceStatus`。两路来源字段为 `financials` 和 `announcements`，各自标记 `AVAILABLE` 或 `UNAVAILABLE`。
- `GET /internal/quant/v2/jobs/backtest-options` 接收 `ownerId,assetType,group,startDate,endDate,keyword?,pageNum,pageSize`，返回 `{list,total}`。范围固定为 `assetType=STOCK&group=MAIN`，按历史开盘可见状态筛选证券。每项的 `startDate`、`endDate` 是目录内观测到的覆盖边界，回测仍会逐日校验。
- `GET /internal/quant/v2/jobs/coverage-audit` 接收 `ownerId,tradeDate,assetType?,group?,status?,pageNum,pageSize`，返回 `{list,total,tradeDate,scopeStatus}`。可选范围参数为 `assetType=STOCK` 和 `group=MAIN`。状态为 `COVERED`、`EXEMPT`、`GAP`、`UNVERIFIED` 或 `RISK`。证券池中的指数基准作为独立行返回。范围状态区分可对账、非交易日、缺日历和缺证券池。
- `GET /internal/quant/v2/jobs/minute-archive` 接收 `ownerId,symbol,tradeDate,period,pageNum,pageSize`，返回页数据、实际首末条、来源和 `LIMITED` 或 `UNAVAILABLE`。请求过程只读取已归档版本。

| kind | parameters | 用途 |
| --- | --- | --- |
| `COLLECT` | `{dataType:"DAILY",mode?,assetType?,group?,symbol?,symbols?,startDate?,endDate?}` 或 `{dataType:"MINUTE"或"TRADES",assetType:"STOCK",symbol,tradeDate,period?}` | 日线支持主板股票和显式指定代码的指数，整组补采使用主板股票。起止日期成对传入。默认 `FILL_GAPS` 只写缺口，`RECHECK` 重新核对并按变化追加修订。批量 `RECHECK` 的同类 `symbols` 与 `symbol` 互斥，且须明确起止日期。分钟周期为 1/5/15/30/60。采集结果保留所选日期、实际首末条和来源，分钟有已知源窗口时额外记录源窗口。 |
| `COLLECT` | `{dataType:"FUNDAMENTALS",assetType:"STOCK",symbol}` | 单股基本面补采。完成摘要返回 `dataType,symbol,checkedAt,sourceStatus,reportCount,announcementCount`。 |
| `RESEARCH` | `{asOf,strategy?,assetType?,group?}` | 对该日冻结的自动证券池生成隔夜候选。范围为 `STOCK/MAIN`，可省略。 |
| `BACKTEST` | `{mode:"overnightDaily",assetType:"STOCK",group:"MAIN",strategy:"short",dateRange,costs}` | 工作台提交单区间。日期按交易日历顺延，成本使用佣金、卖出税费、最低佣金和每股滑点。 |
| `BACKTEST` | `{assetType,group,strategy,sampleIn,validation,sampleOut,costs,sourceJobId 或 symbols}` | 已有三段式 API。每段传 `{startDate,endDate}`，成本传佣金、最低佣金、卖出税费和滑点费率。选择本人或公开的归档研究任务，或传入自选的证券代码。归档证券池必须在样本内首日开盘前可见。回测使用 `STOCK/MAIN` 和 `sh000300` 基准，首领任务时固定范围。 |
| `AI_ANALYSIS` | `{resultJobId,symbol?,strategy?}` | 解读本人或公开系统结果。个股解读使用选股研究，可指定原批次包含的 `short`、`medium` 或 `long`。省略策略时仅在原批次明确单策略时沿用它，否则用综合视角。 |

`RESEARCH` 结果直接给出 `universeCount`（研究池标的）、`verifiedCount`（通过资格核验）、`insufficientDataCount`（数据不足）和 `eligibleCount`（入选），`strategyCounts` 分别记录各策略的 `candidateCount` 与 `eligibleCount`。候选分页的 `total` 覆盖所选策略的全部结果，不随单页截断；`reasons` 区分「无合格候选」与「覆盖不足」。历史批次沿用归档的证券池和数据版本查询或重放。

`RESEARCH` 与可重放的三段式 `BACKTEST` API 另接受单独的 `{replayJobId}`。原任务必须是可见的同类完成任务。Python 只用归档的研究池、参数、时刻、计算版本和原始修订 ID，重算后校验相同 `dataVersion`。原始数据到期、缺少证据、归档策略版本不支持时返回任务失败原因。新结果记录 `replayedFromJobId`。

后台执行通过 MySQL 租约领取，失去租约的执行者无法提交结果，宕机后由新租约恢复。DeepSeek Key 设置在 Python 私有配置，模型输入是固定字段的已保存证据和缺口。返回证据编号必须出自相同请求，AI 失败不会影响原结果或候选排名。

新个股解读返回 `symbol`、明确时的 `strategy`，以及 Python 从原批次冻结的股票、基准和日历证据计算的 `tradePlan`。明确策略包含主策略和独立的 5–20 个交易日波段观察，综合视角只返回波段观察。主策略未入选或价位关系无效时等待，证据不足时不生成价位。可用观察位以研究日原价显示，并附触发和失效条件。财报解读取研究原截止时间的历史财报，工作台独立展示的最近归档财报不参与。
