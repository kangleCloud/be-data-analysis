# 第三方数据源清单与手动健康验证

本说明纳入[v1.0.0工作树文档归档](../../../docs/releases/v1.0.0.md)；公开V1及`schemaVersion=1`保持不变，归档不等同生产发布。

## 先区分接口说明、源验证和完整刷新

本说明按项目固定 **AKShare 1.20.70** 的安装源码与当前 Provider 核对，本文原有实时监控与现时资料路径包含 **13 个唯一函数、14 种参数调用组合**。新增新浪量化来源的静态检查参见 `python -m app sources --json` 和 [盘后量化工作台](../quant/research-workbench.md)。上海字典的主板/科创板是同一函数的两个参数组合；ETF 字典和交易报价共用 `fund_etf_category_sina(symbol="ETF基金")`，不重复计数。一次函数调用可能先建会话、取页数或遍历多页，不能按一次 HTTP 请求估算耗时。

本轮没有真实请求源站，所有源的验证状态均为 **NOT_CHECKED（未检查）**。静态说明保存在 `app/providers/catalog.py`，不参与业务路由或采集参数选择。查看说明不会读取 `.env.dev/.env.prod`、创建 Redis 客户端、导入 AKShare 或调用源接口：

```bash
python -m app sources
python -m app sources --json
# 可选：将完整静态元数据复制为本地文件，不是实时健康报告。
python -m app sources --json > /tmp/be-data-analysis-sources.json
```

| 操作 | 实际含义 | 副作用 |
| --- | --- | --- |
| `python -m app sources [--json]` | 输出接口说明 | 无配置读取、Redis 或网络访问 |
| `GET /health` | Redis PING；连接和读取各一秒，不重试；不可用 HTTP 503 | 不调用行情源，不能证明行情源健康 |
| 手动单源调用 Provider + 标准化 | 检查某源请求/字段/业务可用性 | 有真实源请求/会话，并写共享配额、速率、适用冷却控制键；不运行采集器、不写业务快照/曲线/事件 |
| `collect/calendar-refresh/monitor-sample/etf-collect` | 完整业务流程 | 会写 Redis 锁、限频、日历、快照或曲线并可能发布更新 |
| scheduler 固定 POST 刷新 | Java 与 Python 完整同步 | 可写 MySQL、Redis、锁和缓存，不能作为只读源健康检查 |

当前 CLI 没有 `probe` 子命令。验证单个源应使用下述 Provider/标准化组合；`collect` 仍受交易日、时段、锁、间隔与冷却约束，不能用它绕过这些条件进行探测。

## 实际请求域名

以下为当前生产调用实际访问的域名，供代理过滤核对；上交所 `www.sse.com.cn` 只出现在 Referer 中，不应误计为该字典的数据请求域名。当前清单没有东方财富调用。

```text
finance.sina.com.cn
vip.stock.finance.sina.com.cn
data.10jqka.com.cn
query.sse.com.cn
www.szse.cn
www.bse.cn
xueqiu.com
stock.xueqiu.com
fund.10jqka.com.cn
danjuanfunds.com
```

请求方法、协议、主要路径、关键 HTTP 参数及来源 Provider 的完整机器说明见 `python -m app sources --json`。这些是当前安装版本的实现路径，不是稳定的源站契约；HTTP 200、首页正常或浏览器可打开，都不等于业务数据有效。需要诊断代理影响时，可在独立手动验证进程中清空代理变量/设置 `NO_PROXY`，只运行一次；不要修改生产全局配置或通过重复请求消耗限频。

## 逐源用途、参数与业务判定

| 调用组合 | Provider / 标准化入口 | 主要请求路径 | 业务可用判定与语义 |
| --- | --- | --- | --- |
| `tool_trade_date_hist_sina()` | `AkShareCalendarSource.dates()` / `normalize_dates()` | `finance.sina.com.cn/realstock/company/klc_td_sh.txt`，GET | `trade_date` 每项有效，上海当年日期非空；缓存范围必须覆盖待判断日期。失败保留旧缓存，旧年不能用于新年，不按工作日填造交易日。 |
| `stock_fund_flow_industry(symbol="即时")` | `AkShareMarketProvider.sector_fund_flow("industry")` / `normalize_sectors()` | `data.10jqka.com.cn/funds/hyzjl/`，取页数及分页 GET | 必需行业/指数/涨跌幅/流入/流出/净额列；排除无名、重名及全关键值无效行，至少一条有效板块。 |
| `stock_fund_flow_concept(symbol="即时")` | `sector_fund_flow("concept")` / `normalize_sectors()` | 同域 `/funds/gnzjl/`，分页 GET | 输出列仍叫“行业”，按相同板块规则标准化，不能因列名将概念误判成行业。 |
| `stock_fund_flow_individual(symbol="即时")` | `market_fund_flow()` / `normalize_individual_aggregate()` | 同域 `/funds/ggzjl/`，分页 GET | 六位代码、名称有效，涨跌幅/流入/流出必需有效；有效重复行冲突或关键值缺失整批拒绝。同批生成全市场流入、流出与市场宽度。 |
| `stock_zh_index_spot_sina()` | `index_spot()` / `normalize_core_indices()` | `vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/Market_Center.getHQNodeStockCountSimple`、`getHQNodeDataSimple`，`node=hs_s` | `sh000001/sz399001/sh000300/sz399006/sh000688` 全部存在、点位>0、重复无冲突；缺任一整个指数模块降级。 |
| `stock_info_sh_name_code(symbol="主板A股")` | `ExchangeStockProvider.all_a_stocks()` | `query.sse.com.cn/sseQuery/commonQuery.do`，GET，`STOCK_TYPE=1` | 主板组合非空，证券代码/证券简称有效，六位代码。Provider 同步前清 `lru_cache`。 |
| `stock_info_sh_name_code(symbol="科创板")` | 同上 | 同一路径，`STOCK_TYPE=8` | 科创板组合非空，合并后同代码不能冲突；市场仍为 SH。 |
| `stock_info_sz_name_code(symbol="A股列表")` | 同上 | `www.szse.cn/api/report/ShowReport`，GET，`SHOWTYPE=xlsx,CATALOGID=1110,TABKEY=tab1` | 有效非空 Excel，A股代码/A股简称有效。四组字典合并后 SH/SZ/BJ 均须有股票。 |
| `stock_info_bj_name_code()` | 同上 | `www.bse.cn/nqxxController/nqxxCnzq.do`，POST，`page` 从0开始 | 获取页数再分页，证券代码/证券简称有效；不能仅凭首页 HTTP 成功判定整个北京清单有效。 |
| `stock_individual_basic_info_xq(symbol,token,timeout)` | `XueqiuProvider.profile()` / `normalize_profile()` | 先 GET `xueqiu.com/` 建会话，再 `stock.xueqiu.com/v5/stock/f10/cn/company.json?symbol=...` | 非空 `item/value`；行业来自 `affiliate_industry.ind_name`，上市日期来自 `listed_date`。缺市值会另调报价，缺失字段保持空。 |
| `stock_individual_spot_xq(symbol,token,timeout)` | `XueqiuProvider.quote()` / `normalize_quote()` | 先建雪球会话，再 `/v5/stock/quote.json?symbol=...&extend=detail` | `symbol=SH/SZ/BJ+六位代码`；有效源时间，现价/涨幅/成交额至少一项有效。历史值能解析不等于实时；未来日期、旧日期、时间倒退/不变按业务拒绝或降级。 |
| `fund_etf_category_sina(symbol="ETF基金")` | `AkShareEtfProvider.quotes()` / `catalog()`、`quote_rows()` | 新浪同域 `/quotes_service/api/jsonp.php/IO.XSRV2.CallbackList['da_yPT46_Ll7K6WD']/Market_Center.getHQNodeDataSimple`，`node=etf_hq_fund,page=1,num=5000` | 字典需要有效 sh/sz 六位代码及名称；报价需要>0交易价、重复无冲突。字典与报价的判定不同；监控代码缺失降级。固定版本当前只取这一页，不能把可返回记录数解释为源站完整性保证。 |
| `fund_info_ths(symbol="六位代码")` | `AkShareEtfProvider.profile()` / `ths_profile()` | `fund.10jqka.com.cn/{code}/interduce.html`，GET；禁止重定向 | `字段/值` 非空且不冲突，基金代码匹配；全称、基金类型、投资类型、经理、成立日期、业绩基准、管理人、托管人八项至少一项有效。 |
| `fund_individual_detail_hold_xq(symbol,date,timeout)` | `asset_allocation()` Provider / 同名标准化函数 | `danjuanfunds.com/djapi/fundx/base/fund/record/asset/percent`，GET，`fund_code=六位代码,report_date=YYYY-MM-DD` | AKShare 的 `date=YYYYMMDD`。至少一个有效资产类型及有限的0–100仓位占比；服务要求雪球总闸和已配置Token，但这个函数**没有 token 形参，不会传 Token 给它**。 |

### 完整业务依赖与复用落点

下表与上面的真实域名/路径表逐项对应，共13函数/14参数组合。行情和曲线只写Redis；Python字典、资料、资产配置返回包由Java落MySQL。管理页面的字典/资料刷新均经Java受保护内部入口；三块业务屏为市场总览、股票监控、ETF监控。

| AKShare函数＋参数 | 真实源／标准化输出 | 调用入口与周期 | Redis／Java MySQL | 管理端、业务屏与复用／授权 |
| --- | --- | --- | --- | --- |
| `tool_trade_date_hist_sina()` | 新浪finance；当年交易日期列表 | 启动补建、月初00:10、calendar-refresh／jobs calendar | `stock:calendar:v1:trading-days`；不落行情库 | 三屏采集共用同一日历；公开源，总闸无关 |
| `stock_fund_flow_industry(symbol="即时")` | 同花顺data；行业名称、指数、涨幅、流入/流出/净额元 | 行情通道指数后；collect／jobs market，启动≥120秒 | `stock:market:v1:snapshot.modules.industrySectors`及原更新频道 | 市场总览行业热力图/涨跌Top10/资金Top10复用一批；公开源 |
| `stock_fund_flow_concept(symbol="即时")` | 同花顺data；同上，概念维度 | 行情通道行业后；collect／jobs market | 同快照`conceptSectors` | 市场总览概念热力图/涨跌Top10/资金Top10复用一批；公开源 |
| `stock_fund_flow_individual(symbol="即时")` | 同花顺data；全市场流入、流出及涨跌计数 | 独立资金通道；collect／jobs market，稳定代码倒序分页 | 市场快照的`marketFundFlow`与市场更新通知同事务 | 市场总览资金及宽度共用一批数据；公开源 |
| `stock_zh_index_spot_sina()` | 新浪vip；五核心指数价格/涨幅、指数曲线 | 行情通道ETF后；collect／jobs market | 同快照`coreIndices`及模块内曲线 | 总览指数卡及曲线同批；公开源 |
| `stock_info_sh_name_code(symbol="主板A股")` | SSE query；symbol/code/name/market=SH | Python stock exchange-dictionary按需；Java工作日16:30整体刷新/手动刷新 | 返回→`stock_symbol_dictionary` | 股票字典管理→股票监控选股；与其他3组合串行合并；公开源 |
| `stock_info_sh_name_code(symbol="科创板")` | SSE query；同上SH，非第二个唯一函数 | 同上 | 同上 | 同上 |
| `stock_info_sz_name_code(symbol="A股列表")` | SZSE；同上market=SZ | 同上 | 同上 | 同上，全部组合成功才返回 |
| `stock_info_bj_name_code()` | BSE分页；同上market=BJ | 同上 | 同上 | 同上，原POST分页串行 |
| `stock_individual_basic_info_xq(symbol,token,timeout)` | 雪球stock；industry/listingDate/marketCap可空 | Python stock profiles按需；Java工作日16:30整体刷新/手动资料刷新 | 返回→`stock_monitor_profile` | 股票资料管理→股票监控基础资料；资料仍查原源，仅缺市值时复用同代码XQ/FRESH且120秒内报价市值；总闸＋授权Token |
| `stock_individual_spot_xq(symbol,token,timeout)` | 雪球会话＋quote；现价/涨幅/量额/源时间/市值元 | 行情通道首；monitor-sample／jobs monitor；资料缺市值时补；同股120秒 | `stock:monitor:v1:quote:{symbol}`＋price-series/state-id/原频道 | 股票监控报价及价格曲线，市值供资料复用；源时间收盘严格>15:00；总闸＋授权Token |
| `fund_etf_category_sina(symbol="ETF基金")` | 新浪vip；ETF代码/名称、交易价/量额 | 行情通道第二；etf-collect／jobs etf；Python dictionary AUTO优先当日缓存，缺失一次；MANUAL强制一次新浪全表；Java工作日16:40整体刷新/手动字典刷新 | `stock:etf-monitor:v1:snapshot`、price-series及dictionary-source(TTL86400)；字典返回→`etf_symbol_dictionary` | ETF字典管理及ETF监控复用全表；非启用子集、非基金净值；公开源，总闸无关 |
| `fund_info_ths(symbol=六位代码)` | 同花顺fund；八项基本资料至少一项有效 | Python etf profiles按需；Java工作日16:40整体刷新/手动资料刷新；AUTO同代码30分钟；manual跳过；两者≤10只串行、180秒批次 | 返回→`etf_monitor_profile`；控制锁/限频Redis，不保存原表 | ETF资料管理→ETF监控资料；成立日不作上市日；公开源，总闸无关 |
| `fund_individual_detail_hold_xq(symbol,date,timeout)` | 蛋卷；资产类别/仓位百分比，请求期不作披露日 | 独立etf asset-allocation；只查指定报告期 | 返回→`etf_asset_allocation_report` | ETF资料/监控资产配置；公开状态由Java按MySQL报告＋总闸生成；服务要求总闸/已配Token，原函数无token参数 |

### 时间、单位与认证前提

- 所有验证记录采用上海时间 `+08:00`，区分采集时刻、源交易时间和请求报告期。
- 同花顺板块纯数值资金按**亿元**转元；同花顺个股纯数值资金为**元**。显式元/万/亿优先。个股有效批次的 `netAmount=流入-流出`，可缺源净额仅用于同一有效子集审计，不得因未审计股票导致误报差额。板块净流率为 `净额/(流入+流出)*100`，涨跌幅与仓位占比均为百分数。
- 同花顺没有可靠源日期/逐条源时间；`tradeDate` 来自日历，`collectedAt/lastSuccessAt` 是采集时刻。新浪指数也无可靠逐条源时间，不用采集时刻证明源实时或已收盘。
- 雪球个股有真实源时间；固定版 AKShare 将毫秒时间戳转成无时区字符串，Provider 设置上海时区。价格元、成交额/市值元，价格曲线按源时间写入。同日源时间须**严格晚于15:00**才可确认收盘；15:00整、采集完成时间或历史数据都不能替代该条件。
- 新浪 ETF 价格是**交易价而非净值**，`sourceTime=null`，完成采集时间不代表收盘确认。
- 同花顺 ETF 成立日期≠上市日期、基金经理≠基金管理人，业绩基准不用于推导跟踪指数。雪球/蛋卷资产配置是资产类别占比，不是成分股持仓；`requestedReportPeriod` 只是请求期，不能当作真实披露日期。
- 新浪/同花顺/交易所源不需要本服务的雪球 Token。雪球个股和 ETF 资产配置须先确认 `STOCK_MONITOR_XQ_ENABLED=true` 且 `XUEQIU_TOKEN` 已配置；总闸默认关闭。手动验证也遵守授权前提，日志只写“已配置/未配置”，不得打印 Token、Cookie、密码或原始响应。

## 常规auto频率、超时与冷却

HTTP 连接上限5秒、读取默认15秒，由 `SOURCE_TIMEOUT_SECONDS` 控制读取上限。已有更短 scalar/tuple 超时保持不变，缺失/None 补齐。HTTP read 上限与**整次函数/批次预算**不同。

| 业务 | 调用约束 |
| --- | --- |
| 市场行业/概念/个股/指数 | 整次源预算分别120/120/900/120秒；行情120秒间隔，快轮按未来定点节奏；慢轮耗时>=120秒完成回收后窗口内立即接续，不补旧轮、不重叠；THS分页>=1秒，新浪指数连续请求>=0.2秒。 |
| 日历 | 整次源预算`SOURCE_TIMEOUT_SECONDS+12`（默认27秒），预留2秒回收，请求等待截止为默认25秒；成功后最多0.2秒自然退出等待再TERM/KILL；每月1日00:10、自动失败每日限频，auto内部按需600秒限频，manual跳过。 |
| 交易所字典 | 四组串行，全部成功并校验后合并；每次调用60秒（含等待/回收），每次HTTP>=1秒，清理缓存。 |
| 雪球个股 | 同股报价TTL=120秒，股票最多三只在途；行情批次300秒、资料批次600秒、单次源300秒，会话及数据每次HTTP>=1秒，不能仅按一次read估算完整资料批次。 |
| 新浪 ETF | 子进程总预算 `SOURCE_TIMEOUT_SECONDS+17`（默认32秒），预留2秒回收；SINA组跨入口实际HTTP>=0.2秒，行情120秒。固定函数目前一次 GET。 |
| 同花顺 ETF 资料 | 同代码30分钟限频、最多10只、串行1路；批次180秒，源请求>=2秒，单次子进程不超过剩余批次预算；Python锁210秒，Java等待210秒。已发起请求的失败受既有资料限频保护；预算/配额耗尽且没有HTTP则SKIPPED并释放该次预留。 |
| ETF 资产配置 | 单次子进程默认32秒；内部接口独立调用，不属于八个固定刷新入口，不使用 ETF 行情冷却键。 |

市场HTTP401/403/429或明确风控拒绝共享源暂停7200秒；普通网络/读取超时、`AttributeError/IndexError`等解析失败及`SourceDataError`只暂停失败模块300秒。父进程与源子进程使用同一分类，按同一键NX写入，不扩大冷却范围、不续期。ETF**行情**401/403/429为7200秒，普通网络/超时/格式/标准化错误300秒；不把行情冷却规则误套到字典或资料路由。股票雪球认证拒绝/限流沿用7200秒保护。冷却跳过只记录INFO及剩余TTL，不访问源、不续期、不增加曲线点，保留旧有效数据为STALE。

直接调用Provider也需要Redis控制层，会写配额、HTTP速率和适用冷却键，但不写业务快照、曲线或事件。验证人员须使用正确环境的控制Redis，并确认保护状态，选一个源串行一次、不并行分页、不立即重复重试。未检查保护信息时记SKIPPED。

## 四任务执行控制与及时发布（AUTO）

- 一个服务父进程、个股/ETF/市场行情/资金四条固定自动循环，各有独立执行器和取消状态；个股最多三只、指数/行业/概念最多三项在途，各自完成即发布。完整市场优先提交资金及三项行情共四个候选，各自独立执行器并按完成顺序发布；资金只取`stock_fund_flow_individual(symbol="即时")`，ETF一次新浪全表。各任务启动间隔≥120秒；跨任务并行，慢资金完成回收后按当前窗口接续，不阻塞行情、不重叠、不补历史点。普通模块失败只降级自身；Redis控制失败或源进程异常退出停止调用。
- 固定入口`stock:source-control:v1:entry:{monitor,etf,quotes,funds}`，日历为`:entry:calendar`，交易所字典及其四个源请求共用`:entry:market-reference`，量化参考采集使用`:entry:reference`。CLI、默认/auto内部API和默认Provider均受控，源执行器沿业务入口取锁，不按函数硬编码到quotes。股票资料与报价共用monitor及原采样锁；ETF资料/字典/资产配置共用etf；同步完整market原子取得两个，否则立即locked/409且不留半把锁。令牌TTL30秒，每10秒续租；旧令牌不能删除新持有者。GET/SSE不取采集入口。
- 全局`slot:global:{0..5}`最多6，THS/XQ组`slot:{ths|xq}:{0..2}`最多3，SINA/交易所组`slot:{sina|sse|szse|bse}:{0,1}`最多2，XQ含蛋卷。源进程回收后按令牌释放；子进程仅请求源/控制键，并转records释放DataFrame；服务父进程不导入AKShare/pandas。Session.send补丁仅在spawn源进程；会话/分页/重定向仍按原HTTP间隔、域名、源超时及冷却规则，仅固定即时资金两页滑动窗口与两条通道各自独占持久Session，其他分页串行；失败不交付部分汇总。
- 日历由独立calendar入口启动补建/月度循环维护。**资金只读当年合法、覆盖该日的缓存**；缺失/覆盖不足为UNKNOWN，只降级资金模块、不发日历HTTP、不跨占quotes入口、不消费日历AUTO_RETRY_KEY。缓存已覆盖但月刷新到期时，资金仍按有效日期判断，由日历/月度入口刷新。工作日不等同交易日，UNKNOWN/休市不请求业务源。
- 每个行情模块只发布自身patch，不初始化或降级资金；资金只发布marketFundFlow，不修改指数/行业/概念。WATCH读取最新快照，再MULTI/EXEC合并本次模块；最多3次冲突重试（首次＋3次，共4次），每次重读base/version。冲突耗尽明确失败，保留其他已发布数据；模块各自时间保持真实，快照generatedAt不倒退。版本/市场通知同事务，连续previousSnapshotId链支持原REST全量＋SSE增量/缺口重同步。
- 同一全市场资金批次生成流入、流出和涨跌计数；新结果及状态只发布市场更新通知。个股报价与价格曲线的版本事务继续由股票事件锁协调。
- 股票资料仍调用原资料源；**只复用市值**：同代码、XQ、FRESH、collectedAt不超过120秒的有限有效值。删除当前报价生产者无法提供industry/listingDate的全缓存资料分支；缺市值补报价仍受同股120秒。Python无独立定期资料轮询；Java上海工作日16:30股票/16:40ETF整体刷新不改，工作日不保证交易。
- 新浪ETF全表一次取回生成启用交易报价＋`dictionary-source`轻量全量字典，TTL86400，不永久保留原表、不缓存启用子集。AUTO字典优先合法上海当日缓存，否则一次源调用；MANUAL字典强制一次新浪全表源调用；写缓存失败属Redis故障而非源格式/冷却。ETF交易价不换净值。资产配置状态仍由Java按MySQL报告/总闸生成，Python行情不推测报告状态。
- 四个任务保留独立超时/取消及TERM/KILL/reap。源异常退出沿用RESOURCE分类而不触发源冷却，Redis失败独立终止。日志记录init/request/serialization耗时、退出码/信号及取消原因；SIGKILL不能直接认定OOM。
- 资产配置固定detail.reason=RESOURCE/NO_DATA/DISABLED/SOURCE，忙409、冷却/间隔429、参数422、资源/关闭503、源/无数据502。NO_DATA仅真实空/指定期无有效类别；格式变化/未知错误SOURCE。不扫其他期、不重试。公开路径/schemaVersion/业务键及严格源时间>15:00收盘、15:02/04/06/08/10补收盘、雪球总闸不变。
- 分包：api路由；runtime跨域工作流/配额/源执行/资源/四任务调度；providers源HTTP/THS分页/catalog；calendar、market、stock_monitor、etf_monitor各归领域。completed支持一至四项候选在途，完整市场优先提交资金及三项行情，其他资料/字典批次保持串行，不新增通用调度框架，没有legacy别名或新jobId。Python没有HTML渲染点，JSON/SSE保持结构化原文，不做所有字符串Filter/全局escape；实际展示和HTTP/HTTPS外链由渲染端防护，业务库不存转义文本。

120秒门禁以首个实际HTTP启动计时，配额等待、初始化及短间隔等待均计入原预算。剩余间隔<=5秒当前调用等待，更长跳过；ETF不提前占轮次间隔。实现及临时离线验证见[采样调度与并发](../runtime/sampling-scheduling.md)。

## auto/manual 显式契约与源复用

所有内部POST先验证X-Internal-Token，之后解析X-Collection-Mode：缺省auto，精确auto/manual有效，其它400；jobs四类、股票/ETF字典资料及资产配置沿原路径和同步响应。八个scheduler本机回环请求manual，admin/定时/CLI保持auto；资产配置并非八个固定入口，但可显式manual，雪球授权保持。

模式通过API→工作流→日历/采集器→Provider→每请求独立SourceExecutor→不可变SourceCall→spawn子进程显式传递，无环境变量/进程全局可变开关。源清单仍13个唯一函数、14种参数组合，逐项参数、域名、路径、字段语义与标准化复用上表，不复制采集器或增加资料轮询。以下控制按请求作用于全部14种组合：

| 规则 | auto | manual |
| --- | --- | --- |
| 采集任务/入口锁、全局6/THS及XQ3/其他来源2配额 | 保留 | 跳过，不续租/释放自动锁 |
| 120秒/单股/资料1800秒/日历刷新间隔 | 保留 | 不读取、不写入 |
| 普通网络/格式/数值校验冷却 | 原模块/ETF300秒 | 不读取、不写入 |
| 实际HTTP间隔及固定分页适配 | THS1秒/基金资料2秒/SINA0.2秒/XQ及交易所1秒 | 完全共享同一Redis速率键 |
| 401/403/429、明确风控与未知旧冷却 | 保留7200秒风控；旧键到期 | 相同，不猜TTL、不删除旧键 |
| 认证、雪球授权、≤10、超时及资源/Redis故障停止 | 保留 | 相同 |
| 业务事务、事件锁、短写锁、版本链 | 保留 | 相同，与auto交错合并实际点 |

普通故障键为原适用冷却键加`:ordinary`；确认风控`stock:source-control:v1:risk:{ths|sina|xq|sse|szse|bse}`，值包含ORDINARY/RISK及HTTP状态。旧键无原因标识仍保守尊重TTL，不作迁移删除。ETF字典AUTO合法当日缓存零源调用；MANUAL强制一次新浪全表，成功更新轻量字典缓存，失败保留旧缓存；一次ETF行情全表仍同时喂报价和字典。股票资料仅市值可复用120秒有效报价，主资料源始终调用。

窗口外/休市可manual请求。股票保留真实sourceTime/tradeDate，写入短临界区重检源时间不倒退，>15:00才确认收盘、不补历史点；市场/指数/ETF无可靠日期时tradeDate=null，仅快照及实际采集时间，成功或失败降级的日内series均为空，资金和价格曲线不加点，日历未知不能推算工作日。源域名及HTTP超时/截止、进程异常退出保护不变。

```bash
curl -X POST http://127.0.0.1:8000/internal/etf-monitor/v1/dictionary \
  -H "X-Internal-Token: ${STOCK_MONITOR_INTERNAL_TOKEN}" \
  -H 'X-Collection-Mode: manual'
```

本轮以离线mock测试模式隔离、跨进程速率、风险/Redis/资源拒绝、预算/取消回收、并发曲线/报价/版本及窗口外语义。**真实源和Linux原生服务实际启停/日志/连通性未验证**：本机不运行目标systemd，也不使用生产Redis/Token测试。

## 即时个股分页修复与验证限制

历史基线（2026-10-09，AKShare1.18.97）的即时个股函数先按code倒序取页数、随后原源码按zdf分页。涨幅排序在长采集过程中会移动，最新日志2026-10-09 15:04:06/15:12:10已记录DUPLICATE_CONFLICT（74/134行，公开代码300613/605133），此前批次未发布资金点。排序移动是根据源码与重复证据作出的推断，未以真实源复测证明。

现仅对`stock_fund_flow_individual(symbol="即时")`、`data.10jqka.com.cn`准确`/funds/ggzjl/field/zdf/order/desc/page/{n}/ajax/1/free/1/`改为`field/code`；初始取页数请求不变，金额仍由原AKShare解析。行业/概念和3/5/10/20日参数不改。审计初始总页数、页序、非空页面、六位代码严格倒序、全批无重复及原始行数；分页响应若带page_info则核对，无该字段时按初始页数及请求顺序审计。源不支持稳定代码排序或出现缺页/重复/冲突时拒绝全批；不做最后值覆盖和不完整汇总。关键金额与有限聚合校验保持严格。

离线mock固定AKShare真实解析覆盖多页/单位、精确改写范围、重复/排序/缺页/行数、关键金额以及资源/事件/缓存/调用次数。**目标Linux服务实测及真实单轮未执行**；不根据SIGKILL推断OOM。后续仅在已授权非生产环境最多单轮验证，不接生产Redis或Token，失败停止；记录函数耗时、行数、业务校验及退出原因，不把离线通过等同源当前可用。

## 只读业务数据的单源验证步骤

1. 确认运行版本与部署环境。`APP_ENV=prod` 对应生产，默认 `.env.dev` 对应本地；仅说明命令无需这些配置。确认要验证的函数、参数组合与授权条件，避免误调默认 `LOF基金` 或非即时资金接口。
2. 选择清单里的 Provider 方法；在独立入口进程执行，Provider统一管理spawn源进程；控制配额与实际HTTP限频同样生效。**不要实例化采集器、调用工作流、启动 `serve` 或 POST 刷新接口**，它们会有缓存/调度副作用。
3. 将返回结果送入对应纯标准化函数。记录原始结果行数、字段名称是否符合校验、标准化有效行数；不输出原始行、响应正文或凭据。交易所 Provider 本身已合并字典；额外源调用需按模板明确指定参数。
4. 分别判断传输、解析、业务可用与时间新鲜度。HTTP成功不代表字段有效；字段有效不代表当天实时。新浪/THS没有可靠源时间时记录“源时间不可用”，不能写成实时健康。
5. 记录上海时间、脱敏函数参数、耗时、行数、字段校验、数据日期/源时间、结果状态与异常类别/HTTP状态。`DISABLED/SKIPPED/COOLDOWN/NOT_CHECKED` 不误报为源失败；普通网络错误、HTTP拒绝、格式异常和业务标准化异常分别记录。一次失败停止验证，不即时重试。

下面是**供人工执行**的行业单源示例；本轮没有运行此示例。它调用真实源并按业务标准化，需要读取当前环境Redis配置，并写控制键，不写业务缓存。请先确认生产最近请求、间隔和冷却状态：

```bash
# 在 be-data-analysis 根目录，用已安装运行依赖的 Python 执行。
python -c '
import json, time
from datetime import datetime
from zoneinfo import ZoneInfo
from app.providers.akshare_market import AkShareMarketProvider
from app.providers.http import error_metadata
from app.market.normalize import SourceDataError, normalize_sectors
started = time.monotonic()
record = {"checkedAt": datetime.now(ZoneInfo("Asia/Shanghai")).isoformat(),
          "function": "stock_fund_flow_industry", "parameters": {"symbol": "即时"}}
try:
    rows = AkShareMarketProvider(15).sector_fund_flow("industry")
    result = normalize_sectors(rows, "industry")
    record.update(status="VALID_DATA", rowCount=len(rows),
                  validCount=len(result["items"]), fieldValidation="PASS",
                  sourceTime=None, freshness="SOURCE_TIME_UNAVAILABLE")
except Exception as exc:
    record.update(status=({"SourceCoolingError": "COOLDOWN", "SourceNotStartedError": "SKIPPED",
                           "SourceThrottledError": "SKIPPED"}.get(type(exc).__name__, "FAILED")),
                  **error_metadata(exc))
    if isinstance(exc, SourceDataError):
        record.update(reason=exc.reason, fields=exc.fields,
                      code=exc.code, badRows=exc.bad_rows)
record["elapsedSeconds"] = round(time.monotonic() - started, 2)
print(json.dumps(record, ensure_ascii=False))
'
```

其他源按上表替换 Provider 与标准化入口。ETF `profile()` 必须提供 `budget_seconds`；直接验证一次不能超过资料批次剩余预算。验证股票雪球时先检查总闸/Token，使用 `XueqiuProvider` 传入授权值但不输出；ETF资产配置只传 `symbol/date/timeout`，不加不存在的 `token` 形参。

记录模板（不是当前健康结果）：

```json
{
  "checkedAt": "<上海时间+08:00>",
  "function": "<函数>",
  "parameters": {"symbol": "<脱敏后参数>"},
  "elapsedSeconds": null,
  "rowCount": null,
  "fieldValidation": "NOT_CHECKED",
  "sourceTime": null,
  "dataDate": null,
  "status": "NOT_CHECKED",
  "httpStatus": null,
  "exceptionType": null,
  "rootType": null,
  "category": null
}
```

## 完整刷新入口（有落库/缓存副作用）

在 **scheduler 所在宿主机**真实回环直连。生产端口19004、开发19005，前缀 `/scheduler/api/local/market-data/v1`；不加转发头、不通过网关。Java本机入口无需登录/令牌，Java调用Python仍保留 `X-Internal-Token`。本机直连规则不能用于跳过Python内部鉴权。

| scheduler POST 后缀 | Python 内部 POST | 刷新结果/副作用 |
| --- | --- | --- |
| `/stock/dictionary/refresh` | `/internal/stock-monitor/v1/exchange-dictionary` | Java持久化股票字典，可能同步缓存。 |
| `/stock/profiles/refresh` | `/internal/stock-monitor/v1/profiles` | Java持久化资料；Python会写Redis锁并检查共享冷却，必要时额外请求报价。 |
| `/calendar/refresh` | `/internal/jobs/v1/calendar/refresh` | Redis当年日历、刷新锁与限频；任务等待上限60秒。 |
| `/market/refresh` | `/internal/jobs/v1/market/refresh` | Redis市场快照、锁/限频/冷却及市场更新通知；1380秒。 |
| `/stock/quotes/refresh` | `/internal/jobs/v1/monitor/refresh` | Redis报价/曲线/状态及通知；受雪球闸；300秒。 |
| `/etf/dictionary/refresh` | `/internal/etf-monitor/v1/dictionary` | Python返回字典数据包，Java完成持久化；Java等待60秒。 |
| `/etf/profiles/refresh` | `/internal/etf-monitor/v1/profiles` | 同花顺资料返回包，Python写独立锁和30分钟TTL，Java持久化；Java等待210秒。 |
| `/etf/quotes/refresh` | `/internal/jobs/v1/etf/refresh` | Redis ETF快照/交易价格曲线/状态及通知；120秒。 |

固定本机入口不需要请求体，由Java选择当前监控清单。Python资料入口只接收 `symbols`（最多10个），ETF资料不接收 `asOfDate`。字典/资料返回数据包，由Java持久化；四种任务返回同步终态包，不创建任务号。ETF资产配置是单独的 `/internal/etf-monitor/v1/asset-allocation`，请求 `{"symbol":"SH510050","reportPeriod":"YYYYMMDD"}`，不属于这八项。

完整刷新示例（**会写业务数据**，只在确实需要刷新时执行；市场等待高于1380秒）：

```bash
curl --noproxy '*' --proxy '' --max-time 1440 -X POST \
  http://127.0.0.1:19004/scheduler/api/local/market-data/v1/market/refresh
# 开发环境将19004改为19005；其它业务使用上表对应后缀。
```

手动行情刷新仍受交易日、时段、锁、120秒间隔和冷却限制，`SKIPPED/DISABLED` 不证明源失败。检查返回的业务状态与模块快照，不把HTTP200误读为所有源成功。详细同步结果、锁和等待限制见 [交易日历与内部任务V1](../calendar/trading-calendar-jobs-v1.md)。

## 2026-10-09 09:32–09:36 日志核对（只读）

已收到的生产日志只能确认：`collect/etf-collect throttled` 表示120秒最小请求间隔保护返回，不表示完成采集；锁竞争会返回`locked`；三个THS模块以0.00秒及`SourceCooldownError`退出说明被既有冷却跳过；新浪指数成功仅证明该指数调用当时成功。无法据此判断首次触发的是403/429、网络超时还是解析/校验问题，也不能从ETF的一个`RuntimeError`推断底层原因。

| 核对点 | 前轮受控实现及本轮实现应有的特征 | 新生产日志特征 |
| --- | --- | --- |
| 冷却异常 | `SourceCoolingError`；INFO记录剩余TTL | `SourceCooldownError`及失败日志 |
| Provider异常诊断 | 类型、底层异常、HTTP状态、分类 | 仅异常名、0.00秒 |
| 日志上下文 | 上海时间、PID、task | 应核对完整行是否具备这些字段 |
| 分页进度 | 源worker内`quiet_progress()`关闭tqdm | 仍出现0/8至8/8 |
| ETF未知异常 | 脱敏类别与保留原调用帧的诊断 | 仅`RuntimeError`不足以定位 |

这些特征提示运行文件、解释器/目录、容器实例或日志来源需要核对，**不能仅凭片段断言旧镜像**。新6/3四任务配置尚未部署时，生产仍为前轮配额本身正常；异常名、脱敏日志和关闭进度条则是前轮已有特征。挂载的日志文件跨容器重建保留旧记录，需要匹配时间、PID、task及镜像ID，不将混合记录误当当前进程输出。

### 1. 核对容器与实际运行文件

以下命令仅供在生产项目目录人工执行，不执行刷新或请求数据源，也不输出容器环境变量。不要用完整`docker inspect`、`env`或`cat .env.prod`回传结果。

```bash
docker compose ps be-data-analysis
docker inspect --format '{{.Image}} {{.State.StartedAt}}' "$(docker compose ps -q be-data-analysis)"
docker compose exec -T be-data-analysis python - <<'PY'
import hashlib, importlib.util, json, os, re, sys
from importlib.metadata import version, PackageNotFoundError
from pathlib import Path

def link(path):
    try:
        return str(Path(path).resolve(strict=True))
    except OSError:
        return None

spec = importlib.util.find_spec("app")
root = Path(spec.origin).parent if spec and spec.origin else None
try:
    ak_version = version("akshare")
except PackageNotFoundError:
    ak_version = "NOT_INSTALLED"
files = {}
for name in ("runtime/source_execution.py", "market/collector.py", "providers/akshare_market.py",
             "providers/http.py", "etf_monitor/collector.py", "runtime/scheduler.py"):
    path = root / name if root else None
    if not path or not path.is_file():
        files[name] = {"present": False}
        continue
    data = path.read_bytes()
    code = data.decode("utf-8")
    files[name] = {"present": True, "sha256": hashlib.sha256(data).hexdigest(),
                   "currentCoolingName": "SourceCoolingError" in code,
                   "oldCoolingName": "SourceCooldownError" in code,
                   "quietProgress": "quiet_progress()" in code,
                   "disableTqdm": 'kwargs["disable"] = True' in code,
                   "sharedCooldownClassifier": "market_cooldown" in code}
    if name == "runtime/source_execution.py":
        for setting in ("GLOBAL_LIMIT", "SOURCE_LIMIT", "LEASE_SECONDS", "RENEW_SECONDS"):
            match = re.search(r"^"+setting+r"\s*=\s*(\d+)\s*$", code, re.M)
            files[name][setting] = int(match.group(1)) if match else None
record = {"python": sys.executable, "diagnosticCwd": os.getcwd(),
          "pid1Executable": link("/proc/1/exe"), "pid1Cwd": link("/proc/1/cwd"),
          "appDirectory": str(root) if root else None, "akshareVersion": ak_version,
          "APP_ENV": os.environ.get("APP_ENV") if os.environ.get("APP_ENV") in {"dev", "prod"} else "UNSET_OR_OTHER",
          "files": files}
print(json.dumps(record, ensure_ascii=False, indent=2))
PY
```

`python`是本次诊断解释器，`/proc/1/exe`和`/proc/1/cwd`是容器PID1的实际解释器/启动目录；若PID1是supervisor而非业务进程，应在已确认的业务PID核对同样两项，不打印完整命令行。当前Dockerfile/Compose使用`exec python -m app serve`。核对AKShare应为1.20.70，部署目录应与`appDirectory`一致。文件哈希可与准备部署的同版本文件对照；容器磁盘代码与长期运行进程的已加载代码也可能不同，不能只看宿主机仓库更新。

### 2. 仅查看保护键TTL

在**确认解释器与配置来源后**执行。此脚本仅TTL查询，不读取键值、不清除/续期键、不输出连接URL或凭据，不扫描完整Redis、不调用业务刷新。默认从容器已注入的`.env.prod`环境获取连接配置；本地直接执行默认`.env.dev`。

```bash
docker compose exec -T be-data-analysis python - <<'PY'
import json
import sys
import redis
from redis.backoff import NoBackoff
from redis.retry import Retry
from app.core.config import load_settings

keys = [
    "stock:market:v1:cooldown:ths", "stock:market:v1:cooldown:sina-index",
    *["stock:market:v1:cooldown:module:"+name for name in
      ("industrySectors", "conceptSectors", "marketFundFlow", "coreIndices")],
    "stock:etf-monitor:v1:sina:cooldown", "stock:monitor:v1:xq:cooldown",
    "stock:market:v1:min-interval", "stock:market:v1:lock",
    "stock:etf-monitor:v1:min-interval", "stock:etf-monitor:v1:lock",
    "stock:monitor:v1:sample:lock",
]
keys += [key+":ordinary" for key in keys if ":cooldown:" in key or key.endswith(":cooldown")]
keys += ["stock:source-control:v1:risk:"+group for group in ("ths","sina","xq","sse","szse","bse")]
client = None
try:
    settings = load_settings()
    client = redis.Redis.from_url(settings.redis_url.get_secret_value(),
        decode_responses=True, socket_connect_timeout=1, socket_timeout=1,
        retry=Retry(NoBackoff(), 0))
    print(json.dumps({key: client.ttl(key) for key in keys}, ensure_ascii=False, indent=2))
except Exception as exc:
    print(json.dumps({"status": "READ_FAILED", "exceptionType": type(exc).__name__}))
    sys.exit(1)
finally:
    if client is not None:
        client.close()
PY
```

TTL正数表示剩余秒数，`-2`表示键不存在，`-1`表示键无过期时间；TTL本身**不能证明首次冷却原因**。可以相隔一段时间重复只读TTL，观察是否自然下降，但不据此清键或批量重试。旧版本写入的两小时THS共享冷却**不会因代码升级自动消失**；本轮使用NX且不主动清理已有保护，须尊重现有TTL，不能仅因新规则为模块300秒就绕过可能的403/429保护。

若这些只读信息仍不能定位，补充当前实例首次失败前后的脱敏日志（接口、模块、耗时、异常/底层类型、HTTP、分类，以及`reason/fields/badRows/code`），不要回传Token、Cookie、URL凭据或完整缓存。本轮仅离线核对，未执行上述生产命令，未清除冷却、未真实重试。


## 交易所字典失败诊断

四组合按`main`（SSE主板）、`star`（SSE科创）、`sz`（SZSE A股列表）、`bj`（BSE）串行调用。每次源调用预算仍60秒，原HTTP间隔、AUTO全局6/THS及XQ3/其他来源2、MANUAL隔离和共享风控不变，不增加失败重试。每组合都必须有有效六位代码和名称；SH主板不能代替科创板有效性，任一失败不返回部分字典。Python仅返回字典，不落业务MySQL；Java历史数据保护需按其刷新事务另行验收。

Provider日志包含`phase=source/validate`、`combination`、`group`、`function`、`type`、`root`、可得`http`、`category`、预定义`reason`、可得`exitcode`和阶段`elapsed`。`source`耗时包含配额等待、初始化、请求、转换和回收，不等于纯网络耗时。API记录`phase=batch`总耗时及同一安全分类；不打印异常原文、响应或凭据。HTTP状态不可得时记录None，不从JSON解析错误推断具体源站状态。

预定义数据原因包括`EMPTY_BATCH`、`INVALID_SHAPE`、`MISSING_FIELDS`、`NO_VALID_ROWS`、`DUPLICATE_CONFLICT`。入口忙409；共享冷却/限频429；源异常退出503 RESOURCE；Redis/采集控制失效503；源请求或整批数据校验失败502。全部成功才返回原`schemaVersion=1, stocks`，不返回半批数据。

单条`异常 SourceCallError`不能证明超时、网络拒绝、源格式变化或并发问题。下一次授权刷新产生失败时，仅需回传同一时间/PID下Provider的`交易所字典失败 phase=source/validate`行及API的`phase=batch`行；不回传.env文件、完整环境变量、原响应或Token。先按这些字段确定失败组合和阶段，不能仅凭502扩大超时、并发或绕过风控。

## 雪球异常链与HTTP阶段诊断

`error_metadata()`沿cause/context/异常参数链查找已有结构化源诊断，透传`exception_type/root_type/http_status/category`及数据校验`reason/fields/code/bad_rows`。诊断不解析或输出异常原文。requests的JSONDecodeError也继承OSError，日志归为FORMAT，不能据此误称网络故障；普通失败和确认风控仍沿原保护规则处理。

- 子进程初始化、AKShare函数执行和失败日志包含`function/symbol/sourcePid`。父进程失败与回收、雪球业务失败也带公共股票代码和源PID，可对应三只股票的并发日志。仅显式提取SH/SZ/BJ六位代码或六位数字，完整调用参数可能含Token，不得打印。
- 雪球HTTP日志的固定阶段为`HOME/QUOTE/PROFILE/ASSET_ALLOCATION/OTHER_XQ`。记录实际收到的HTTP状态、去除参数后的Content-Type及网络耗时；未收到响应时status=None。HTTP等待和网络耗时分开记录，不输出URL query、Cookie、Token、headers、正文或异常原文。
- AKShare个股报价先访问首页再取报价JSON，两个HTTP阶段沿用共享至少一秒启动间隔，不能把两次限速等待误当重试。HTTP200但QUOTE返回text/html，可帮助定位JSON解析失败；不能只凭此断言登录态或源站风控的具体原因。
- 空表给固定`EMPTY_DATA`，非列表或缺item/value给`INVALID_SHAPE`；公开业务原因仍为source_error，失败仍保留历史且不补采样点。原授权总闸、冷却、门禁、请求次数和并发不变。
- `源回收 stage=失败 exitcode=-15 signal=15`是失败后的TERM回收，不代表OOM；成功后清理、取消和超时仍有对应阶段。仅生产更新后的分阶段日志能确认该次源失败的具体表现，不应由此前泛化SourceCallError推断原因。

离线模拟日志示例（不代表真实源返回）：

```text
雪球HTTP function=stock_individual_spot_xq symbol=SH600001 sourcePid=12345 phase=HOME status=200 contentType=text/html network=0.012 diagnostic=None
雪球HTTP function=stock_individual_spot_xq symbol=SH600001 sourcePid=12345 phase=QUOTE status=403 contentType=application/json network=0.023 diagnostic={'exception_type': 'HTTPError', 'root_type': 'HTTPError', 'http_status': 403, 'category': 'HTTP_REJECTED'}
源回收 stage=失败 exitcode=-15 signal=15 function=stock_individual_spot_xq symbol=SH600001 sourcePid=12345
```

`app/demo.py`直接脚本入口在第三方导入前把app搜索目录调整为仓库根目录，避免业务包app/calendar遮蔽标准库calendar。后续建议使用`.venv/bin/python -m app.demo`；`.venv/bin/python app/demo.py`也保留支持。启动验证截取安全路径处理后，在全新子进程导入真实AKShare/pandas，确认calendar.day_abbr来自标准库；未执行演示中实际报价调用，不检查或输出演示Token。

## AKShare 1.20.25 升级验证（2026-11-04，历史记录）

当前 requirements 固定 `akshare==1.20.70`；本小节为 1.20.25 的历史验证记录，保留作为版本演进依据。1.20.70 的适配与函数改名见下节。

- 雪球 `stock_individual_spot_xq`、`stock_individual_basic_info_xq` 和蛋卷 `fund_individual_detail_hold_xq` 均已移除函数级 `timeout`，Provider 不再传入该参数。实际 HTTP 继续经过 `controlled_http`，新版统一 HTTP 默认 `(10, 60)` 仍被现有连接最多5秒、读取 `SOURCE_TIMEOUT_SECONDS` 与剩余预算收紧，更短限制保留。
- 同花顺签名模块迁移到 `akshare.stock.flow.stock_fund_flow`。预取仍复用原 `ths.js` 和 MiniRacer，成功或失败均关闭自建签名上下文。精确路径、稳定代码倒序、两页窗口、两条线程独占Session、无额外配额串行及完整性校验保持。
- 核查的13个函数及相关辅助请求使用新版 `akshare.utils.http` 的 requests 通道，继续进入 `requests.Session.send` 审计；未因依赖新增 `curl_cffi` 而切换本项目业务请求通道。雪球首页301到 `www.xueqiu.com`、逐跳审计与共享速率保护保持；不扩大域名白名单。
- 修正源子进程对AKShare `NetworkError` 的分类：优先保留异常链已识别的 HTTP拒绝、超时或JSON格式错误，只有无具体分类时才回落 NETWORK，日志不输出Token、正文或异常原文。

本轮临时离线验证结果 **75 passed**，包含14种真实函数签名、各Provider实际参数、原HTML/JSON/XLSX解析及领域转换；行业/概念亿元转元、同批市场汇总及个股资金点、核心指数、四组合股票字典、ETF字典与买卖价/资料/资产配置、日历年份边界与严格源时间收盘判断。资金部分验证两页窗口/独占Session/名额释放/串行降级、重复或逆序代码/变更页数/空页/行数缺失拒绝、取消停止HTTP、工作进程不返回部分结果及失败保留旧资金点。雪球部分复验真实函数HTTP控制、301/未知域名、401/403/429、JSON分类、日志脱敏、单股失败不取消其他股票及真实Redis控制失败取消回收。

```bash
PYTHONPATH="$PWD" .venv/bin/python -m pytest --rootdir=/tmp/akshare-12025-validation -q /tmp/akshare-12025-validation /tmp/xq-redirect-validation/test_redirect.py
.venv/bin/python -m compileall -q app
.venv/bin/python -m app sources --json
.venv/bin/python -m pip check
git diff --check
```

测试均使用模拟HTTP与Redis，不读取私有配置；日历压缩JS输入使用mock，原日期表转换执行真实函数；同花顺解析测试使用mock签名，另以真实JS引擎和包内 `ths.js` 验证签名生成。未访问真实源、未构建生产镜像、未核验Linux运行环境、未提交或部署。生产仍使用Python3.12，需核对新版mini-racer要求的glibc≥2.27，说明见[原生部署](../deployment/native-systemd-deployment.md)。历史1.19.1验证记录保留如下，不作为当前版本验证结果。

## AKShare 1.20.70 升级验证（本轮）

当前 requirements 固定 `akshare==1.20.70` 与 `akquant==0.4.7`。1.20.70 对部分函数做了重命名（见包内 `data/renames.json`），本仓库 Provider 与静态源清单已同步到新名，参数与返回列口径不变，仍只支持这一审计版本：

- 新浪日线：`stock_zh_a_daily` → `stock_zh_a_hist_sina`（`period="daily"` 缺省，`adjust` 支持 `qfq-factor`/`hfq-factor`）；指数日线 `stock_zh_index_daily` → `index_zh_daily_sina`；分钟 `stock_zh_a_minute` → `stock_zh_a_hist_min_sina`；实时股票列表 `stock_zh_a_spot` → `stock_zh_a_spot_sina`；核心指数 `stock_zh_index_spot_sina` → `index_zh_spot_sina`；交易日历 `tool_trade_date_hist_sina` → `calendar_trade_date_hist_sina`。
- 同花顺资金：`stock_fund_flow_individual` → `stock_fund_flow_individual_ths`、`stock_fund_flow_industry` → `stock_fund_flow_industry_ths`、`stock_fund_flow_concept` → `stock_fund_flow_concept_ths`。精确即时资金路径的 URL（`/funds/ggzjl/field/{code,zdf}/order/desc/page/{page}/ajax/1/free/1/`）、`ths.js`/MiniRacer 签名与分页审计保持不变；`ths_parallel` 版本保护同步到 `1.20.70`。
- ETF 历史/列表、成交明细、交易所字典、雪球与蛋卷函数名未变，保持原契约。

离线验证使用模拟 DataFrame 经既有标准化函数核对，未访问真实源站；真实源健康、生产镜像与性能仍未实测。

## 历史记录：2026-10-14 AKShare 1.19.1 基线

当时requirements固定`akshare==1.19.1`，静态sources JSON及精确即时资金窗口也只接受此审计版本，其他版本在创建通道前拒绝。2026-10-09分页排序故障的1.18.97描述是历史基线，保留其日期和证据，不当作当前版本。

该历史轮次在当时安装的1.19.1原函数上，以模拟HTTP输入执行全部13函数/14调用组合，逐项用真实签名绑定实际Provider参数。行业/概念/个股显式即时；新浪指数及日历无参；上海主板/科创分别调用、深圳显式A股列表、北京无参；雪球报价/资料显式公共symbol、Token及原timeout；ETF全表显式ETF基金；同花顺资料六位代码；资产配置显式六位基金代码/date/timeout且不传Token。Provider传参与静态清单分开核对，未依赖接口默认值。

模拟验证了原HTML/JSON/XLSX返回列与既有转换：行业/概念纯金额亿元转元，个股纯金额元及显式万/亿，净额沿流入减流出；百分数、指数点位、ETF买卖价小数不改单位或补值；日历取当年日期、雪球原毫秒时间转换仍使用上海时区，源时间和采集时间保持区分。未发现需要修改业务映射的差异；实际代码阻塞是资金精确适配仍保护旧版本，现改为仅1.19.1，精确域名/路径/完整页数/代码排序/冲突/行数校验均保留。

日历压缩编码输入与THS签名使用模拟JS上下文，返回表格/JSON/Excel及DataFrame转换执行1.19.1原函数；这不是源站真实返回验证。资金模拟还核对同次汇总与启用个股资金点、两页窗口、两条持久Session、缺额外配额串行、实际HTTP限速、失败/取消回收和租约所有权清理。复验雪球安全诊断、历史保护及demo两种入口的安全启动，没有执行演示里的真实报价调用。

周期、配额、手动隔离、冷却和授权总闸，以及V1/Redis业务键/REST/SSE保持原契约。sources的NOT_CHECKED表示未检查真实源健康；源码与离线适配成功不能保证源可用或生产耗时。

## v1.0.0 归档验证记录

已交付日期：2026-10-14。历史结果：155项通过；本轮只核对文档、静态代码常量/路由与链接，没有重新运行测试或任何可写业务快照命令。完整记录及临时命令见[根归档验证](../../../docs/releases/v1.0.0.md)。临时文件位于/tmp，可能随环境清理；历史通过不能等同可持续测试套件或当前源健康。

历史验证命令（记录用途，本轮未执行）：

```bash
PYTHONPATH="$PWD" .venv/bin/python -m pytest --rootdir=/tmp/akshare-1191-validation -q /tmp/akshare-1191-validation /tmp/xq-diagnostics-validation /tmp/ths-signature-validation/test_signature.py /tmp/etf-bid-ask-validation/test_etf_prices.py
```

历史覆盖：AKShare1.19.1全部14组合真实签名绑定与Provider参数、模拟HTTP下原函数表格/JSON/XLSX解析和业务映射、资金完整分页/滑动窗口/持久Session/无配额串行/限速/取消/回收及租约释放、同批资金点/版本连续/失败历史保护、雪球异常链与日志脱敏、ETF买卖价，以及demo两种入口的安全启动。日历编码和THS签名的JS上下文使用mock；真实数据源、生产Redis、生产部署和性能均未实测。用户确认相关SQL已执行，非本轮独立数据库核验。

实现证据入口：`app/market/collector.py`和`normalize.py`的四模块与映射、`snapshot.py`的WATCH合并/事务/资金点；`app/runtime/scheduler.py`及`workflows.py`的四周期与完整刷新；`source_execution.py`的6/3/2配额和独立源进程；`app/providers/ths_parallel.py`和`ths_paging.py`的两页窗口与精确审计；`app/stock_monitor/service.py`的源时间、收盘及历史规则；`app/api/jobs.py`的同步路由；`deploy/systemd/`的原生部署模板。这些路径用于实现核对，不构成生产验收记录。

## 2026-11-03 雪球重定向与域名拒绝诊断

历史故障日志为HOME请求内部先出现OTHER_XQ/SourceControlError，再取消三股，手动任务返回500；这与requests自动跟随首页重定向、下一跳不在审计域名中的情况吻合。旧日志未记录跳转目标，不能据此确认目标域名或归因Token、403、超时、OOM。

现对雪球每个物理请求先记录实际HTTP状态，再使用requests原resolve_redirects处理后续跳转；各跳继续经过现有域名清单、HTTP间隔和超时预算，保留Cookie/代理/证书及重定向上限，不增加重试。非白名单目标仍不发送请求；日志仅输出安全targetHost、DOMAIN_BLOCKED阶段及固定DOMAIN_NOT_ALLOWED原因，不输出Location全文、query、Cookie或Token。允许列表未扩大。

雪球域名拒绝改为单次源失败，沿SourceCallError及source_error降级，保留历史；不再误作Redis/入口控制失效去取消其他股票。真正的配额/入口失效仍维持取消整批。若再次发生，核对同symbol/sourcePid的HOME状态（如302）、targetHost及DOMAIN_NOT_ALLOWED，即可确认是否为同一原因，再审计目标是否应该支持，不能直接放开任意域名。此修复的离线模拟不代表服务器连接已恢复。

20:27后续日志已确认首页HTTP301跳转到`www.xueqiu.com`并被拒绝。现仅为雪球报价/资料补入这一确切域名，仍经同一域名审计和HTTP限速，其他任意域名继续拒绝；www首页阶段也记为HOME。该日志中另一股随后在网络请求前TIMEOUT并触发控制取消，是独立问题，不能由域名故障推断其原因。

子进程控制失败不再只回传control/None：现保留安全异常类型/分类/sourcePid，并固定标识REDIS_CONTROL_ERROR、SOURCE_CONTROL_INVALID或REDIS_COOLDOWN_ERROR；父进程仍按SourceControlError取消批次，但不再丢失底层诊断。未改Redis超时、源预算或保护策略，不能在缺少新日志时声称控制超时已恢复。
