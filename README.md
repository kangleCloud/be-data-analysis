# be-data-analysis

本说明纳入[v1.0.0工作树文档归档](../docs/releases/v1.0.0.md)；公开V1及`schemaVersion=1`保持不变，归档不等同生产发布。

AKShare 市场数据采集程序。每轮采集同花顺行业、概念与个股即时资金流，汇总后写入 Redis DB 2，供 `be-data-stock` 读取。前端不直接调用本程序。

## 当前实现与归档记录

工作树已实现AKShare1.20.70、四个独立120秒周期、完整市场四候选资金优先、两页滑动窗口及同批资金发布；实现说明不代表生产已部署。

2026-10-14已交付155项临时离线模拟通过记录，覆盖13函数/14调用组合、当时原函数解析与映射、分页/连接/配额/回收、事务/历史保护、雪球诊断和demo安全启动；该归档轮次未重新运行这些业务测试。真实源健康、生产性能和生产部署未实测。相关SQL为“用户确认已执行，非本轮独立数据库核验”，不再列为未执行待办。

详细契约、业务、运维和验证证据由[根归档](../docs/releases/v1.0.0.md)维护。本仓库现行说明入口：[市场快照](docs/market/market-snapshot-v1.md)、[个股监控](docs/stock_monitor/stock-monitor-v1.md)、[交易日历与任务](docs/calendar/trading-calendar-jobs-v1.md)、[指数与ETF](docs/etf_monitor/index-etf-sources-v1.md)、[调度与并发](docs/runtime/sampling-scheduling.md)、[原生部署](docs/deployment/native-systemd-deployment.md)、[源依赖与诊断](docs/providers/source-health-check.md)。

2026-11-04完成AKShare 1.20.25配套适配（历史记录）；本轮升级到AKShare 1.20.70与akquant 0.4.7，函数改名与适配见[升级验证记录](docs/providers/source-health-check.md#akshare-12070-升级验证本轮)。当前结果不代表生产源站连通性或镜像构建已验收。

## 部署方式

- Linux原生systemd：参见[安装、虚拟IP配置、日志与回退](docs/deployment/native-systemd-deployment.md)，默认`/data/content/be-data-analysis`，原生端口18801，使用目标主机已有Python3.12虚拟环境，仅安装生产依赖。
- Docker：使用Dockerfile、compose.yaml和`deploy/deploy.sh`。两种方式二选一，先停旧实例再启动新实例，防止重复调度。

## 环境

- Python 3.12
- AKShare 固定 `1.20.70`；资金精确分页只支持此审计版本，其他版本拒绝适配
- Redis，需与 `be-data-stock` 连接同一个实例和 DB 2
- 本地开发与测试：`pip install -r requirements-dev.txt`；生产镜像只安装 `requirements.txt` 中的运行依赖
- 配置参考 `.env.example`。本地默认读取被 Git 忽略的 `.env.dev`；`APP_ENV=prod` 选择 `.env.prod`。运行时环境变量覆盖文件配置，文件中的密码不作变量展开

业务配置统一写入对应的 `.env` 文件，应用启动时自动读取。

| 配置项 | 用途 |
| --- | --- |
| `REDIS_URL`、`REDIS_PASSWORD`、`REDIS_PORT`、`REDIS_DB` | Redis 地址、密码、端口和库 |
| `SOURCE_TIMEOUT_SECONDS`、`REDIS_LOCK_SECONDS` | 源请求读取超时和采集锁有效期 |
| `MONITOR_ENABLED` | 个股、ETF、市场行情和全市场资金的调度、内部接口及 CLI，默认 `true` |
| `QUANT_ENABLED` | 量化 Worker、自动入队、基本面、内部接口和 CLI，默认 `true` |
| `STOCK_MONITOR_XQ_ENABLED`、`XUEQIU_TOKEN` | 雪球开关和访问令牌 |
| `STOCK_MONITOR_INTERNAL_TOKEN` | 内部接口鉴权令牌 |
| `SERVICE_HOST`、`SERVICE_PORT`、`SERVICE_LOG_LEVEL` | 服务监听地址、端口和日志级别 |

部署层只负责 `APP_ENV=prod` 及 Python 日志无缓冲输出，不重复设置业务配置或数值库线程变量。构建配置不预设代理地址。

## 本地运行

以下命令在已激活 `.venv` 的 `be-data-analysis` 仓库根目录执行。首次配置开发环境时，参考 `.env.example` 在 `.env.dev` 中填写 Redis 连接信息。

使用 `.env.dev` 在本机启动服务，按 `Ctrl+C` 停止。

```bash
python -m app serve --config dev
```

监听地址和端口由所选配置文件决定。另开终端按实际端口检查服务和 Redis 连通性。以下示例适用于监听本机端口 `8000` 的情况。

```bash
curl -fsS http://127.0.0.1:8000/health
```

使用 `.env.prod` 在本机启动时，运行以下命令。日常采集与研究使用自动生成的沪深主板证券池。回测在工作台选择归档研究任务或有历史证据的证券。量化库的清洁重建与重新采集顺序见[量化工作台](docs/quant/research-workbench.md)。

```bash
python -m app serve --config prod
```

`--config` 优先于 `APP_ENV`。省略 `--config` 时沿用 `APP_ENV`，默认读取 `.env.dev`。

如果服务监听本机端口 `18801`，另开终端执行 `curl -fsS http://127.0.0.1:18801/health` 检查服务。

开发环境单次采集命令如下。

```bash
APP_ENV=dev python -m app collect
```

`serve` 提供健康接口。监控开启时，个股、ETF、市场行情和资金各按独立的 120 秒周期运行，同任务不重叠、不积压或补跑。自动与手动共享全局 6 路、市场和量化各 4 路及单源配额；个股和市场行情各最多三项在途，ETF全表及资金分页按原业务复用。详见[采样调度与并发](docs/runtime/sampling-scheduling.md)。北京时间交易日上午 09:30–11:30、下午 13:00–15:10 每两分钟尝试采集一次。两次市场启动至少120秒；快轮按定点节奏，耗时>=120秒的慢轮完成回收后若仍在交易窗口立即接续；不补历史时段、不重叠，非交易日由交易日历跳过。locked/throttled等快速退出等待下一定点，不忙循环。CLI `collect` 使用 auto，可在采集窗口内主动触发，但仍受 Redis 锁、120 秒最小间隔和源冷却限制。

交易日历通过 AKShare 新浪接口独立刷新后缓存在 Redis DB 2。监控启用，或量化启用且配置了 MySQL 时，服务启动时补建一次，每月 1 日北京时间 00:10 常规刷新，失败自动重试每天最多一次。缓存未覆盖当天时不会凭工作日推断交易日，市场快照降级、个股跳过。`python -m app calendar-refresh` 可手动触发受限频保护的自动刷新。受保护的同步手动任务接口见 [交易日历与内部任务 V1](docs/calendar/trading-calendar-jobs-v1.md)。

本机 scheduler 使用 `/scheduler/api/local/market-data/v1` 下的八个固定 POST 业务入口，真实回环直连无需令牌；Java 调用 Python 内部接口仍需 `X-Internal-Token`。八项映射、同步结果与等待上限见上述文档。

第三方接口说明可通过 `python -m app sources` 查看，`--json` 输出完整静态元数据；命令不读取配置、不连接 Redis、不请求源站。13 个唯一函数、14 种参数组合及只读源验证/完整刷新区别见 [数据源与手动健康验证](docs/providers/source-health-check.md)。

### 本地仅启动量化补跑

在私有 `.env.dev` 中配置本地补跑要用的 Redis 和量化 MySQL，并设置以下开关。

```dotenv
QUANT_ENABLED=true
MONITOR_ENABLED=false
```

运行 `python -m app serve --config dev`，从工作台的「历史日线 → 补齐缺口」提交任务。Worker 会继续领取所连 MySQL 中的已有任务，盘后入队和基本面自动任务也按原规则运行。共享交易日历继续刷新。

开关接受 `true/false/1/0`，修改后重启生效。被关闭的内部接口通过鉴权后返回 HTTP 503，对应 CLI 返回非零退出码。两项均关闭时，`/health`、`calendar-refresh` 及其内部刷新接口仍可用。

## 服务器容器部署

在服务器的 `be-data-analysis` 目录准备 `.env.prod`（参考 `.env.example`），其中 `REDIS_URL` 必须是容器可访问的地址；宿主机 Redis 使用 `REDIS_URL=host.docker.internal`，并通过 `REDIS_PORT`、`REDIS_DB` 指定端口和库。Compose 已配置 `host-gateway` 映射，并通过 `env_file` 自动将 `.env.prod` 配置注入运行容器；配置文件由 `.dockerignore` 排除，不进入镜像。然后执行：

```bash
docker compose up -d --build

curl -f http://127.0.0.1:18801/health
tail -f /data/logs/be-data-analysis/service.log
```

`compose.yaml` 将宿主机 `/data/logs/be-data-analysis/` 挂载到容器 `/app/logs/`。服务与定时采集子进程的标准输出、错误和 Uvicorn 日志都写入 `service.log`。容器以 UID/GID 10001 运行，因此宿主机日志目录须对该用户可写。应用端口映射为宿主机 18801 到容器 8000；容器部署时在 `.env.prod` 中配置 `SERVICE_HOST=0.0.0.0`、`SERVICE_PORT=8000`，原生部署则使用专用样例的虚拟IP和18801端口。查看服务状态用 `docker compose ps`，重启用 `docker compose restart`。

生产镜像不安装 `pytest/httpx` 测试依赖，测试目录也不进入构建上下文。修改 `.env.prod` 后执行 `docker compose up -d` 重新创建容器以加载新配置；`restart` 不重新读取 env 文件。

日志轮转配置见 `deploy/logrotate.conf`，可复制到服务器 `/etc/logrotate.d/be-data-analysis`。配置使用 `copytruncate`，无需重启服务即可轮转正在写入的文件。

重叠运行由 Redis 锁阻止。市场普通网络、读取超时、解析或数据校验失败只暂停失败模块五分钟；明确403/429或有证据的风控拒绝才暂停共享源两小时；ETF 普通网络、超时、格式及标准化错误冷却五分钟。冷却跳过只记录 INFO 和剩余 TTL，不续期、不访问源站、不新增曲线点，已有有效数据保留为 STALE。

源进程异常退出不触发源冷却，超时/取消仍TERM/KILL并回收。一个服务父进程启动个股、ETF、市场行情、资金四个独立120秒周期，各任务不重叠、不积压、不补跑。个股最多三只、指数/行业/概念最多三项在途；即时资金页数发现串行、两页滑动窗口、两条通道各自复用Session，ETF一次全表。完整市场刷新优先提交资金与三项行情共四个候选调用，按完成顺序发布，真实源配额不变。

四个采集入口为`stock:source-control:v1:entry:{monitor,etf,quotes,funds}`，日历使用calendar入口、交易所股票字典使用 market-reference 入口，量化参考采集使用 reference 入口；股票资料与报价共用monitor，ETF资料/字典/资产配置共用etf。原完整market刷新原子获取quotes/funds，忙时立即locked/409。自动和手动均原子取得全局 6 路、市场或量化 4 路以及对应单源名额；租约 30 秒，每 10 秒共同续租，HTTP间隔、冷却、源超时不变。资金只读有效日历缓存，UNKNOWN时降级，由独立日历任务补建。

每模块/每股完成立即发布。市场快照采用WATCH/MULTI/EXEC，只合并本次变化模块；首次尝试后最多3次冲突重试，每次重新读最新快照/版本。资金点、股票版本与通知仍在原监控锁及同一事务中，失败变化通知不造点。控制Redis或业务发布失败停止后续处理。详见[执行控制与源验证](docs/providers/source-health-check.md)。

行情快照、曲线及个股/ETF行情`state-id`由Python独占写入；Java只维护启用清单并在原主题发布`{"resync":true}`，不改写行情版本。Python内部写入协调、增量版本链及同事务通知保持不变，手动与scheduler接口业务不变。职责、运行边界及本轮43项离线回归记录见[发布归属说明](docs/runtime/sampling-scheduling.md#行情版本与配置通知的归属)。

代码按`app/api`、`runtime`、`providers`、`calendar`、`market`、`stock_monitor`、`etf_monitor`分包；`main/cli/__main__`与`core`保留。Python只输出结构化JSON，不生成HTML或全局改写字符串；展示文本的转义、合法HTTP/HTTPS外链限制由实际渲染端处理，不把转义内容写入业务存储。

请求连接上限五秒，读取上限由 `SOURCE_TIMEOUT_SECONDS` 控制（默认十五秒），保留源接口原有更短限制。同花顺分页至少间隔一秒，ETF 资料请求至少间隔两秒。日志包含上海时间、PID、任务、接口和模块耗时，已知 Redis 故障仅记录脱敏分类，分页进度条关闭。

同花顺个股资金的必需字段为涨跌幅、流入和流出；缺失或冲突时整批失败。有效批次净额始终以流入减流出计算，源净额可缺失，仅对具有有效源净额的同一股票子集作审计。标准化失败日志包含原因、字段、六位代码及异常行数，不包含原始字段值。

健康接口为 `GET /health`，仅对 Redis 执行 PING（连接和读取各一秒，无重试），不可用时返回 HTTP 503，不调用行情源。调度业务在服务父进程内执行；每个实际源调用独立spawn子进程。个股和 ETF 内部同步接口需 `X-Internal-Token` 鉴权。

个股监控 V1 使用独立的交易所股票字典和雪球资料/报价。`STOCK_MONITOR_XQ_ENABLED` 默认 `false`；关闭时自动调度和手动 `python -m app monitor-sample` 均不访问雪球，资料接口也拒绝调用。明确开启且配置 `XUEQIU_TOKEN` 后，服务在交易日盘中每两分钟对 Redis enabled 清单中的最多 10 只股票采样。配置、接口样例、Redis 键及频控见 [个股监控 V1](docs/stock_monitor/stock-monitor-v1.md)。

市场快照另含新浪五只核心指数模块。ETF 监控独立使用新浪交易价格、同花顺基金基本资料，以及受总闸控制的雪球资产配置；盘中每两分钟对最多 10 只已启用 ETF 采样。同花顺资料独立同步，不受雪球总闸限制，采用 30 分钟资料限频与 180 秒批次预算。数据源、Redis 键、内部接口与不可用字段见 [核心指数与 ETF V1](docs/etf_monitor/index-etf-sources-v1.md)。

同花顺三组即时接口没有可靠源交易日期或源时间；快照的 `tradeDate` 仅依据交易日历，`lastSuccessAt` 和市场曲线的 `collectedAt` 是采集时间。

## 本机手动刷新模式

内部 POST 先验证 `X-Internal-Token`。业务开启时再验证 `X-Collection-Mode`，缺省为 `auto`，仅接受精确的 `auto`、`manual`，其他值返回 400。四种 jobs 刷新、股票/ETF字典和资料以及ETF资产配置均支持，同步返回原响应，不新增jobId。Java只有八个scheduler本机回环POST明确发送manual；admin、定时与CLI保持auto。

manual每请求独立执行器，个股/市场行情子集最多三项在途，完整市场四个候选、即时资金两页窗口，其他批次仍串行，跳过采集任务和入口锁、普通故障冷却及 120 秒、单股、资料 1800 秒和日历刷新间隔，并继续遵守三层源配额。manual成功与普通失败不读取、写入或续期AUTO普通冷却/间隔/采集锁。

两模式共享每次物理HTTP启动间隔：THS≥1秒、THS资料≥2秒、新浪≥0.2秒、雪球/交易所≥1秒；保留401/403/429及确认风控、雪球总闸/Token、最多10只监控、源超时/批次截止/TERM/KILL回收、异常进程退出分类及Redis失败停止。普通冷却使用原适用键加`:ordinary`，确认风控使用`stock:source-control:v1:risk:{group}`，值包含原因。原因未知的旧冷却键两模式均等待自然过期，不按TTL猜测原因、不自动删除。

manual允许休市及窗口外刷新。股票使用真实源日期/时间，写入临界区再次检查不倒退；收盘须源时间严格大于15:00，不补历史点。无可靠源日期的市场/指数/ETF在窗口外或日历未知/休市只更新快照与实际采集时间，tradeDate=null，成功或失败降级的日内series均为空，不生成资金/价格日内点；当年日历覆盖校验仍保留。所有采集复用同一标准化与缓存，市场WATCH/MULTI/EXEC、股票事件锁及日历/ETF/字典短写锁仍生效，交错写入合并实际曲线点且版本通知同事务。

AUTO字典复用当天合法缓存；MANUAL字典强制一次新浪全表重新采集并更新轻量缓存，失败保留旧缓存。股票资料主请求始终执行，有效120秒报价市值仅用于缺失字段补充。

```bash
# 在本机服务上同步刷新；令牌从已配置环境获取，不在命令中写真实值。
curl -X POST http://127.0.0.1:8000/internal/jobs/v1/market/refresh \
  -H "X-Internal-Token: ${STOCK_MONITOR_INTERNAL_TOKEN}" \
  -H 'X-Collection-Mode: manual'
```

生产端口映射沿用现有Compose，配置仍默认`.env.dev`、`APP_ENV=prod`选择`.env.prod`。手动模式接口说明见[源依赖与验证](docs/providers/source-health-check.md)。

## Redis 契约

快照键是 `stock:market:v1:snapshot`，值为普通 UTF-8 JSON 且不设 TTL；快照、同批已启用股票的资金点和更新通知在同一 Redis 事务中提交。市场与个股各有版本 ID，通知供读取方生成增量事件并在缺口时重同步。锁键是 `stock:market:v1:lock`。字段、单位和状态说明见 [V1 快照契约](docs/market/market-snapshot-v1.md)。

## 验证

```bash
python -m compileall app
```

仓库不提供已删除的tests目录或默认pytest入口。2026-10-14的155项验证使用/tmp中的模拟HTTP、固定DataFrame和fake Redis；本轮未重跑，历史命令见[源验证记录](docs/providers/source-health-check.md)。真实源健康、生产性能和生产部署仍未实测。

量化申请、Python 计算、三年 MySQL 留存与日线采集覆盖见 [盘后量化工作台](docs/quant/research-workbench.md)。
