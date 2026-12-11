# 第三方数据源与诊断

`python -m app sources --json` 读取本仓静态源目录。目录记录实际函数、参数、请求域名、认证条件、超时、字段及业务用途。`NOT_CHECKED` 表示未发起健康验证。命令无需业务配置和 Redis。 [静态源目录](../../app/providers/catalog.py)

```bash
python -m app sources
python -m app sources --json
```

## 来源与时间口径

| 业务 | 上游 | 读取与可用性 |
| --- | --- | --- |
| 共享交易日历 | 新浪 | 缓存须覆盖目标日期，日历未知时保留未知状态。 |
| 行业、概念、即时资金 | 同花顺 | 固定 AKShare 1.20.70 的即时个股资金分页使用稳定代码倒序，检查完整页数、证券重复和金额，再同批生成市场宽度与资金汇总。 |
| 五只核心指数 | 新浪 | 校验配置范围所需代码及点位。采集时间不能证明源交易时点。 |
| 上市字典 | 上交所、深交所、北交所 | 上海主板与科创板分别查询，再与深圳和北京清单合并。字典任一组合失败时拒绝部分返回。 |
| 个股报价与资料 | 雪球 | 需开启授权总闸并配置 Token。报价源时间按北京时间解释，严格晚于 15:00 才确认收盘。资料缺市值时才复用符合条件的报价市值。 |
| ETF 交易价和字典 | 新浪 | 同一张 ETF 全表同时生成启用标的报价和轻量字典。交易价格、基金净值和收盘确认采用各自口径。 |
| ETF 基金资料、资产配置 | 同花顺、蛋卷 | 成立日、上市日和请求报告期各自独立。资产配置入口要求雪球授权，蛋卷函数只传证券、报告期和超时。 |
| 量化日线、复权及参考数据 | 新浪、腾讯证券及交易所 | 新浪主采，完成该任务新浪阶段后才由腾讯补主板不复权日线的已核验缺口。 |
| 量化基本面与公告 | 同花顺、巨潮资讯 | 记录财务报告期、披露时点及实际可见时间。 |

市场和 ETF 字段见 [市场快照](../market/market-snapshot-v1.md) 及 [指数与 ETF](../etf_monitor/index-etf-sources-v1.md)，量化字段见 [工作台](../quant/research-workbench.md)。

## 验证方式与影响

| 操作 | 检查内容 | 运行影响 |
| --- | --- | --- |
| `python -m app sources --json` | 静态接口说明 | 无外部请求与 Redis 连接。 |
| `GET /health` | Redis PING | 检查服务所连 Redis。 |
| Provider 加对应标准化函数 | 源请求、解析、字段和有效行 | 真实请求可能写入 Redis 配额、限频或冷却控制键。 |
| 采集 CLI 或 scheduler 固定刷新接口 | 完整业务流程 | 可能写入行情、日历、数据库、曲线或更新通知。 |

验证单个源时，在隔离环境使用当前固定依赖和明确的 Provider 参数，只执行所需源及标准化。记录北京时间、接口、响应状态、总耗时、行数、校验原因和已知源时间。采集时刻与源时刻分别记录。日志只记录脱敏字段，原始响应和凭据留在源系统。

例如以下命令在开发环境请求同花顺行业资金，仅输出标准化前后的行数和诊断。它可能更新源控制键，行情快照、曲线和数据库由完整业务任务更新。

```bash
APP_ENV=dev .venv/bin/python -c '
import json
from app.market.normalize import normalize_sectors
from app.providers.akshare_market import AkShareMarketProvider
from app.providers.http import error_metadata

try:
    rows = AkShareMarketProvider(15).sector_fund_flow("industry")
    result = normalize_sectors(rows, "industry")
except Exception as exc:
    print(json.dumps(error_metadata(exc), ensure_ascii=False))
    raise SystemExit(1)
print(json.dumps({"rowCount": len(rows), "validCount": len(result["items"])}))
'
```

内部 POST 先校验 `X-Internal-Token`，再处理 `X-Collection-Mode`。省略模式使用 `auto`。`manual` 跳过自动入口及任务锁、周期和普通冷却，继续遵守共享的全局、业务、分组配额、物理 HTTP 限速、已确认风险冷却、授权及写入保护。交易日历未知或盘外行情按各自口径处理。完整刷新由 Java 本机接口发起，入口与影响范围见[交易日历与内部任务](../calendar/trading-calendar-jobs-v1.md)。 [采样调度与并发](../runtime/sampling-scheduling.md)

## 故障定位

- **服务探活失败**。先核对配置环境、Redis 实例与数据库编号、连接权限。源请求由独立子进程执行，检查应用和源进程日志的分类。
- **数据源返回异常**。区分配额未取得、冷却、HTTP 失败、解析失败、业务数据校验失败以及资源退出。HTTP 成功后仍需核对格式、单位与日期。相同 `sourcePid` 可关联初始化、网络和回收记录，TERM/KILL 只表明回收动作。
- **同花顺资金缺页或冲突**。核对页数、页码、六位证券代码倒序与有效行数。检查总资金与市场宽度是否来自同一次完整批次。需升级 AKShare 时，离线检查安装包的解析与分页方法再更新适配。
- **交易所字典不完整**。查看同一请求下 `main`、`star`、`sz` 或 `bj` 组合，以及 `phase=source`、`phase=validate` 和批次错因。常见分类包括 `EMPTY_BATCH`、`INVALID_SHAPE`、`MISSING_FIELDS`、`NO_VALID_ROWS` 和 `DUPLICATE_CONFLICT`。
- **雪球授权、请求或域名异常**。检查授权总闸和 Token 配置是否存在，再对照 `HOME`、`QUOTE`、`PROFILE`、`ASSET_ALLOCATION` 阶段的 HTTP 状态、内容类型与脱敏重定向域名。`DOMAIN_NOT_ALLOWED` 表示下一跳目标未在源配置中获准。
