# 清理旧行情报价缓存

在 Spring Boot 读端切换到现行报价契约时执行一次。先停止个股和 ETF 的旧采集入口，包括自动任务、手动刷新和 CLI。暂停读端 GET 与 SSE，等待在途请求结束。

在安装了项目 Python 依赖的环境中，通过发布环境的机密配置注入 `CLEANUP_REDIS_URL`。显式指定目标库，格式为 `redis://<主机>:<端口>/<库号>`，TLS 使用 `rediss://`。核对目标与业务实例匹配后在仓库根目录执行。

```sh
python deploy/retire-legacy-quotes.py
```

- 只检查 `stock:monitor:v1:quote:` 下按交易所加六位数字存储的 XQ V1 个股报价。对 `FRESH` 与 `STALE` 报价检查 `price`、`changePercent`、`amount`、`low`、`high`、`open`、`limitUp`、`limitDown`、`averagePrice`、`volume`、`previousClose`。缺少任一字段时删除该条缓存，有删除时同时清除 `stock:monitor:v1:state-id`。
- 只修改 `stock:etf-monitor:v1:snapshot` 内缺失 `buyPrice` 或 `sellPrice` 的报价，将对应条目的 `quote` 置为 `null`。保留同一条目及其他条目的价格序列和快照 TTL，将快照内 `stateId` 置为 `null`，并清除独立的 `stock:etf-monitor:v1:state-id`。
- 显式为 `null` 的报价字段符合现行契约。价格历史、启用清单、市场快照及 MySQL 记录保留。没有旧报价时脚本不更新数据或状态。

清理在一个 Redis 事务内完成，不发布 SSE 事件。遇到快照解析异常或受到监视的缓存发生变化，核对异常数据和写入端停用状态后重试。

启动现行采集和新版 Spring Boot，客户端先发起全量 GET，再重新建立 SSE 订阅。成功采集将重新发布报价和状态版本，首次通知的 `baseStateId` 为 `null`。成功采集前，受影响标的的最新报价可能暂不可用。
