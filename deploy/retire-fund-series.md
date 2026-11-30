# 退役资金采样缓存

在 Python、Spring Boot 和前端的同一次发布中执行。先停止所有旧版采集实例（含自动任务、手动刷新入口和 CLI），并暂停旧版 Spring Boot 的查询和 SSE 流量，等待在途写入结束。

在装有本项目 Python 依赖的环境中，通过发布环境的机密配置将目标 Redis 连接字符串注入 `CLEANUP_REDIS_URL`，显式指定目标 Redis 的库号。地址格式为 `redis://<主机>:<端口>/<库号>`，启用 TLS 时使用 `rediss://`。核对主机与库号和业务实例对应后，在仓库根目录运行：

```sh
python deploy/retire-fund-series.py
```

脚本输出三项清理计数。一次 Redis 事务清理以下数据：

- 删除以 `stock:monitor:v1:fund-series:` 开头的逐股采样键及日期、标的索引。
- 从 `stock:market:v1:snapshot` 删除含旧采样字段的 `marketFundFlow` 模块。若仅存该模块则删除空快照；若有其他模块则保留原版本及其内容。已采用新版格式或没有资金数据的模块保留。
- 从 `stock:etf-monitor:v1:snapshot` 的标的条目删除旧资金占位字段，保留价格、状态版本及快照 TTL。MySQL 的 ETF 资产配置报告不受影响。

脚本可重复执行。若快照协议异常或执行时检测到快照变化，核对快照及旧任务的停止状态再重试。脚本不发布更新事件。

启动新版 Python 和 Spring Boot 并恢复前端流量。客户端重新发起全量 GET 后建立 SSE 订阅。首次成功采集会发布新的大盘流入、流出数值；在此之前页面显示缺失状态。
