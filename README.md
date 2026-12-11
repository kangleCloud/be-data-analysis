# be-data-analysis

行情与量化研究服务。采集行情、资金、个股与 ETF 监控数据并写入 Redis。盘后量化使用沪深主板证券池，行情证据与研究任务保存在独立 MySQL。Spring Boot 调用内部接口，管理端从 Java 读取结果。 [跨仓架构](../docs/README.md) · [本仓文档](docs/README.md)

## 本地运行

使用 Python 3.12。运行依赖包含固定版本 AKShare 1.20.70 和 AKQuant 0.4.7。即时资金分页适配绑定当前 AKShare 版本。 [运行依赖](requirements.txt)

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
```

初次运行时将 [配置样例](.env.example) 复制为私有 `.env.dev`，填入开发 Redis。市场采集与 Spring Boot 使用同一 Redis 实例和数据库，样例使用 DB 2。量化启用时还需配置独立 MySQL。运行环境变量覆盖文件值，配置文件中的值按字面读取。

```bash
.venv/bin/python -m app serve --config dev
curl -fsS http://127.0.0.1:8000/health
```

按启动日志使用实际监听地址和端口。`--config` 优先于 `APP_ENV`，默认环境为 `dev`。`/health` 检查 Redis 连通性。 [源诊断](docs/providers/source-health-check.md)

| 操作 | 命令 |
| --- | --- |
| 查看静态源清单 | `.venv/bin/python -m app sources --json` |
| 运行一次市场采集 | `APP_ENV=dev .venv/bin/python -m app collect` |
| 刷新共享交易日历 | `APP_ENV=dev .venv/bin/python -m app calendar-refresh` |
| 检查 Python 语法 | `.venv/bin/python -m compileall -q app` |

采集命令会连接配置的 Redis，按实际规则请求源站并更新数据。隔离验证使用模拟源和 Redis。 [采样调度](docs/runtime/sampling-scheduling.md) · [交易日历与内部任务](docs/calendar/trading-calendar-jobs-v1.md)

### 本地仅启动量化补跑

在私有 `.env.dev` 中配置本次补跑使用的 Redis、量化 MySQL 和以下开关。

```dotenv
QUANT_ENABLED=true
MONITOR_ENABLED=false
```

运行 `.venv/bin/python -m app serve --config dev`，从工作台的「历史日线 → 补齐缺口」提交采集。Worker 会领取所连量化库的已有任务，并继续共享日历、盘后入队及基本面调度。量化工作台新建回测按交易日 T+1 确认买入、T+2 卖出。 [量化工作台](docs/quant/research-workbench.md) · [回测口径](docs/quant/backtest.md)

监控与量化开关接受 `true/false/1/0`，重启生效。关闭的业务内部接口鉴权后返回 503。两项均关闭时仍可执行健康检查和手动日历刷新。

## 部署

生产依赖使用 `requirements.txt`。Linux 原生与容器部署选择一种。 [原生 systemd](docs/deployment/native-systemd-deployment.md) · [Docker Compose](docs/deployment/container-deployment.md)
