# Docker Compose 部署

原生服务和容器共用同一套业务配置。切换运行方式前先停旧实例，避免重复调度。 [systemd 部署](native-systemd-deployment.md)

在服务器的 `be-data-analysis` 目录准备 `.env.prod`（参考 [配置样例](../../.env.example)），其中 `REDIS_URL` 必须是容器可访问的地址；宿主机 Redis 使用 `REDIS_URL=host.docker.internal`，并通过 `REDIS_PORT`、`REDIS_DB` 指定端口和库。Compose 已配置 `host-gateway` 映射，并通过 `env_file` 自动将 `.env.prod` 配置注入运行容器；配置文件由 `.dockerignore` 排除，不进入镜像。然后执行：

```bash
docker compose up -d --build

curl -f http://127.0.0.1:18801/health
tail -f /data/logs/be-data-analysis/service.log
```

`compose.yaml` 将宿主机 `/data/logs/be-data-analysis/` 挂载到容器 `/app/logs/`。服务与定时采集子进程的标准输出、错误和 Uvicorn 日志都写入 `service.log`。容器以 UID/GID 10001 运行，因此宿主机日志目录须对该用户可写。应用端口映射为宿主机 18801 到容器 8000；容器部署时在 `.env.prod` 中配置 `SERVICE_HOST=0.0.0.0`、`SERVICE_PORT=8000`，原生部署则使用专用样例的虚拟IP和18801端口。查看服务状态用 `docker compose ps`，重启用 `docker compose restart`。

生产镜像不安装 `pytest/httpx` 测试依赖，测试目录也不进入构建上下文。修改 `.env.prod` 后执行 `docker compose up -d` 重新创建容器以加载新配置；`restart` 不重新读取 env 文件。

日志轮转配置见 [轮转配置](../../deploy/logrotate.conf)，可复制到服务器 `/etc/logrotate.d/be-data-analysis`。配置使用 `copytruncate`，无需重启服务即可轮转正在写入的文件。
