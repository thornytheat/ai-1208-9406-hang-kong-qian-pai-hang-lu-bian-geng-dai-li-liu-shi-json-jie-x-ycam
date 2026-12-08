> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# Flight Dispatch Stream (`flight_dispatch_stream`)

航空签派航路变更代理流式 JSON 解析与燃油裕度校验服务。系统仅依赖 Python 3.11 标准库，面向民航签派改航代理输出的增量嵌套 JSON 工具调用流（含中文备降场说明、转义引号、Unicode 转义及任意网络分块），执行严格 O(N) 流式解析、航路点与备降场规则核验、版本化燃油裕度校验以及 SQLite WAL 持久化签派放行记录。

## 模块架构

- `airway_buffer`: 多航班流式报文接入、有界环形缓冲区与高/低水位背压控制。
- `stream_utf8`: 增量 UTF-8 与 BOM 解码器，跨分块精确追踪字节偏移与码位偏移。
- `json_cursor`: 无回溯 O(N) 增量流式 JSON 词法游标，处理分块字符串、`\uXXXX` 代理对转义、数值词元与深度上限保护。
- `reroute_fsm`: 航路改航协议状态机，增量提取 `leg_amendment`、`waypoints`、`alternate` 并校验 ICAO/航路点与策略版本。
- `fuel_margin`: 放行前发送/缓冲策略引擎，结合当前机型燃油策略版本核算航程油、不可预期油、备降油、最后储备油与额外裕度。
- `rejected_legs`: 畸形帧隔离与分隔符重同步模块，隔离语法损坏、EOF 截断、无效航路点、燃油裕度不足与过期策略版本帧。
- `dispatch_store`: SQLite WAL 持久化层，管理机型燃油策略版本（历史版本永久保留）、放行单受理时刻版本钉扎（`bound_policy_version`）、放行单修订号、乐观锁冲突检测、幂等写入、策略发布与批量改绑的单事务原子提交/回滚审计。
- `equivalence_lab`: 1 字节/随机分块/整块等价性验证、吞吐量与 P95/`tracemalloc` 基准测试以及畸形流模糊测试工具。

## 快速运行

### 本地运行单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### CLI 子命令

```bash
# 运行端到端航空签派流式解析与燃油校验演示
PYTHONPATH=src python3 -m flight_dispatch_stream.cli demo

# 运行吞吐量、P95 延迟与 tracemalloc 峰值内存基准测试
PYTHONPATH=src python3 -m flight_dispatch_stream.cli bench --items 1500

# 运行任意分块等价性与畸形流对抗测试
PYTHONPATH=src python3 -m flight_dispatch_stream.cli fuzz --seed 42

# 启动 HTTP API 服务
PYTHONPATH=src python3 -m flight_dispatch_stream.cli serve --host 0.0.0.0 --port 8000
```

### Docker Compose 启动

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18305/healthz
curl -fsS http://127.0.0.1:18305/routes
```

## HTTP API

- `GET /healthz`: 服务健康状态、活跃放行单数与数据目录状态。
- `GET /routes`: 列出全部 HTTP 路由。
- `POST /api/v1/fuel-policies`: 创建或升版机型燃油策略。默认只发布新版本、不迁移在途放行单（升版前受理的在途单继续按绑定旧版放行）；传 `upgrade_active_releases=true` 可在单事务内原子改绑全部 ACTIVE 放行单，失败整体回滚。
- `POST /api/v1/releases`: 创建航班放行单（受理），钉扎当前最新机型燃油策略版本到 `bound_policy_version`，作为该单后续全部裁决的唯一规则版本。
- `POST /api/v1/releases/<id>/chunks`: 按任意分块推送流式 JSON 字节数据（支持 Base64 或 UTF-8 文本与 `eof` 标志）。
- `GET /api/v1/releases/<id>/amendments`: 查询该放行单下已核准提交的航路修正计划与隔离记录。
