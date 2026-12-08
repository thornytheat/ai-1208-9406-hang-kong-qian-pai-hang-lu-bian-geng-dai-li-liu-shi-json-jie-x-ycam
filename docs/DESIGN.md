# 系统架构设计 (`DESIGN.md`)

## 1. 数据流与模块分层

`flight_dispatch_stream` 采用严格单向有向无环图（DAG）分层，杜绝循环依赖与跨层私有访问：

```
Layer 0 (基础能力): airway_buffer, stream_utf8, dispatch_store
Layer 1 (词法与隔离): json_cursor (<- stream_utf8), rejected_legs (<- dispatch_store)
Layer 2 (协议与策略): reroute_fsm (<- json_cursor, dispatch_store), fuel_margin (<- reroute_fsm, dispatch_store)
Layer 3 (等价与压测): equivalence_lab (<- Layer 0..2)
Orchestrator: runtime.py -> cli.py / server.py
```

每条航班放行流拥有独立会话上下文，处理链路为：

1. 原始分块字节进入 `airway_buffer`，按单航班与全局字节预算执行有界缓冲和高/低水位背压控制。
2. `stream_utf8` 从缓冲区按块消费字节，处理首部 UTF-8 BOM 与跨块多字节 UTF-8 字符（如中文备降场说明），并记录每个字符对应的精确字节偏移和码位偏移。
3. `json_cursor` 以状态机方式单遍扫描字符流，逐词元输出对象/数组起止、字符串（含 `\uXXXX` 与 UTF-16 代理对）、数值、布尔及 `null`，严禁回溯拼接重解析，并对嵌套深度与单词元体积设置上限。
4. `reroute_fsm` 消费词元流，增量构建候选 `LegAmendment`；帧未完整闭合前持续缓冲，不在中途对外吐出半成品。
5. `fuel_margin` 结合 `dispatch_store` 中绑定的精确机型燃油策略版本，校验不可预期油比例、最后储备油、额外燃油裕度、最大停机坪油量、备降场天气与跑道长度，决策 `EMIT`、`BUFFER` 或 `REJECT`。
6. 通过校验的航路修正经 `dispatch_store` 的 SQLite WAL 事务与乐观锁检查幂等落库；任何语法损坏、EOF 截断、航路点非法、燃油不足或策略版本过期的帧进入 `rejected_legs` 隔离并重同步至下一条有效帧边界。

## 2. 跨模块状态与策略版本联动（受理边界）

- `dispatch_store` 维护 `fuel_policies` 表（按 `aircraft_type` 递增 `policy_version`，历史版本行永久保留）与 `flight_releases` 表（包含 `bound_policy_version`、`revision`、`status`）。
- **版本钉扎点 = 受理点**：放行单创建时把当时最新策略版本写入 `bound_policy_version`。`reroute_fsm`、`fuel_margin` 与落库校验一律以该绑定版本为准（`ingest_chunk` 每次从 SQLite 放行单行重新加载绑定策略并同步会话），不读取"全局当前版本"。因此裁决只取决于放行单受理时刻与报文内容，与字节分块方式、升版时机、内存会话漂移均无关。
- **升版不迁移在途单（默认）**：`DispatchStore.publish_fuel_policy_atomic` 插入新策略版本后即提交，ACTIVE 在途单保留旧绑定，继续按旧版规则完成放行；升版后新建的放行单绑定新版本，`reroute_fsm` 立即以 `STALE_POLICY_VERSION` 拦截旧版本号报文，`fuel_margin` 以 `INSUFFICIENT_FUEL_MARGIN` 拦截油量不达标报文。
- **显式批量改绑与失败回滚**：`upgrade_active_releases=True` 时，策略插入与所有同机型 ACTIVE 放行单的 `bound_policy_version/revision` 更新在**单条 `BEGIN IMMEDIATE` 事务**内完成，任一步失败（含注入故障）触发 `ROLLBACK` 并返回 `POLICY_PUBLISH_ROLLED_BACK`：新版本行、改绑、审计日志全部消失，版本号不被消耗，同批航班放行单维持 ACTIVE 与原绑定，可继续接收 chunks 报文。
- **幂等重放**：`commit_amendment` 在同一事务内先查 `(release_id, amendment_id)`，载荷哈希一致则直接回原回执（`idempotent_hit=true`），不插入新行、不推进 `revision`；升版后重放升版前已获批的原单同样命中该路径。哈希不一致才报 `IDEMPOTENT_CONFLICT`。
- 放行单被中止（`ABORTED`）并回滚时，编排层同步状态至 `reroute_fsm`、`fuel_margin` 与 `rejected_legs`，后续帧以 `RELEASE_ABORTED` 隔离审计。
- **版本可追溯**：每笔 committed amendment 持久化 `policy_version`、`margin_kg` 与完整 `payload_json`，配合放行单 `bound_policy_version` 与 `fuel_policies` 历史行，可复核每笔燃油放行实际使用的规则版本。

## 3. 内存与复杂度控制

- 缓冲层使用固定容量限额，超出高水位发出背压信号，超限拒绝写入，避免慢消费者引发内存无界增长。
- 词法游标与状态机仅保留当前在解析帧的必要状态，完成单帧提交或隔离后立即释放帧内临时缓冲，使大流量处理保持线性时间与有界峰值内存。
