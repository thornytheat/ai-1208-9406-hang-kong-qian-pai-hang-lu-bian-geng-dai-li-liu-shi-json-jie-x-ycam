# 协议与接口规格 (`SPEC.md`)

## 1. 航路变更 JSON 帧结构

流式输入支持换行分隔 JSON（NDJSON）或连续顶层 JSON 对象，编码为 UTF-8（可选首部 BOM `EF BB BF`）。每条顶层对象必须包含以下字段：

| 字段 | 类型 | 约束 |
| --- | --- | --- |
| `amendment_id` | string | 非空唯一修正编号，同一放行单下幂等键 |
| `flight_no` | string | 航班号，须与放行单航班号匹配 |
| `policy_version` | integer | 必须等于该放行单**受理（创建）时绑定**的燃油策略版本（`bound_policy_version`），而非全局最新版本 |
| `leg_amendment` | object | 包含 `origin`、`destination`（4位大写 ICAO）、`flight_level`（10..450）、各类油量（kg）与 `reason` |
| `waypoints` | array | 至少 2 个航路点，每项含 `code`（3-5位大写字母数字）、`lat`（-90..90）、`lon`（-180..180）、`fl`（10..450）、递增 `eto_min` |
| `alternate` | object | 含 `icao`（4位大写 ICAO）、`name`（UTF-8 描述）、`min_weather_ok`（bool）、`runway_length_m`（int） |

## 2. 燃油裕度校验规则

校验始终针对**放行单绑定的机型策略版本 `P = flight_releases.bound_policy_version`** 执行，与当前全局最新策略版本无关：

1. 所有基础油量必须满足 `trip_fuel_kg > 0`、`alternate_fuel_kg > 0`、`taxi_fuel_kg >= 0`、`block_fuel_kg > 0` 且 `block_fuel_kg <= P.max_block_fuel_kg`。
2. 不可预期油 `contingency_fuel_kg >= trip_fuel_kg * P.min_contingency_ratio`。
3. 最后储备油 `final_reserve_kg >= P.min_final_reserve_kg`。
4. 额外裕度 `margin_kg = block_fuel_kg - (trip_fuel_kg + contingency_fuel_kg + alternate_fuel_kg + final_reserve_kg + taxi_fuel_kg)` 必须满足 `margin_kg >= P.min_extra_margin_kg`。
5. 备降场必须满足 `alternate.min_weather_ok == true` 且 `alternate.runway_length_m >= P.min_runway_length_m`。

## 2.1 受理边界与策略版本钉扎

- 每条放行单在**受理（`POST /api/v1/releases` 创建）那一刻**钉扎当时有效的策略版本 `bound_policy_version`，该值持久化在 SQLite `flight_releases` 行内，是后续所有裁决的唯一版本来源；不依赖任何内存会话状态，因此同一字节流无论如何分块（包括切在半个多字节汉字中间）裁决结果完全一致。
- `POST /api/v1/fuel-policies` 发布新版本**默认不迁移任何在途 ACTIVE 放行单**：升版前已受理的在途单继续按旧版规则裁决并正常放行；升版后新受理的放行单自动绑定最新版，油量不达标立即以 `INSUFFICIENT_FUEL_MARGIN` 拦截，携带旧版本号的报文以 `STALE_POLICY_VERSION` 隔离。
- 显式传 `upgrade_active_releases=true` 时，策略插入与在途单批量改绑在**同一 SQLite 事务**内完成；中途任何失败整体回滚，新版本不落库、所有放行单恢复原绑定版本与修订号，同批航班可继续从原 chunks 入口收报文。
- 已获批修正的重放：相同 `(release_id, amendment_id)` 且载荷摘要一致时直接返回原 `CommitReceipt`（`idempotent_hit=true`、原修订号、原策略版本），**不新增签派记录、不推进修订号**，即使重放发生在策略升版之后。
- 每笔落库的燃油放行都可在 `committed_amendments.policy_version` 与放行单 `bound_policy_version` 中查到实际使用的规则版本，并可通过 `GET /api/v1/releases/<id>/amendments` 核验。

## 3. 错误码规范

| 错误码 | 触发条件 |
| --- | --- |
| `BACKPRESSURE_ACTIVE` | 缓冲区超过高水位阈值 |
| `BUFFER_OVERFLOW` | 单航班或全局缓冲区容量超限 |
| `INVALID_UTF8` | 非法字节序列、过长编码、孤立代理码位或 EOF 截断多字节序列 |
| `MALFORMED_JSON` | 词法或语法错误、非法转义或非法数值字面量 |
| `DEPTH_LIMIT_EXCEEDED` | JSON 嵌套深度超过 `max_depth` |
| `TOKEN_LIMIT_EXCEEDED` | 单字符串或数值词元超过 `max_token_bytes` |
| `TRUNCATED_EOF` | 流结束时存在未闭合的 JSON 帧 |
| `INVALID_WAYPOINT_OR_ICAO` | 起降/备降 ICAO 码、航路点编码、经纬度或预计时间非法 |
| `INSUFFICIENT_FUEL_MARGIN` | 任一油量规则、额外裕度或备降场条件不满足 |
| `STALE_POLICY_VERSION` | 报文 `policy_version` 与放行单受理时绑定的 `bound_policy_version` 不一致 |
| `POLICY_PUBLISH_ROLLED_BACK` | 策略发布（含可选批量改绑）事务中途失败，已整体回滚，原策略版本与放行单绑定保持不变 |
| `RELEASE_ABORTED` | 目标放行单已中止或回滚 |
| `REVISION_CONFLICT` | 持久化提交时发生乐观锁修订号冲突 |
| `IDEMPOTENT_CONFLICT` | 相同 `amendment_id` 携带了不同载荷摘要 |
