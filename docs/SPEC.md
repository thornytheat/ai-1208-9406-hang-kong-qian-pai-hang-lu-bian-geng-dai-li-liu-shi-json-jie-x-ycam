# 协议与接口规格 (`SPEC.md`)

## 1. 航路变更 JSON 帧结构

流式输入支持换行分隔 JSON（NDJSON）或连续顶层 JSON 对象，编码为 UTF-8（可选首部 BOM `EF BB BF`）。每条顶层对象必须包含以下字段：

| 字段 | 类型 | 约束 |
| --- | --- | --- |
| `amendment_id` | string | 非空唯一修正编号，同一放行单下幂等键 |
| `flight_no` | string | 航班号，须与放行单航班号匹配 |
| `policy_version` | integer | 必须等于当前有效燃油策略版本 |
| `leg_amendment` | object | 包含 `origin`、`destination`（4位大写 ICAO）、`flight_level`（10..450）、各类油量（kg）与 `reason` |
| `waypoints` | array | 至少 2 个航路点，每项含 `code`（3-5位大写字母数字）、`lat`（-90..90）、`lon`（-180..180）、`fl`（10..450）、递增 `eto_min` |
| `alternate` | object | 含 `icao`（4位大写 ICAO）、`name`（UTF-8 描述）、`min_weather_ok`（bool）、`runway_length_m`（int） |

## 2. 燃油裕度校验规则

对于放行单绑定的机型策略 `P`：

1. 所有基础油量必须满足 `trip_fuel_kg > 0`、`alternate_fuel_kg > 0`、`taxi_fuel_kg >= 0`、`block_fuel_kg > 0` 且 `block_fuel_kg <= P.max_block_fuel_kg`。
2. 不可预期油 `contingency_fuel_kg >= trip_fuel_kg * P.min_contingency_ratio`。
3. 最后储备油 `final_reserve_kg >= P.min_final_reserve_kg`。
4. 额外裕度 `margin_kg = block_fuel_kg - (trip_fuel_kg + contingency_fuel_kg + alternate_fuel_kg + final_reserve_kg + taxi_fuel_kg)` 必须满足 `margin_kg >= P.min_extra_margin_kg`。
5. 备降场必须满足 `alternate.min_weather_ok == true` 且 `alternate.runway_length_m >= P.min_runway_length_m`。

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
| `STALE_POLICY_VERSION` | 报文 `policy_version` 与当前有效策略版本不一致 |
| `RELEASE_ABORTED` | 目标放行单已中止或回滚 |
| `REVISION_CONFLICT` | 持久化提交时发生乐观锁修订号冲突 |
| `IDEMPOTENT_CONFLICT` | 相同 `amendment_id` 携带了不同载荷摘要 |
