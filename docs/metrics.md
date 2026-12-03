# 指标

指标侧的全部约定：命名规则、标签词表与基数纪律、控制平面与 Agent 的指标族清单、暴露路径与抓取配置、告警规则。日志侧的字段契约、采样与脱敏在 `docs/logging.md`。

## 职责边界

- 覆盖面：控制平面三个进程（controller-manager、scheduler、webhook）、Agent（agentd）写出的 Prometheus 指标。网关与 checkpointd 不注册指标注册表。
- 落点：每个进程在自己的监听地址上暴露 Prometheus exposition 文本，由 Prometheus 抓取。
- 不覆盖：日志字段契约（`docs/logging.md`）、Kubernetes Event、采集链路的日志标签。
- 变更规则：指标名与标签集合被看板和告警引用后只增不改；新增标签值需要同步更新标签词表。

## 指标命名规则

| 规则 | 说明 | 示例 |
|---|---|---|
| 前缀 | 全部业务指标以 `traincache_` 开头 | `traincache_cache_hit_ratio` |
| 计数器后缀 | 计数类以 `_total` 结尾 | `traincache_fetch_requests_total` |
| 时长后缀 | 时长类以 `_seconds` 结尾 | `traincache_request_duration_seconds` |
| 比率后缀 | 比率类以 `_ratio` 结尾 | `traincache_disk_usage_ratio` |
| 队列深度后缀 | 队列长度类以 `_depth` 结尾 | `traincache_repair_queue_depth` |
| 布尔探测后缀 | 能力探测类以 `_supported` 结尾 | `traincache_objectstore_conditional_write_supported` |
| 分组标签 | 按维度拆分的标签放在指标名之后，顺序固定 | `traincache_cache_hits_total{dataset,result,source,phase}` |

`traincache_cache_capacity_bytes_total` 是 gauge，名字带 `_total` 后缀，属于既有命名。`agent/metrics/families.go:42`

## 指标标签词表

全部标签取值在编译期固定。标签值落在词表之外时，该次打点被忽略，不新建时间序列。`agent/metrics/families.go:665`

### Agent 侧词表

| 标签 | 取值 | 代码位置 |
|---|---|---|
| `dataset` | 白名单命中的数据集原名；白名单外归并为 `other` | `agent/metrics/registry.go:245` |
| `result`（通用二元） | `success`、`error` | `agent/metrics/families.go:166` |
| `result`（未命中专用） | `success`、`error`、`refetched` | `agent/metrics/families.go:168` |
| `result`（淘汰触发线） | `normal`、`danger` | `agent/metrics/families.go:169` |
| `source`（命中来源） | `prefetch`、`cache`、`unknown` | `agent/metrics/families.go:128` |
| `source`（消费推进） | `hook`、`inotify` | `agent/metrics/families.go:132` |
| `phase` | `startup`、`steady`、`switch`、`unknown` | `agent/metrics/families.go:123` |
| `cause`（读停顿归因） | `local_slow`、`prefetch_lag`、`origin_slow`、`unknown` | `agent/metrics/families.go:135` |
| `reason`（回源） | `prefetch`、`demand`、`repair`、`other` | `agent/metrics/families.go:143` |
| `reason`（读未命中） | `absent`、`corrupt` | `agent/metrics/families.go:140` |
| `reason`（钩子帧格式） | `parse`、`size` | `agent/metrics/registry.go:39` |
| `reason`（订单源格式） | `magic`、`version` | `agent/metrics/registry.go:21` |
| `reason`（回收跳过） | `manifest_unavailable`、`other` | `agent/metrics/families.go:117` |
| `reason`（订单源回收） | `missing_ttl`、`stale_file` | `agent/metrics/families.go:101` |
| `reason`（订单丢弃） | `resync`、`corrupt`、`invalid` | `agent/metrics/families.go:104` |
| `reason`（网关降级） | `unavailable`、`timeout`、`transport` | `agent/metrics/families.go:83` |
| `priority` | `P0`、`P1`、`P2`、`P3` | `agent/metrics/registry.go:45` |
| `endpoint` | `SubmitPreheat`、`GetPreheatStatus`、`ListSnapshot`、`GetNodeStatus`、`UpdatePreheat`、`CancelPreheat` | `agent/metrics/families.go:212` |
| `state`（订单通道） | `discovered`、`healthy`、`stalled` | `agent/metrics/families.go:97` |
| `source`（容量口径） | `disk`、`bytes` | `agent/metrics/families.go:199` |
| `node` | 进程内单值，取自节点名环境变量 | `agent/metrics/registry.go:65` |
| `level`（日志丢弃） | `DEBUG`、`INFO`、`WARN`、`ERROR` | `agent/metrics/logging.go:15` |
| `component`（日志丢弃） | 采样器绑定的组件名 | `agent/metrics/logging.go:38` |

### 控制平面词表

| 标签 | 取值 | 代码位置 |
|---|---|---|
| `controller` | `dataset`、`warmup`、`warmup-degraded` | `controller/internal/metrics/metrics.go:32` |
| `result`（调和） | `success`、`error`、`requeue` | `controller/internal/metrics/metrics.go:42` |
| `op`（预热 RPC） | `submit`、`update`、`cancel` | `controller/internal/metrics/metrics.go:51` |
| `result`（预热 RPC） | `ok`、`permanent`、`unavailable` | `controller/internal/metrics/metrics.go:61` |
| `state`（门控） | `hold`、`released`、`degraded` | `controller/internal/metrics/metrics.go:71` |
| `result`（进度轮询） | `ok`、`unavailable`、`stale`、`error` | `controller/internal/metrics/metrics.go:81` |
| `result`（调度打分） | `ok`、`no_task_ref`、`invalid_task_ref`、`no_annotation`、`invalid_value`、`task_mismatch`、`stale_generation`、`expired`、`no_node_entry` | `controller/internal/metrics/metrics.go:92` |

## 基数控制

- 数据集维度统一经白名单归并，白名单外的取值全部写成 `other`，序列数不随数据集数量增长。`agent/metrics/registry.go:245`
- 枚举标签的取值来自编译期词表，词表外的取值忽略该次打点，不新建序列。`agent/metrics/families.go:665`
- 节点维度取进程内单值，基数固定为 1。`agent/metrics/registry.go:65`
- 控制平面的任务标识只做内存 map 键，不进标签。`controller/internal/metrics/metrics.go:103`
- 禁止出现的标签名：Pod 名、任务名、节点名、预热任务名等身份标识。`controller/internal/metrics/metric_inventory_test.go:81`
- 禁止出现的标签名片段：`pod_name`、`task_name`、`node_name`、`uid`、`annotation`、`timestamp`、`created_at`、`started_at`、`last_report`。`controller/internal/metrics/metric_inventory_test.go:68`
- 抓取侧做兜底：`pod`、`pod_name`、`task_id`、`request_id` 标签在 relabel 阶段被丢弃。`controller/deploy/observability/prometheus/configmap.yaml:88`

## 控制平面指标族

控制平面十个 family 由 controller-manager 暴露，调度打分一个 family 由 scheduler 暴露，两个进程各持独立注册表，不共享进程级默认注册表。`controller/internal/metrics/metrics.go:135`

| 指标名 | 类型 | 标签 | 取值域 | 代码位置 |
|---|---|---|---|---|
| `traincache_controller_reconcile_total` | counter | `controller`、`result` | `dataset`/`warmup`/`warmup-degraded` × `success`/`error`/`requeue` | `controller/internal/metrics/metrics.go:150` |
| `traincache_controller_reconcile_duration_seconds` | histogram | `controller` | 取值域与调和指标一致，三个控制器 | `controller/internal/metrics/metrics.go:154` |
| `traincache_controller_candidate_nodes` | histogram | `dataset` | 「命名空间/名字」形式的数据集键；桶边界 0、1、2、4、8、16、32、64、128、256 | `controller/internal/metrics/metrics.go:159` |
| `traincache_controller_preheat_rpc_total` | counter | `op`、`result` | `submit`/`update`/`cancel` × `ok`/`permanent`/`unavailable` | `controller/internal/metrics/metrics.go:164` |
| `traincache_controller_gate_tasks` | gauge | `state` | `hold`/`released`/`degraded` | `controller/internal/metrics/metrics.go:168` |
| `traincache_controller_gate_hold_duration_seconds` | histogram | 无标签 | 桶边界 1、5、15、30、60、120、300、600、1800、3600、7200 秒 | `controller/internal/metrics/metrics.go:172` |
| `traincache_controller_agent_poll_total` | counter | `result` | `ok`/`unavailable`/`stale`/`error` | `controller/internal/metrics/metrics.go:177` |
| `traincache_controller_pods_per_node` | histogram | 无标签 | 桶边界 1、2、4、8、16、32、64 | `controller/internal/metrics/metrics.go:181` |
| `traincache_controller_gwaa_unassigned_pods` | gauge | `dataset` | 「命名空间/名字」形式的数据集键 | `controller/internal/metrics/metrics.go:186` |
| `traincache_controller_gwaa_fallback_total` | counter | 无标签 | 无 | `controller/internal/metrics/metrics.go:190` |
| `traincache_scheduler_score_total` | counter | `result` | 九个打分分支取值 | `controller/internal/metrics/metrics.go:194` |

族清单与标签取值域在测试中冻结，族或标签发生变化时同步更新清单。`controller/internal/metrics/metric_inventory_test.go:16`

## Agent 指标族

Agent 注册表在构造时写入 42 个 family，进程采样器初始化后再写入日志丢弃计数一个 family，抓取面上共 43 个。`agent/metrics/registry.go:211`

### 命中率线

| 指标名 | 类型 | 标签 | 代码位置 |
|---|---|---|---|
| `traincache_cache_hits_total` | counter | `dataset`、`result`、`source`、`phase` | `agent/metrics/families.go:245` |
| `traincache_cache_misses_total` | counter | `dataset`、`result`、`phase` | `agent/metrics/families.go:249` |
| `traincache_cache_hit_ratio` | gauge | `dataset`、`phase` | `agent/metrics/families.go:253` |

### 回源线

| 指标名 | 类型 | 标签 | 代码位置 |
|---|---|---|---|
| `traincache_fetch_bytes_total` | counter | `dataset`、`result`、`reason` | `agent/metrics/families.go:257` |
| `traincache_fetch_requests_total` | counter | `dataset`、`result`、`reason` | `agent/metrics/families.go:261` |
| `traincache_fetch_inflight_bytes` | gauge | `dataset` | `agent/metrics/families.go:265` |

### 索引线

| 指标名 | 类型 | 标签 | 代码位置 |
|---|---|---|---|
| `traincache_index_refresh_total` | counter | `dataset`、`result` | `agent/metrics/families.go:269` |
| `traincache_index_refresh_duration_seconds` | histogram | `dataset`、`result` | `agent/metrics/families.go:273` |
| `traincache_index_shards_loaded` | gauge | `dataset` | `agent/metrics/families.go:278` |

### 垃圾回收线

| 指标名 | 类型 | 标签 | 代码位置 |
|---|---|---|---|
| `traincache_gc_sweeps_total` | counter | `dataset`、`result` | `agent/metrics/families.go:282` |
| `traincache_gc_blocks_removed_total` | counter | `dataset`、`result` | `agent/metrics/families.go:286` |
| `traincache_gc_objects_removed_total` | counter | `dataset`、`result` | `agent/metrics/families.go:290` |
| `traincache_index_sweep_skipped_total` | counter | `dataset`、`reason` | `agent/metrics/families.go:738` |
| `traincache_objectstore_conditional_write_supported` | gauge | 无 | `agent/metrics/families.go:742` |

### 磁盘淘汰线

| 指标名 | 类型 | 标签 | 代码位置 |
|---|---|---|---|
| `traincache_evict_blocks_total` | counter | `dataset`、`result` | `agent/metrics/families.go:294` |
| `traincache_evict_protected_skipped_total` | counter | `dataset`、`result` | `agent/metrics/families.go:298` |
| `traincache_cache_capacity_bytes_total` | gauge | `source` | `agent/metrics/families.go:327` |

### 延迟线

| 指标名 | 类型 | 标签 | 代码位置 |
|---|---|---|---|
| `traincache_request_duration_seconds` | histogram | `endpoint`、`result` | `agent/metrics/families.go:302` |
| `traincache_stage_switch_eta_seconds` | histogram | `dataset` | `agent/metrics/registry.go:183` |

### 节点状态线

| 指标名 | 类型 | 标签 | 代码位置 |
|---|---|---|---|
| `traincache_agent_up` | gauge | `node` | `agent/metrics/families.go:307` |
| `traincache_agent_degraded` | gauge | `node` | `agent/metrics/families.go:311` |
| `traincache_rescan_progress` | gauge | 无 | `agent/metrics/families.go:315` |
| `traincache_quarantined_blocks` | gauge | `dataset` | `agent/metrics/families.go:319` |
| `traincache_disk_usage_ratio` | gauge | `dataset` | `agent/metrics/families.go:323` |

### 预取线

| 指标名 | 类型 | 标签 | 代码位置 |
|---|---|---|---|
| `traincache_prefetch_queue_depth` | gauge | `priority` | `agent/metrics/registry.go:175` |
| `traincache_prefetch_cursor` | gauge | 无 | `agent/metrics/registry.go:179` |
| `traincache_prefetch_task_duration_seconds` | histogram | `dataset`、`priority` | `agent/metrics/families.go:721` |
| `traincache_prefetch_lead_blocks` | gauge | `dataset` | `agent/metrics/families.go:726` |
| `traincache_prefetch_hit_ratio` | gauge | `dataset` | `agent/metrics/families.go:704` |
| `traincache_repair_queue_depth` | gauge | `dataset` | `agent/metrics/families.go:717` |

### 钩子与证据线

| 指标名 | 类型 | 标签 | 代码位置 |
|---|---|---|---|
| `traincache_hook_read_miss_total` | counter | `reason` | `agent/metrics/families.go:700` |
| `traincache_hook_format_errors_total` | counter | `reason` | `agent/metrics/registry.go:169` |
| `traincache_read_stall_seconds` | histogram | `dataset`、`phase`、`cause` | `agent/metrics/families.go:708` |
| `traincache_fetch_singleflight_merged_total` | counter | `dataset` | `agent/metrics/families.go:713` |
| `traincache_consumption_advance_total` | counter | `dataset`、`source` | `agent/metrics/families.go:730` |
| `traincache_fetch_bandwidth_limit_bytes` | gauge | `dataset` | `agent/metrics/families.go:734` |

### 订单通道线

| 指标名 | 类型 | 标签 | 代码位置 |
|---|---|---|---|
| `traincache_agent_ordersources` | gauge | `node`、`state` | `agent/metrics/registry.go:220` |
| `traincache_agent_ordersource_ended_total` | counter | `node`、`reason` | `agent/metrics/registry.go:224` |
| `traincache_orders_dropped_total` | counter | `reason` | `agent/metrics/registry.go:228` |
| `traincache_ordersource_format_errors_total` | counter | `reason` | `agent/metrics/registry.go:165` |

### 网关线

| 指标名 | 类型 | 标签 | 代码位置 |
|---|---|---|---|
| `traincache_source_mode` | gauge | 无，取值 0 直连、1 网关 | `agent/metrics/families.go:777` |
| `traincache_gateway_fallback_total` | counter | `reason` | `agent/metrics/families.go:781` |

### 直方图分位

| 指标名 | 桶边界 | 代码位置 |
|---|---|---|
| `traincache_request_duration_seconds`、`traincache_index_refresh_duration_seconds` | 0.01、0.05、0.1、0.5、1、5、10、30 秒 | `agent/metrics/families.go:234` |
| `traincache_read_stall_seconds` | 0.1、0.25、0.5、1、2、5、10、30、60 秒 | `agent/metrics/families.go:151` |
| `traincache_prefetch_task_duration_seconds` | 0.1、0.5、1、2、5、10、30、60、120 秒 | `agent/metrics/families.go:152` |
| `traincache_stage_switch_eta_seconds` | Prometheus 默认桶 | `agent/metrics/registry.go:186` |

## 跨模块共用指标

| 指标名 | 注册方 | 说明 |
|---|---|---|
| `traincache_log_dropped_total` | Agent 注册表与控制平面注册表 | 日志采样、去重与令牌桶丢弃的条数，标签为 `component` 与 `level`；进程采样器初始化后才写入注册表 `agent/metrics/registry.go:211`、`controller/internal/metrics/metrics.go:203` |

网关口径的两个 family 由 Agent 注册表持有并由 Agent 进程打点，网关降级与源模式因此从 Agent 的 `/metrics` 暴露。`agent/svc/assemble.go:132`

## 指标暴露路径与抓取

| 进程 | 暴露路径 | 监听地址配置 | 默认值 | 代码位置 |
|---|---|---|---|---|
| agentd | 指标监听地址上的 exposition 根路径 | `TRAINCACHE_METRICS_ADDR` | `:9411` | `agent/cmd/agentd/main.go:74` |
| controller-manager | `/metrics/traincache` | `CONTROLLER_METRICS_ADDR` | `:9412` | `controller/cmd/controller-manager/main.go:40` |
| scheduler | `/metrics/traincache` | `CONTROLLER_METRICS_ADDR` | `:9412` | `controller/cmd/scheduler/main.go:37` |
| webhook | controller-runtime 内置 `/metrics` | `CONTROLLER_METRICS_ADDR` | `:9412` | `controller/cmd/webhook/main.go:129` |

控制平面项目注册表放在 `/metrics/traincache`，与 controller-runtime 的内置路径并存。`controller/cmd/controller-manager/main.go:194` webhook 没有项目注册表，只提供内置路径。

Prometheus 抓取配置：

| 项目 | 取值 | 代码位置 |
|---|---|---|
| 抓取间隔 | 15 秒 | `controller/deploy/observability/prometheus/configmap.yaml:36` |
| 评估间隔 | 30 秒 | `controller/deploy/observability/prometheus/configmap.yaml:37` |
| 发现范围 | `traincache` 与 `kube-system` 两个命名空间的 Pod | `controller/deploy/observability/prometheus/configmap.yaml:46` |
| 第一个抓取作业 | `traincache-components`，抓四个组件的 `metrics` 容器端口 | `controller/deploy/observability/prometheus/configmap.yaml:42` |
| 第二个抓取作业 | `traincache-custom-metrics`，抓项目注册表路径 `/metrics/traincache` | `controller/deploy/observability/prometheus/configmap.yaml:105` |

两个作业的目标标签固定为 `component`、`namespace`、`node` 与 `instance`，`instance` 取节点名。调度器的通用 `/metrics` 路径由 kube-scheduler 占用返回 404，抓取配置把调度器的路径改写到项目路径后整体丢弃该组件的序列。`controller/deploy/observability/prometheus/configmap.yaml:74`

Grafana 的看板有三个：`TrainCache 控制平面`、`TrainCache Agent`、`TrainCache DataLoader`，数据源是 Prometheus 与 Loki。`controller/deploy/observability/grafana/dashboards-configmap.yaml:344`

## 告警规则

告警规则由独立的 ConfigMap 提供，挂载到 Prometheus 的规则目录。`controller/deploy/observability/prometheus/rules-configmap.yaml:21`

| 告警名 | 表达式要点 | 持续 | 级别 | 代码位置 |
|---|---|---|---|---|
| `TraincacheGateHoldStuck` | `traincache_controller_gate_tasks{state="hold"}` 求和大于 0 | 30 分钟 | warning | `controller/deploy/observability/prometheus/rules-configmap.yaml:26` |
| `TraincacheAgentUnreachable` | `traincache_agent_up` 按节点求最大为 0，或抓取目标 down | 2 分钟 | critical | `controller/deploy/observability/prometheus/rules-configmap.yaml:40` |
| `TraincacheReadStallHigh` | `traincache_read_stall_seconds_bucket` 的 p95 大于 2 秒 | 10 分钟 | warning | `controller/deploy/observability/prometheus/rules-configmap.yaml:57` |
| `TraincacheDiskUsageHigh` | `traincache_disk_usage_ratio` 按节点与数据集求最大大于 0.9 | 5 分钟 | critical | `controller/deploy/observability/prometheus/rules-configmap.yaml:72` |
| `TraincacheLogDropped` | `traincache_log_dropped_total` 的 WARN 与 ERROR 级别速率大于每秒 5 条，或该 family 10 分钟无样本 | 5 分钟 | warning | `controller/deploy/observability/prometheus/rules-configmap.yaml:86` |

告警阈值只从指标取。请求号、Pod 名、任务号与路径不进指标标签，因此无法作为告警维度。`controller/deploy/observability/prometheus/configmap.yaml:22`

## 实现落点

| 能力 | 文件 | 关键位置 |
|---|---|---|
| 控制平面注册表与打点方法 | `controller/internal/metrics/metrics.go` | `controller/internal/metrics/metrics.go:146` |
| 控制平面标签枚举 | `controller/internal/metrics/metrics.go` | `controller/internal/metrics/metrics.go:31` |
| 控制平面族清单与取值域冻结 | `controller/internal/metrics/metric_inventory_test.go` | `controller/internal/metrics/metric_inventory_test.go:16` |
| Agent 注册表与数据集归并 | `agent/metrics/registry.go` | `agent/metrics/registry.go:156` |
| Agent 族名与词表 | `agent/metrics/families.go` | `agent/metrics/families.go:21` |
| 日志丢弃计数采集器 | `agent/metrics/logging.go`、`controller/internal/metrics/logging.go` | `agent/metrics/logging.go:32` |
| Prometheus 抓取配置 | `controller/deploy/observability/prometheus/configmap.yaml` | `controller/deploy/observability/prometheus/configmap.yaml:34` |
| 告警规则 | `controller/deploy/observability/prometheus/rules-configmap.yaml` | `controller/deploy/observability/prometheus/rules-configmap.yaml:21` |
| Grafana 看板 | `controller/deploy/observability/grafana/dashboards-configmap.yaml` | `controller/deploy/observability/grafana/dashboards-configmap.yaml:344` |
| 观测栈入口 | `controller/deploy/observability/kustomization.yaml` | `controller/deploy/observability/kustomization.yaml:11` |

## 指标使用方式

排查顺序是先看指标判断范围，再看日志定位到具体对象。

| 现象 | 先看的指标 | 再看的日志 |
|---|---|---|
| 门控不放行 | `traincache_controller_gate_tasks{state="hold"}` 与 `traincache_controller_gate_hold_duration_seconds` | 门控判定行的 `state`、`reason`、`rates`、`required`、`gap`、`slope` |
| Agent 不可达 | `traincache_agent_up`、`traincache_controller_preheat_rpc_total{result="unavailable"}` | 预热 RPC 失败行的 `node`、`err`、`err_class` |
| 训练侧读等待偏长 | `traincache_read_stall_seconds{phase,cause}`、`traincache_prefetch_lead_blocks`、`traincache_fetch_inflight_bytes` | 读停顿分位汇总行的 `p99_ms` 与 `stall_ms` |
| 落点偏离 | `traincache_scheduler_score_total{result}`、`traincache_controller_gwaa_unassigned_pods` | 落点偏离行的 `pod`、`node`、`actual_node` |
| 磁盘压力 | `traincache_disk_usage_ratio`、`traincache_evict_blocks_total`、`traincache_cache_capacity_bytes_total` | 淘汰轮结束行的 `result`、`evicted`、`usage_ratio` |
| 日志量异常 | `traincache_log_dropped_total{component,level}` | 采集链路的写入速率 |

查询方式：Prometheus 数据源按指标名与标签过滤，`traincache_read_stall_seconds` 这类直方图用 `histogram_quantile` 取分位；Loki 数据源按 `namespace`、`component`、`node` 与 `level` 过滤定位到具体 Pod 的日志。

告警阈值的调整方式：修改 `controller/deploy/observability/prometheus/rules-configmap.yaml` 里的表达式与持续时长，再重新应用该 ConfigMap。
