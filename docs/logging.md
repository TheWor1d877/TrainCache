# 日志

日志侧的全部约定：字段契约、级别、采样与限流、错误归因、跨进程关联、脱敏红线、采集链路的标签与保留期、运行期运维入口。指标侧的命名、标签与告警在 `docs/metrics.md`。

## 职责边界

- 覆盖面：控制平面三个进程（controller-manager、scheduler、webhook）、Agent（agentd）、数据面两个进程（gateway、checkpointd）与训练侧 DataLoader 适配器写出的结构化日志。
- 落点：Go 进程写 stderr 的单行 JSON，DataLoader 侧写 stdout 的单行 JSON。容器运行时负责轮转，进程不写宿主机日志文件。
- 不覆盖：指标族的命名与标签（`docs/metrics.md`）、Kubernetes Event 的语义、审计通道。
- 变更规则：字段新增允许取空值；字段删除或含义变更需要新旧双写一个小版本。schema 版本号只增不改。

## 公共字段契约

跨进程通用的字段清单：业务字段（`chunk`、`path`、`stage_id`、`fp` 等高基数维度）在各模块内部自行定义。

| 字段 | 类型 | 出现层 | 取值或约束 | 代码位置 |
|---|---|---|---|---|
| `time` | string | 全部 | JSON handler 输出的时间戳 | `controller/internal/logging/logging.go:54` |
| `level` | string | 全部 | `DEBUG`、`INFO`、`WARN`、`ERROR` | `core/logging/level.go:29` |
| `msg` | string | 全部 | 人读文本，CI 断言按它查找 | `core/logging/handler.go:29` |
| `log_schema_version` | int | 全部 | 固定为 1，只增不改 | `controller/internal/logging/logging.go:24` |
| `component` | string | 全部 | 组件枚举，取值见「组件标识」 | `controller/internal/logging/logging.go:59` |
| `version` | string | 全部 | 构建版本，启动时写入一次 | `controller/internal/logging/logging.go:60` |
| `job` | string | checkpointd | owner Job 名，准入注入；裸 Pod 为空串 | `checkpoint/internal/logging/logging.go:48` |
| `sampled` | bool | 全部 | 该行经过概率采样时为 true | `core/logging/sampling.go:281` |
| `sample_rate` | float | 全部 | 该级别的采样率 | `core/logging/sampling.go:281` |
| `suppressed` | int64 | 全部 | 上一去重窗口内被压掉的同键条数 | `core/logging/sampling.go:422` |
| `aggregate` | bool | 网关汇总行 | 为 true 时该行不进去重窗口 | `gateway/internal/obs/obs.go:174` |
| `err` | string | 全部 | 错误原文，写出前过脱敏 | `core/logging/handler.go:61` |
| `err_class` | string | 全部 | 错误归因枚举，取值见「错误归因」 | `core/logging/errclass.go:13` |
| `request_id` | string | 控制平面、Agent | 格式为「准入 UID/代际/纳秒时间戳」 | `controller/internal/webhook/pod_mutator.go:46` |
| `warmup_task` | string | 控制平面、DataLoader | 格式为「命名空间/名字」 | `agent/hooklib/traincache_hook/context.py:31` |
| `task_id` | string | Agent、DataLoader、checkpointd | 预取任务 ID | `checkpoint/internal/obs/obs.go:13` |
| `pod` | string | 控制平面、DataLoader | 格式为「命名空间/名字」 | `agent/hooklib/traincache_hook/context.py:32` |
| `pod_index` | int | 控制平面、DataLoader | 与预热任务绑定的 Pod 序号 | `agent/hooklib/traincache_hook/context.py:33` |
| `node` | string | 全部 | 节点名 | `agent/cmd/agentd/main.go:117` |
| `namespace` | string | 控制平面 | 命名空间 | `controller/internal/webhook/pod_mutator.go:46` |
| `dataset` | string | 全部 | 已按白名单归并，白名单外写 `other` | `agent/metrics/registry.go:245` |
| `generation` | uint64 | 控制平面、Agent | 预取代际，用于识别陈旧请求 | `controller/internal/controller/warmup/controller.go:162` |
| `seq` | uint64 | 控制平面、Agent | 就绪位图序号 | `agent/svc/follow.go:101` |
| `snapshot` | string | 控制平面、Agent | 快照 ID，不写完整对象路径 | `agent/svc/follow.go:101` |
| `rpc` | string | 控制平面、Agent | RPC 方法名 | `controller/internal/controller/warmup/place.go:273` |
| `result` | string | 全部 | 结果取值，按模块区分，见「结果字段取值」 | `agent/svc/follow.go:101` |
| `reason`、`state`、`phase`、`priority` | string | 全部 | 各模块冻结的枚举取值 | `agent/metrics/families.go:122`、`agent/metrics/registry.go:45` |
| `duration_ms` | int64 | 全部 | 只在操作结束时出现 | `agent/logagg/agg.go:335` |

字段命名约定：固定小写 snake_case；环境变量名与日志字段名分开，`TRAINCACHE_TASK` 落到日志字段时写 `warmup_task`。

高基数字段（`path`、`chunk`、`fp`、`pod_uid`）的分布：逐条明细日志与异常定位日志带这些字段，周期汇总行只写聚合值。异常路径的 Warn 日志带 `path` 与 `chunk`，用于定位坏块。`agent/svc/backfill.go:147`

## 日志级别

| 级别 | 含义 | 典型内容 | 代码位置 |
|---|---|---|---|
| `DEBUG` | 明细，默认关闭 | 逐块下载与校验、Pod 评分明细、每 batch 延迟 | `core/logging/sampling.go:242` |
| `INFO` | 状态迁移、决策结果、周期汇总 | 调和起止、门控判定、任务完成、60 秒汇总 | `core/logging/sampling.go:244` |
| `WARN` | 可恢复的异常、重试、跳过、降级 | Agent 不可达、快照刷新失败、分配未收敛 | `core/logging/sampling.go:246` |
| `ERROR` | 需要人介入 | 永久拒绝、状态写失败、采集链路自身失败 | `core/logging/sampling.go:247` |

级别取值的解析规则：大小写不敏感，前后空白忽略；解析不成功时 `ParseLevel` 返回 `info` 与 false，由调用方决定如何处理，各进程的处理方式见「进程启动配置键」。`core/logging/level.go:29`

## 结果字段取值

`result` 字段没有全仓统一的取值集合，各模块按自己的词汇表写入：

| 出现位置 | 取值 | 代码位置 |
|---|---|---|
| Agent 快照与索引跟随 | `success`、`error` | `agent/svc/follow.go:101` |
| Agent 淘汰轮 | `normal`、`danger`，取触发线 | `agent/evictor/evictor.go:252` |
| checkpointd 保存与恢复 | `ok`、`skipped` | `checkpoint/internal/sidecar/save.go:222` |

## 错误归因

`err` 给人读，`err_class` 给聚合与告警，两者成对出现。记录带了 `err` 而没有 `err_class` 时，采样处理器按错误值补一条分类；字符串形式的 `err` 没有类型信息，按 `io` 兜底。`core/logging/sampling.go:273`

| 取值 | 含义 | 代码位置 |
|---|---|---|
| `invalid_spec` | 输入规格或帧格式不合法 | `core/logging/errclass.go:14` |
| `not_found` | 任务、块或对象不存在 | `core/logging/errclass.go:15` |
| `unavailable` | 依赖不可达或上下文被取消 | `core/logging/errclass.go:16` |
| `permanent` | 协议拒绝，重试无意义 | `core/logging/errclass.go:17` |
| `corrupt` | 读到损坏的数据 | `core/logging/errclass.go:18` |
| `io` | 本地与网络 I/O 失败，通用兜底 | `core/logging/errclass.go:19` |
| `timeout` | 超过截止时间 | `core/logging/errclass.go:20` |

分类分两层：各层特有的错误先在所属包里映射，再回退到核心库的通用分类。通用分类只认超时与取消，其余一律归为 `io`。`core/logging/errclass.go:26`

- Agent 侧：读坏块归 `corrupt`，块或对象不存在归 `not_found`，其余回退通用分类。`agent/svc/errclass.go:19`
- 控制平面侧：Agent RPC 超时归 `timeout`，Agent 不可达归 `unavailable`，任务不存在归 `not_found`，协议拒绝归 `permanent`，其余回退通用分类。`controller/internal/agentclient/errclass.go:19`
- checkpointd 侧：准入规格不合法直接写 `invalid_spec`，其余走通用分类。`checkpoint/internal/obs/obs.go:56`

## 组件标识

`component` 取值编译期固定：

| 取值 | 进程 | 代码位置 |
|---|---|---|
| `controller-manager` | 控制平面调和进程 | `controller/cmd/controller-manager/main.go:36` |
| `scheduler` | 调度器进程 | `controller/cmd/scheduler/main.go:33` |
| `webhook` | 准入进程 | `controller/cmd/webhook/main.go:31` |
| `agentd` | Agent 守护进程 | `agent/cmd/agentd/main.go:47` |
| `gateway` | 合并回源网关 | `gateway/cmd/gatewayd/main.go:43` |
| `checkpointd` | checkpoint 异步 sidecar | `checkpoint/cmd/checkpointd/main.go:45` |
| `dataloader` | 训练侧 DataLoader 适配器 | `agent/hooklib/traincache_hook/logs.py:15` |

## 请求标识与跨进程主键

跨进程主键是 `task_id`、`node` 与 `generation` 三者，不引入分布式追踪标识。给定一个 Pod，用 `warmup_task` 加 `pod_index` 就能拉出控制平面、Agent、DataLoader 三段的日志。

`request_id` 的格式是「准入 UID/代际/纳秒时间戳」。准入侧用 admission UID、代际 0 与纳秒时间。`controller/internal/webhook/pod_mutator.go:46` 调和侧用任务 UID、代际与纳秒时间。`controller/internal/controller/warmup/controller.go:162`

传播走 gRPC metadata 三个键，键名是运维契约，只能增加不能修改：

| metadata 键 | 载荷 | 代码位置 |
|---|---|---|
| `x-traincache-request-id` | 请求号 | `core/logging/metadata.go:8` |
| `x-traincache-task` | 任务号 | `core/logging/metadata.go:9` |
| `x-traincache-generation` | 代际 | `core/logging/metadata.go:10` |

链路：控制平面客户端从上下文取出请求身份并写入 metadata。`controller/internal/agentclient/client.go:158` Agent 拦截器解析 metadata 并写回上下文。`agent/internal/grpcmeta/interceptor.go:22` 上下文的写入函数在空字段时保留已有值，便于分层补充。`core/logging/metadata.go:25`

## 采样与限流

三级过滤依次生效：概率采样、去重窗口、令牌桶。顺序固定，采样判断发生在读取 `path`、`chunk` 等明细字段之前。`core/logging/sampling.go:162`

| 机制 | 参数 | 取值 | 代码位置 |
|---|---|---|---|
| 令牌桶（控制平面） | 速率与突发 | 每秒 100 行，突发 200 行 | `core/logging/sampling.go:18` |
| 令牌桶（Agent 与数据面） | 速率与突发 | 每秒 200 行，突发 400 行 | `core/logging/sampling.go:20` |
| Info 采样率 | 环境变量 | 默认 1.0，取值范围 0 到 1 | `core/logging/sampling.go:33` |
| Debug 采样率 | 环境变量 | 默认 0.01，取值范围 0 到 1 | `core/logging/sampling.go:34` |

Warn 与 Error 不采样、不去重、不消耗令牌。`core/logging/sampling.go:165` 采样率在进程启动时读入，修改配置需要重启进程。

采样率读入规则：空值、非数字、NaN 与超出 0 到 1 的取值都退回默认值。`core/logging/sampling.go:441`

被丢弃的条数按组件与级别累计，暴露为指标 `traincache_log_dropped_total`。`agent/metrics/logging.go:12`

## 去重窗口

| 项目 | 取值 | 代码位置 |
|---|---|---|
| 窗口长度 | 60 秒 | `core/logging/sampling.go:24` |
| 去重键维度 | `component`、消息、`node`、`task_id`、`reason` | `core/logging/sampling.go:379` |
| 清理阈值 | 去重表键数达到 4096 时清理过期键 | `core/logging/sampling.go:26` |

窗口内重复的记录不写出，窗口到期后的首条写出并带上 `suppressed` 计数。`core/logging/sampling.go:328`

带 `aggregate` 标记的记录不进去重窗口，每个窗口都是一条新记录。取值可以是布尔 true 或字符串 `"true"`。`core/logging/sampling.go:197` 网关的 60 秒汇总行带这个标记。`gateway/internal/obs/obs.go:174`

## 汇总行

高频路径先聚合再落盘。Agent 侧的逐块下载与校验、缓存命中与未命中由汇总器按 60 秒窗口输出，行数与字节数与耗时分位同行给出。`agent/logagg/agg.go:25`

| 汇总类型 | 消息 | 分组维度 | 代码位置 |
|---|---|---|---|
| 下载与校验汇总 | `prefetch: 下载汇总` | `task_id`、`dataset`、`reason` | `agent/logagg/agg.go:327` |
| 缓存命中汇总 | `cache: 命中汇总` | `dataset`、`reason`、`phase`、`source` | `agent/logagg/agg.go:362` |
| 网关请求汇总 | `gateway: 60s 汇总` | 窗口 | `gateway/internal/obs/obs.go:16` |

下载汇总行的 `chunk` 字段的值是窗口内的块数，与逐块日志里的块号不是同一含义。`agent/logagg/agg.go:330`

## 动态级别端点

端点路径固定为 `/debug/loglevel`，由核心库的进程级级别变量承载。`core/logging/level.go:16`

| 方法 | 行为 | 响应 |
|---|---|---|
| `GET` | 返回当前级别 | 200 与 `{"level":"<当前级别>"}` |
| `PUT` | 请求体 `{"level":"debug"}`，合法值生效 | 200 与当前级别；非法值 400 且不改动 |
| 其他 | 方法不允许 | 405 并带 `Allow: GET, PUT` |

请求体按 1 KiB 截断解析。`core/logging/level.go:72` 每次成功修改写一条 `log level changed` 的 Info 审计日志，字段固定为 `component`、`old`、`new`、`remote_addr`。`core/logging/level.go:83`

监听地址只允许回环，显式写空字符串时关闭端点；监听失败只写一条 Error，不影响业务功能。`core/logging/level.go:113` 进程退出时优雅关闭，最多等 3 秒。`core/logging/level.go:135`

## 进程启动配置键

| 配置项 | 环境变量 | 默认值 | 作用 |
|---|---|---|---|
| 控制平面日志级别 | `CONTROLLER_LOG_LEVEL` | `info` | controller-manager、scheduler、webhook 的初始级别；取值必须在 debug、info、warn、error 之内，非法值启动报错 `controller/internal/config/config.go:214` |
| Agent 日志级别 | `TRAINCACHE_LOG_LEVEL` | `info` | agentd 的初始级别；未知值退化为 info `agent/cmd/agentd/main.go:35` |
| 网关日志级别 | `TRAINCACHE_LOG_LEVEL` | `info` | gatewayd 的初始级别；未知值退化为 info `gateway/internal/config/config.go:60` |
| checkpointd 日志级别 | `TRAINCACHE_CHECKPOINT_LOG_LEVEL` | `info` | checkpointd 的初始级别；非法值启动报错 `checkpoint/internal/config/config.go:37` |
| 控制平面级别端点地址 | `CONTROLLER_DEBUG_ADDR` | `127.0.0.1:6060` | `/debug/loglevel` 监听地址，只允许回环；空字符串关闭 `controller/internal/config/config.go:52` |
| Agent 级别端点地址 | `TRAINCACHE_DEBUG_ADDR` | `127.0.0.1:6060` | 只允许回环；空字符串关闭 `agent/svc/config.go:68` |
| 网关级别端点地址 | 代码常量，不读环境变量 | `127.0.0.1:6060` | 网关的 `/debug/loglevel` 监听地址 `gateway/cmd/gatewayd/main.go:30` |
| Info 采样率 | `TRAINCACHE_LOG_SAMPLE_RATE` | `1.0` | 进程内 Info 级采样率 `core/logging/sampling.go:31` |
| Debug 采样率 | `TRAINCACHE_LOG_DEBUG_SAMPLE_RATE` | `0.01` | 进程内 Debug 级采样率 `core/logging/sampling.go:32` |

令牌桶速率、突发额度、去重窗口长度、汇总窗口长度都是固定值，不开放配置。

## 脱敏红线

以下内容不出现在任何日志里：Secret 内容；凭据名对应的值；带对象存储签名参数的 URL；训练样本内容与文件正文；Info 级的完整对象存储路径。

脱敏在 handler 层统一完成，业务调用点不逐个调用脱敏函数。`core/logging/handler.go:13` 消息、字符串值、error 值、分组属性与通过 `With` 注入的属性都在写出前过一遍；属性名命中敏感键时整个值被替换。`core/logging/handler.go:50`

敏感键按小写比较，命中后取值整体替换为 `***`，键名保留：

| 敏感键 | 代码位置 |
|---|---|
| `accesskey`、`access_key` | `core/logging/redact.go:17` |
| `secretkey`、`secret_key` | `core/logging/redact.go:19` |
| `token` | `core/logging/redact.go:21` |
| `authorization` | `core/logging/redact.go:22` |
| `password` | `core/logging/redact.go:23` |
| `secret` | `core/logging/redact.go:24` |
| `credential` | `core/logging/redact.go:25` |
| `signature` | `core/logging/redact.go:26` |
| `expires` | `core/logging/redact.go:27` |
| `x-amz-signature` | `core/logging/redact.go:28` |
| `x-amz-credential` | `core/logging/redact.go:29` |
| `x-amz-security-token` | `core/logging/redact.go:30` |

URL 形态的值去掉用户信息与片段，敏感查询参数的值替换为 `***`，其余参数保持原顺序与原文；解析失败返回 `***`。`core/logging/redact.go:53` 文本里嵌的 URL 截断到空白、引号或尖括号边界后单独脱敏。`core/logging/handler.go:84`

## DataLoader 上下文契约

训练侧由轻量钩子适配器接入，不替换 PyTorch DataLoader。适配器只读环境变量，缺失时不报错也不猜值，日志照常输出。

| 环境变量 | 日志字段 | 取值 | 代码位置 |
|---|---|---|---|
| `TRAINCACHE_TASK` | `warmup_task` | 「命名空间/名字」 | `agent/hooklib/traincache_hook/context.py:14` |
| `TRAINCACHE_POD` | `pod` | 「命名空间/名字」 | `agent/hooklib/traincache_hook/context.py:15` |
| `TRAINCACHE_POD_INDEX` | `pod_index` | 整数，解析失败按 0 | `agent/hooklib/traincache_hook/context.py:16` |
| `TRAINCACHE_DATASET` | `dataset` | 「命名空间/名字」 | `agent/hooklib/traincache_hook/context.py:17` |
| `TRAINCACHE_HOOK_SOCK` | `hook_sock` | 默认 `/run/traincache/agent.sock` | `agent/hooklib/traincache_hook/context.py:20` |
| `TRAINCACHE_GENERATION_AT_START` | `generation_at_start` | 启动时刻的代际 | `agent/hooklib/traincache_hook/context.py:19` |

`TRAINCACHE_TASK`、`TRAINCACHE_DATASET` 与 `TRAINCACHE_POD_INDEX` 有一项缺失时写 `context_missing=true`，降级为只有本地日志，不影响训练。`agent/hooklib/traincache_hook/context.py:50` `pod` 缺失时回退到 kubelet 写入的 `HOSTNAME`，两者都取不到时用主机名，不回退到 IP。`agent/hooklib/traincache_hook/context.py:76`

DataLoader 侧的日志写 stdout，级别取值与 Go 进程一致，`log_schema_version` 固定为 1。`agent/hooklib/traincache_hook/logs.py:14`

## Loki 标签集合与保留期

采集器是 fluent-bit，读取容器日志文件并转发 Loki。正文保留为 JSON，标签集合固定六个且取值非空：

| 标签 | 来源 | 代码位置 |
|---|---|---|
| `cluster` | 采集器按集群常量补齐 | `controller/deploy/observability/fluent-bit/configmap.yaml:94` |
| `namespace` | Kubernetes 元数据 | `controller/deploy/observability/fluent-bit/configmap.yaml:101` |
| `component` | 日志正文的 `component` 字段 | `controller/deploy/observability/fluent-bit/configmap.yaml:101` |
| `level` | 日志正文的 `level` 字段 | `controller/deploy/observability/fluent-bit/configmap.yaml:101` |
| `node` | Kubernetes 元数据的宿主机名 | `controller/deploy/observability/fluent-bit/configmap.yaml:101` |
| `stream` | kubernetes 过滤写入的标准流标记 | `controller/deploy/observability/fluent-bit/configmap.yaml:101` |

`request_id`、`pod`、`task_id`、`path` 这类高基数字段只放在 JSON 正文里，不进标签。对象存储的 `service_name` 自动发现关闭，标签总集保持六个。`controller/deploy/observability/loki/configmap.yaml:48`

| 保留项 | 取值 | 代码位置 |
|---|---|---|
| 默认保留期 | 720 小时 | `controller/deploy/observability/loki/configmap.yaml:47` |
| DEBUG 流保留期 | 168 小时 | `controller/deploy/observability/loki/configmap.yaml:51` |
| 压缩间隔 | 10 分钟 | `controller/deploy/observability/loki/configmap.yaml:57` |

## 实现落点

| 能力 | 文件 | 关键位置 |
|---|---|---|
| 敏感键判定与文本脱敏 | `core/logging/redact.go` | `core/logging/redact.go:16`、`core/logging/redact.go:34` |
| 写出前统一脱敏的 handler | `core/logging/handler.go` | `core/logging/handler.go:13` |
| 采样、去重与令牌桶 | `core/logging/sampling.go` | `core/logging/sampling.go:162`、`core/logging/sampling.go:328`、`core/logging/sampling.go:361` |
| 错误归因枚举与通用分类 | `core/logging/errclass.go` | `core/logging/errclass.go:13`、`core/logging/errclass.go:26` |
| 进程级级别与动态端点 | `core/logging/level.go` | `core/logging/level.go:16`、`core/logging/level.go:56`、`core/logging/level.go:113` |
| 请求身份读写 | `core/logging/metadata.go` | `core/logging/metadata.go:7`、`core/logging/metadata.go:25` |
| 控制平面 logger 装配 | `controller/internal/logging/logging.go` | `controller/internal/logging/logging.go:42` |
| Agent logger 装配 | `agent/internal/logging/logging.go` | `agent/internal/logging/logging.go:41` |
| 网关 logger 装配 | `gateway/internal/logging/logging.go` | `gateway/internal/logging/logging.go:27` |
| checkpointd logger 装配 | `checkpoint/internal/logging/logging.go` | `checkpoint/internal/logging/logging.go:31` |
| Agent 汇总器 | `agent/logagg/agg.go` | `agent/logagg/agg.go:98` |
| 网关汇总器 | `gateway/internal/obs/obs.go` | `gateway/internal/obs/obs.go:55` |
| checkpointd 字段名与状态取值 | `checkpoint/internal/obs/obs.go` | `checkpoint/internal/obs/obs.go:12`、`checkpoint/internal/obs/obs.go:30` |
| DataLoader 上下文 | `agent/hooklib/traincache_hook/context.py` | `agent/hooklib/traincache_hook/context.py:14` |
| DataLoader 日志 | `agent/hooklib/traincache_hook/logs.py` | `agent/hooklib/traincache_hook/logs.py:18` |
| 采集链路 | `controller/deploy/observability/fluent-bit/configmap.yaml` | `controller/deploy/observability/fluent-bit/configmap.yaml:101` |
| 中心存储与保留期 | `controller/deploy/observability/loki/configmap.yaml` | `controller/deploy/observability/loki/configmap.yaml:46` |

## 排障 runbook

五种常见现象的排查顺序是先日志、再指标与事件、最后 Agent 与下游。

### 门控不放行

先看 `gate evaluated` 日志的 `state`、`reason`、`rates`、`required`、`gap`、`slope`，再看 `traincache_controller_gate_tasks{state="hold"}` 与 `traincache_controller_gate_hold_duration_seconds`，以及 `GateReleased` 与 `GateDegraded` 两个 Event，最后看 `GetPreheatStatus` 返回的 `generation`、`seq`、`ready_bitmap` 与 `traincache_controller_preheat_rpc_total`。

判定：`rates` 没到 `required` 是预取未就绪；出现 `gate removal failed` 或 `gate removal incomplete` 是 Pod 打补丁失败；长时间停在 hold 是 Agent 进度问题。

### Agent 不可达

先看 `agent submit failed` 与 `agent update failed` 日志的 `node`、`err`、`err_class`，再看 `traincache_controller_preheat_rpc_total{result="unavailable"}` 与 `traincache_agent_up`，最后看 Agent Pod 的启动与监听日志、节点网络与守护集状态。

判定：`err_class` 是 `permanent` 是请求或代际问题；是 `unavailable` 是网络、Pod 未就绪或 gRPC 端口不通。

### DataLoader 慢

先看 DataLoader 每 60 秒分位日志的 `p99_ms` 与 `stall_ms`，再看 `traincache_read_stall_seconds{phase,cause}`、`traincache_hook_read_miss_total` 与 `traincache_prefetch_lead_blocks`，最后看 `traincache_fetch_requests_total{result,reason}`、`traincache_fetch_inflight_bytes` 与 `traincache_disk_usage_ratio`。

判定：`cause=prefetch_lag` 是预取不够快，`origin_slow` 指向对象存储，`local_slow` 指向本地盘与 CPU；`traincache_prefetch_lead_blocks` 为负说明消费跑在预取前面。

### 落点偏离

先看 `node deviation detected` 日志的 `pod`、`node`、`actual_node` 与 scheduler 的 Debug 打分，再看 `NodeDeviation` Event 与 `traincache_scheduler_score_total{result}`，最后看 Pod 分数注解的条目数与有效期，以及 Pod 实际被调度到的节点。

判定：分数缺失或过期是注解写入或有效期问题；分数正常但落点不同，是调度器其他插件或资源约束。

### 日志量异常与磁盘压力

先看采集器的丢弃计数与 `traincache_log_dropped_total`、Debug 开关记录，再看节点磁盘利用率与 Loki 写入速率，最后看最近是否打开过 Debug 或改过采样率。

处理顺序是先降级别与采样率，再看是否有循环重试在刷日志。

## 日志使用方式

采集链路：

```text
Go 进程 stderr / DataLoader stdout
  → 容器日志文件
  → fluent-bit（tail 输入、kubernetes 元数据过滤、JSON 解析、cluster 常量补齐）
  → Loki
  → Grafana 的 Loki 数据源
```

查询方式：按 `namespace`、`component`、`node` 与 `level` 过滤定位到具体 Pod 的日志；高基数字段在正文里用 `|= "field=value"` 这类过滤条件定位。

调整级别的方式：进程内用端口转发连到回环地址上的 `/debug/loglevel`，`GET` 查看当前级别，`PUT` 修改级别。修改只对当前进程生效，进程重启后回到环境变量值；要长期保持低级别就在部署清单里修改环境变量。

网关的 `/debug/loglevel` 监听地址是代码常量，不读环境变量，需要在网关 Pod 内用端口转发访问。`gateway/cmd/gatewayd/main.go:30`
