# 运行时参数与配置键契约

参数按落位对象分三层：集群运行时、数据集、训练任务。集群运行时层覆盖 ConfigMap `traincache-config`、ConfigMap `traincache-scheduler-config`、ConfigMap `traincache-checkpoint-image`、Secret `traincache-objstore`、Agent 与控制面进程的环境变量、发布器与操作者命令的命令行 flag。数据集层与训练任务层覆盖 DataSet 与 WarmupTask 两个 CRD 的 `spec` 字段。

每个配置面一张键表，列配置键、类型、默认值、生效范围与作用。取值在进程内的覆盖顺序与失败语义见「覆盖与优先级」，配置从加载到生效的顺序见「主链路」。

## 落点与装配

| 配置面 | 载体 | 生效位置 | 覆盖优先级 |
|---|---|---|---|
| 集群运行时参数 | ConfigMap `traincache-config`，namespace `traincache`，22 个键 | 五份工作负载用 `configMapKeyRef` 注入环境变量，进程启动时读取 | 环境变量值高于代码默认值 |
| 调度器参数 | ConfigMap `traincache-scheduler-config`，namespace `kube-system`，2 个键 | scheduler Deployment 注入环境变量 | 环境变量值高于代码默认值 |
| checkpointd 镜像 | ConfigMap `traincache-checkpoint-image`，namespace `traincache` | webhook Deployment 注入 `CHECKPOINT_IMAGE` | Pod 注解 `traincache.io/checkpoint-image` 或用户自己的 `checkpointImage` 键高于 ConfigMap 值 |
| 源站凭据 | Secret `traincache-objstore`，namespace `traincache` | Agent DaemonSet 与网关 Deployment 用 `secretKeyRef` 注入 | Secret 是唯一来源 |
| Agent 环境变量 | 环境变量 `TRAINCACHE_*` | `agent/svc/config.go` 与 `agent/svc/assemble.go` 启动时读取 | 环境变量值高于代码默认值 |
| 控制面环境变量 | 环境变量 `CONTROLLER_*`、`SCHEDULER_*`、`CHECKPOINT_IMAGE` | `controller/internal/config/config.go` 启动时读取 | 环境变量值高于代码默认值 |
| 网关环境变量 | 环境变量 `TRAINCACHE_GATEWAY_*` | `gateway/internal/config/config.go` 启动时读取 | 环境变量值高于代码默认值 |
| 发布器命令行 flag | 命令行 flag 与 `TRAINCACHE_OBJSTORE_*` 环境变量 | `trainpublish` 命令解析参数时读取 | flag 值高于环境变量，环境变量高于代码默认值 |
| 操作者命令行 flag | 命令行 flag `--endpoint`、`--controller` | `traincache` 命令解析参数时读取 | flag 值高于环境变量，环境变量高于集群内默认地址 |
| 数据集参数 | DataSet CRD `spec` | controller-manager reconcile 时读取 | `spec` 字段须与桶级声明一致 |
| 训练任务参数 | WarmupTask CRD `spec` | controller-manager reconcile 时读取 | 显式字段高于自动计算值 |

### 落位判据

每个 TrainCache 设置按五问落位，五问的答案唯一。

| 落位问题 | 落点 |
|---|---|
| 凭据 | Secret `traincache-objstore`，用 `secretKeyRef` 注入 |
| 节点身份 | Downward API 的 `fieldRef`，注入 `NODE_NAME` |
| 换集群或换轮次要调整的值 | ConfigMap，用 `configMapKeyRef` 注入 |
| 偏离代码默认值的值 | ConfigMap，用 `configMapKeyRef` 注入 |
| 等于代码默认值的值 | 哪里都不写，代码默认值是唯一来源 |

`configMapKeyRef` 只在 Pod 自己 namespace 里找对象。scheduler 跑在 `kube-system`，引用 `traincache` namespace 的 `traincache-config` 会让 Pod 停在 `CreateContainerConfigError`。`hack/verify-config-placement.sh` 按这五问逐条校验三张 ConfigMap 与五份工作负载清单的引用关系、键的存在性与 namespace 一致性。

### 工作负载资源

| 组件 | 清单 | chart values | requests | limits |
|---|---|---|---|---|
| controller-manager | `controller/deploy/manager/deployment.yaml` | `manager.resources` | 50m / 128Mi | 512Mi，无 CPU 上限 |
| webhook | `controller/deploy/webhook/deployment.yaml` | `webhook.resources` | 50m / 64Mi | 256Mi，无 CPU 上限 |
| kube-scheduler | `controller/deploy/scheduler/deployment.yaml` | `scheduler.resources` | 100m / 128Mi | 512Mi，无 CPU 上限 |
| traincache-agentd | `controller/deploy/agent/daemonset.yaml` | `agent.resources` | 100m / 256Mi | 4Gi，无 CPU 上限 |
| traincache-gateway | `controller/deploy/gateway/deployment.yaml` | `gateway.resources` | 100m / 256Mi | 1.5Gi，无 CPU 上限 |

Agent 缓存落在节点 hostPath `/var/cache/traincache`，不进容器内存，`limits.memory` 只限制 Agent 进程，缓存大小由 `cacheCapacityBytes` 与磁盘水位控制。网关缓存根目录 `/var/lib/traincache-gateway/cache` 是代码常量，清单只把卷挂到这条路径。

用 Helm 安装时资源、副本与两张 ConfigMap 都由 chart `chart/traincache` 的 `config`、`schedulerConfig`、各组 `resources` 托管，`helm upgrade` 应用；装完手工 patch 的 ConfigMap 或 Deployment 会被下次 upgrade 覆盖。

## 配置键

### ConfigMap traincache-config

文件 `controller/deploy/agent/configmap.yaml`，namespace `traincache`，22 个键。

| 配置键 | 类型 | 默认值 | 生效范围 | 作用 |
|---|---|---|---|---|
| `cacheCapacityBytes` | 字节数字符串 | `"0"` | Agent、controller-manager | 节点本地缓存字节上限，`0` 关闭字节维度、只按磁盘水位（80% 触发、90% 紧急）淘汰；manager 用它算 `K_cache`，Agent 用它做订单预取降级判断（容量大于 0 且邻域预取窗口字节超过容量一半时该订单首批与邻域预取都不入队） |
| `prefetchLookahead` | 整数字符串 | `"16"` | Agent | 节点游标之后持续预取的块数，正整数 |
| `evictPolicy` | 字符串 | `"heat"` | Agent | 淘汰顺序，取 `heat`、`lru`、`lfu`；非法值使 Agent 拒绝启动；DaemonSet 以 `TRAINCACHE_EVICT_POLICY` 注入 |
| `evictInterval` | duration | `"30s"` | Agent | 淘汰循环检查周期，需大于 0，非法值使 Agent 拒绝启动；DaemonSet 以 `TRAINCACHE_EVICT_INTERVAL` 注入，bench 的 evict-mix 族下发 `5s` |
| `datasetMetricsWhitelist` | 逗号分隔字符串 | `""` | Agent | 指标 `dataset` 标签保留原名的 DataSet 名单，为空时全部并入 `other`；只影响标签，不影响取数与缓存 |
| `startupWindowBytes` | 字节数字符串 | `"536870912"` | controller-manager | 启动窗口字节数，需大于 0；算式 `ceil(startupWindowBytes / chunkSize)` |
| `maxFillFraction` | 浮点字符串 | `"0.125"` | controller-manager | 全部 Pod 预热总量占缓存容量的上限，取值在 `(0,0.25]` |
| `objstoreEndpoint` | 字符串 | 清单值 `"minio.minio.svc.cluster.local:9000"`，代码默认 `"127.0.0.1:9000"` | Agent、网关 | 源站端点，不带 scheme |
| `objstoreBucket` | 字符串 | `"traincache"` | Agent、网关 | 单桶名，必须等于 `DataSet.spec.bucket`（`SubmitPreheat` 不带桶名） |
| `objstoreSecure` | 布尔字符串 | `"false"` | Agent、网关 | `true`、`1`、`yes` 时用 HTTPS 连源站，其余取值走明文 |
| `objstoreCompression` | 布尔字符串 | `"false"` | Agent、网关 | 传输压缩开关，打开时 S3 客户端向源站声明 gzip、按原始字节算指纹；带 Range 的请求不参与协商 |
| `fetchRangeParallel` | 布尔字符串 | `"true"` | Agent | 每块拆成 4 条 Range GET 并行下载，关闭时每块一条整对象 GET；非法值使 Agent 拒绝启动 |
| `gatewayEndpoint` | 字符串 | `""` | Agent | 合并回源网关地址，形如 `traincache-gateway.traincache.svc.cluster.local:9413`，不带 scheme；空表示全部直连源站，非空时只有块 GET 走网关 |
| `gatewaySecure` | 布尔字符串 | `"false"` | Agent | Agent 到网关的 TLS 开关，取值独立于 `objstoreSecure` |
| `gatewayBucketConcurrency` | 整数字符串 | `"64"` | 网关 | 网关到源站的并发下载上限，正整数，非法值使网关拒绝启动 |
| `gatewayBlockBufferBytes` | 字节数字符串 | `"10485760"` | 网关 | 每个在途块的环形缓冲字节数，正整数，非法值使网关拒绝启动 |
| `gatewayCache` | 布尔字符串 | `"true"` | 网关 | 网关磁盘缓存开关，`1`、`true`、`yes` 为开；只缓存路径在 `<dataset>/blocks/` 前缀内、带 Range 的块 GET，`CURRENT` 与 manifest 指针请求直连源站 |
| `gatewayCacheDatasetBytes` | 字节数字符串 | `"34359738368"` | 网关 | 单个 dataset 在网关盘上的占用上限，正整数；超出时先删除该 dataset 里 mtime 最老的块 |
| `gatewayCacheTotalBytes` | 字节数字符串 | `"68719476736"` | 网关 | 网关盘全局占用上限，正整数且不小于 `gatewayCacheDatasetBytes`，否则网关拒绝启动；单 dataset 淘汰后仍超限时删除最久未出现的 dataset 目录 |
| `controllerPollInterval` | duration | 清单值 `"1s"`，代码默认 `2s` | controller-manager | 轮询 Agent 进度的间隔 |
| `controllerScoreTTL` | duration | 清单值 `"10m"`，代码默认 `5m` | controller-manager | 节点分数有效期 |
| `gateNetworkBandwidthBytes` | 整数字符串 | `"0"` | controller-manager | 网络带宽上限，单位 bytes/sec，需不小于 0，负值使 controller 拒绝启动；`0` 关闭判断，非零时门控把 Agent 上报吞吐与该值的 0.8 倍比较 |

22 个键全部由同 namespace 的工作负载清单用 `configMapKeyRef` 引用（`configMapKeyRef` 是只在 Pod 自己 namespace 找对象的 env 引用方式）。缺任一被引用的键，该 Pod 停在 `CreateContainerConfigError`，不回退代码默认值。

### Secret traincache-objstore

namespace `traincache`，由 Agent DaemonSet 与网关 Deployment 用 `secretKeyRef` 注入。

| 配置键 | 类型 | 默认值 | 生效范围 | 作用 |
|---|---|---|---|---|
| `accessKey` | 字符串 | 空 | Agent、网关 | 源站静态 AK，环境变量 `TRAINCACHE_OBJSTORE_ACCESS_KEY`，Agent 与网关共用 |
| `secretKey` | 字符串 | 空 | Agent、网关 | 源站静态 SK，环境变量 `TRAINCACHE_OBJSTORE_SECRET_KEY`，Agent 与网关共用 |

节点需能访问对象存储，并带标签 `traincache.io/s3-access=true`；Controller 只在这个标签为 true 的节点里选预热目标，标签由管理员手工维护。

### ConfigMap traincache-scheduler-config

文件 `controller/deploy/scheduler/kube-scheduler-config.yaml`，namespace `kube-system`，同一对象里另有 `scheduler.yaml`（内联 KubeSchedulerConfiguration，挂进 Pod 后作为调度器配置）。scheduler 跑在 `kube-system`，读不到 `traincache` 里的 `traincache-config`，这两项因此放在本 namespace 的 ConfigMap 里。

| 配置键 | 类型 | 默认值 | 生效范围 | 作用 |
|---|---|---|---|---|
| `schedulerScoreTTL` | duration | `"10m"` | scheduler | scheduler 判定分数过期的有效期，代码默认 `5m`，必须与 `controllerScoreTTL` 同值 |
| `schedulerLogLevel` | 字符串 | `"debug"` | scheduler | 注入 `CONTROLLER_LOG_LEVEL`；`debug` 时每个 (pod,node) 决策打一行 `scheduler score`，`controller/e2e/run.sh` 断言这行日志 |

### ConfigMap traincache-checkpoint-image

文件 `controller/deploy/webhook/checkpoint-image.yaml`，namespace `traincache`。

| 配置键 | 类型 | 默认值 | 生效范围 | 作用 |
|---|---|---|---|---|
| `checkpointImage` | 字符串 | `ghcr.io/thewor1d877/traincache/traincache-checkpointd:v0.9.3` | webhook | 注入训练 Pod 的 checkpointd 镜像；发布清单由渲染脚本改成本次发布的 digest；Pod 注解 `traincache.io/checkpoint-image` 或用户自己的 ConfigMap 键覆盖它 |

### Agent 环境变量

下表列出的键不出现在任何清单或 ConfigMap 里，取值只来自 `agent/svc/config.go`；热度与磁盘水位参数同样只在代码里有默认值。

| 配置键 | 类型 | 默认值 | 生效范围 | 作用 |
|---|---|---|---|---|
| `TRAINCACHE_VERIFY` | 字符串 | `xxh3` | Agent | 校验级别，取 `xxh3` 或 `xxh3+sha256`，其他值拒绝启动 |
| `TRAINCACHE_CACHE_ROOT` | 路径 | `/var/cache/traincache` | Agent | 缓存根目录，须与 DaemonSet 的 hostPath 挂载一致 |
| `TRAINCACHE_GRPC_ADDR` | 地址 | `:9410` | Agent | Agent gRPC 监听地址，DaemonSet 的 `hostPort` 同值 |
| `TRAINCACHE_METRICS_ADDR` | 地址 | `:9411` | Agent | 指标监听地址，DaemonSet 的 `hostPort` 同值 |
| `TRAINCACHE_ORDERS_DIR` | 路径 | `/run/traincache/orders` | Agent | OrderSource ring 目录 |
| `TRAINCACHE_INDEX_REFRESH_INTERVAL` | duration | `5s` | Agent | 快照跟随刷新周期 |
| `TRAINCACHE_LOCAL_GC_INTERVAL` | duration | `10m` | Agent | 节点本地孤儿块副本清扫周期，任一数据集索引读不到或损坏时这一轮不删除任何块，删除数计入指标 `traincache_gc_blocks_removed_total` |
| `TRAINCACHE_READ_STALL_MIN_WAIT_MS` | 整数 | `100` | Agent | `read_stall` 入直方图的最小等待毫秒，需大于 0 |
| `TRAINCACHE_READ_STALL_WINDOW_MS` | 整数 | `5000` | Agent | `read_stall` 归因关联窗口毫秒，以帧 `ts` 为中心前后各该值，非法值回退默认 |
| `TRAINCACHE_OBJSTORE_PROBE_CONDITIONAL_WRITE` | 布尔 | `false` | Agent | 启动时探测后端条件写；临时开启用 `kubectl -n traincache set env ds/traincache-agentd TRAINCACHE_OBJSTORE_PROBE_CONDITIONAL_WRITE=true`，下次 `kubectl apply -k controller/deploy` 会把它改成 `false` |
| `TRAINCACHE_DEBUG_ADDR` | 地址 | `127.0.0.1:6060` | Agent | `/debug/loglevel` 监听地址，只接受回环地址，显式设置为空关闭端点 |
| `TRAINCACHE_HEAT_DECAY_AGE` | duration | `24h` | Agent | 超过该年龄的记录直接衰减热度 |
| `TRAINCACHE_HEAT_DUMP_INTERVAL` | duration | `30m` | Agent | `heatmap.json` 的 dump 间隔 |
| `TRAINCACHE_HEAT_DECAY_INTERVAL` | duration | `24h` | Agent | 全体热度乘衰减因子的间隔 |
| `TRAINCACHE_HEAT_DECAY_FACTOR` | 比例 | `0.5` | Agent | 衰减因子，取值 `(0,1]` |
| `TRAINCACHE_HEAT_OPEN_BETA` | 比例 | `0.15` | Agent | 单次打开的热度增量系数，取值 `(0,1]` |
| `TRAINCACHE_HEAT_TOUCH_HALF_LIFE` | duration | `6h` | Agent | 新鲜度半衰期 |
| `TRAINCACHE_HEAT_CALIBRATE_WINDOW` | 整数 | `100` | Agent | 交叉校准滑动窗口，需大于 0 |
| `TRAINCACHE_HEAT_CALIBRATE_THRESHOLD` | 比例 | `0.8` | Agent | 匹配率低于该值触发重对齐，取值 `(0,1]` |
| `TRAINCACHE_HEAT_DISK_TRIGGER_PERCENT` | 百分比 | `80` | Agent | 磁盘利用率触发线，取值 0..100 |
| `TRAINCACHE_HEAT_DISK_DELTA_PERCENT` | 百分比 | `5` | Agent | 触发后 Sweep 的回落幅度，取值 0..100 |
| `TRAINCACHE_HEAT_DISK_CRITICAL_PERCENT` | 百分比 | `90` | Agent | 激进 Sweep 与告警触发线，取值 0..100 |

### 控制面环境变量

manager、webhook、scheduler 的取值来自 `controller/internal/config/config.go`；`traincache` 命令读操作者 shell 的环境变量，不写进清单，也不进 ConfigMap。

| 配置键 | 类型 | 默认值 | 生效范围 | 作用 |
|---|---|---|---|---|
| `CONTROLLER_POLL_INTERVAL` | duration | `2s` | controller-manager | 轮询 Agent 进度的间隔；清单从 `controllerPollInterval` 注入 `1s` |
| `CONTROLLER_SCORE_TTL` | duration | `5m` | controller-manager | 节点分数有效期；清单从 `controllerScoreTTL` 注入 `10m` |
| `SCHEDULER_SCORE_TTL` | duration | `5m` | scheduler | scheduler 判定分数过期的有效期；清单从 `schedulerScoreTTL` 注入 `10m` |
| `CONTROLLER_AGENT_PORT` | 整数 | `9410` | controller-manager | Controller 连接 Agent 的 gRPC 端口，须与 Agent 实际监听一致 |
| `CONTROLLER_AGENT_TIMEOUT` | duration | `5s` | controller-manager | 单次 Agent 调用超时 |
| `CONTROLLER_SCORE_ANNOTATION` | 字符串 | `traincache.io/node-scores` | controller-manager、webhook、scheduler | 训练 Pod 上写节点分数的注解键，三端共用 |
| `CONTROLLER_GATE_NAME` | 字符串 | `traincache.io/warmup` | webhook、scheduler、训练 Pod | 调度门标记键，三端共用 |
| `CONTROLLER_MAX_CHUNKS` | 整数 | `10000000` | controller-manager | 单任务块数上限 |
| `CONTROLLER_LOG_LEVEL` | 字符串 | `info` | controller-manager、webhook、scheduler | 取 `debug`、`info`、`warn`、`error`；scheduler 从 `schedulerLogLevel` 取 `debug` |
| `CONTROLLER_LEADER_ELECTION` | 布尔 | `false` | controller-manager | 多副本时开启 |
| `CONTROLLER_METRICS_ADDR` | 地址 | `:9412` | controller-manager | Prometheus 指标监听 |
| `CONTROLLER_HEALTH_ADDR` | 地址 | `:8081` | controller-manager | `healthz`、`readyz` 监听，探针按同名端口引用 |
| `CONTROLLER_WEBHOOK_ADDR` | 地址 | `:9443` | webhook | webhook server 监听，Service 443 转发到这里 |
| `CONTROLLER_NAMESPACE` | 字符串 | 空 | controller-manager | 只校验格式并记录进启动日志；manager 始终 watch 全部 namespace，webhook 准入范围由 `objectSelector` 的 `traincache.io/warmup: enabled` 决定 |
| `CONTROLLER_DEBUG_ADDR` | 地址 | `127.0.0.1:6060` | controller-manager | `/debug/loglevel` 监听地址，只接受回环地址 |
| `CHECKPOINT_IMAGE` | 字符串 | 空 | webhook | 本次发布的 checkpointd 镜像；装配值来自 `traincache-checkpoint-image` 的 `checkpointImage`，为空时准入要求用户自供镜像 |
| `TRAINCACHE_CONTROLLER_ENDPOINT` | 地址 | `traincache-controller-manager.traincache.svc:9412` | `traincache` 命令 | CLI 按节点名解析 Agent 地址时访问的控制面地址，与 flag `--controller` 作用相同 |

### 网关环境变量

网关 Deployment 从 `traincache-config` 注入源站参数与网关参数，从 `traincache-objstore` 注入两项凭据，集群内的生效值以这两张载体为准。下表列代码默认值。

| 配置键 | 类型 | 默认值 | 生效范围 | 作用 |
|---|---|---|---|---|
| `TRAINCACHE_OBJSTORE_ENDPOINT` | 字符串 | `127.0.0.1:9000` | 网关 | 源站端点，不带 scheme，host 必须非空 |
| `TRAINCACHE_OBJSTORE_ACCESS_KEY` | 字符串 | 空 | 网关 | 源站静态 AK |
| `TRAINCACHE_OBJSTORE_SECRET_KEY` | 字符串 | 空 | 网关 | 源站静态 SK |
| `TRAINCACHE_OBJSTORE_BUCKET` | 字符串 | `traincache` | 网关 | 单桶名 |
| `TRAINCACHE_OBJSTORE_SECURE` | 布尔字符串 | `false` | 网关 | `true`、`1`、`yes` 时用 HTTPS 连源站，其余取值走明文 |
| `TRAINCACHE_OBJSTORE_COMPRESSION` | 布尔字符串 | `false` | 网关 | 向源站声明 gzip；带 Range 的请求不参与协商 |
| `TRAINCACHE_GATEWAY_LISTEN` | 地址 | `:9413` | 网关 | S3 与探针共用的监听地址，端口须在 1..65535 |
| `TRAINCACHE_GATEWAY_BUCKET_CONCURRENCY` | 整数 | `64` | 网关 | 到源站的并发下载上限，需大于 0 |
| `TRAINCACHE_GATEWAY_BLOCK_BUFFER_BYTES` | 整数 | `10485760` | 网关 | 每个在途块的环形缓冲字节数，需大于 0 |
| `TRAINCACHE_LOG_LEVEL` | 字符串 | `info` | 网关 | 未知取值退化为 `info` |
| `TRAINCACHE_GATEWAY_CACHE` | 布尔字符串 | `true` | 网关 | 盘上缓存开关，未设置即开，只有 `1`、`true`、`yes` 为真，其余取值一律当作关 |
| `TRAINCACHE_GATEWAY_CACHE_DATASET_BYTES` | 整数 | `34359738368` | 网关 | 单 dataset 在网关盘上的占用上限，需大于 0 |
| `TRAINCACHE_GATEWAY_CACHE_TOTAL_BYTES` | 整数 | `68719476736` | 网关 | 网关盘全局占用上限，需大于 0 且不小于单 dataset 上限 |

### 发布器命令行 flag

发布器 flag 的默认值与退出码由 `CLI-INTERFACE.md` 的 trainpublish 一节承诺，此处只列与数据集参数、桶级声明有耦合关系的 flag。

| 命令行 flag | 默认值 | 生效范围 | 作用 |
|---|---|---|---|
| `--dataset` | 空 | 发布进程 | 桶内数据集名前缀，发布模式与校验模式都必填 |
| `--bucket` | 环境变量 `TRAINCACHE_OBJSTORE_BUCKET`，未设置时 `traincache` | 发布进程 | 单桶名 |
| `--chunk-size` | `67108864` | 发布进程 | 切块字节数，只在空桶首次发布时写进桶级声明；桶里已有声明时沿用声明值，显式传入不同值时退出 1 |
| `--check-dataset` | 空 | 发布进程 | 只校验模式，读桶里的格式声明并校验该 DataSet 文件，不上传、不推进 CURRENT |

### 操作者命令行 flag

| 命令行 flag | 默认值 | 生效范围 | 作用 |
|---|---|---|---|
| `--endpoint` | 空 | 操作者命令 | Agent gRPC 地址，留空时按节点名经控制面解析 |
| `--controller` | 环境变量 `TRAINCACHE_CONTROLLER_ENDPOINT`，未设置时 `traincache-controller-manager.traincache.svc:9412` | 操作者命令 | 控制面地址，用于按节点名解析 Agent 地址 |

### DataSet 字段

一个桶只有一个块大小，记录在桶根 `_traincache/format.json`，内容形如 `{"version":1,"chunkSize":67108864}`。第一次往空桶发布时由 `trainpublish --chunk-size` 写入，默认 64 MiB；之后每次发布先读这个文件，不传 `--chunk-size` 就沿用，传不同的值直接失败。修改块大小要清空桶重新发布或换桶；桶里已有数据但没有这个文件时，第一次发布显式传历史块大小。DataSet 字段都写在 `spec` 里，修改完重新 apply。发布新快照后 DataSet 的 `snapshotID` 取到新快照。

| 字段 | 类型 | 默认值 | 生效范围 | 作用 |
|---|---|---|---|---|
| `endpoint` | 字符串 | 无 | controller-manager | S3 兼容端点，须与 Agent 的 `objstoreEndpoint` 一致 |
| `bucket` | 字符串 | 无 | controller-manager | 桶名，须与 Agent 的 `objstoreBucket` 一致 |
| `datasetName` | 字符串 | 无 | controller-manager | 桶内前缀 `dataset/<name>/`，须与发布器的 `--dataset` 一致 |
| `secretRef` | 对象 | 无 | controller-manager | 同 namespace 的 Secret 名，该 Secret 含 `accessKey`、`secretKey` |
| `snapshotID` | 字符串 | 空 | controller-manager | 空表示当前 CURRENT，指定后固定读该快照 |
| `chunkSize` | 整数 | 无 | controller-manager | 必须等于桶的块大小 |
| `shards` | 数组 | 无 | controller-manager | 发布产物的分片列表，每项含 `name`、`count`、`lastChunkSize` |
| `accessibleNodeSelector` | 对象 | 空 | controller-manager | 在 `s3-access=true` 的节点里再收窄 |
| `shuffle` | 布尔 | `false` | controller-manager | 数据集是否支持 shuffle，只登记 |

手写 DataSet 后用这条命令校验 `datasetName` 与 `chunkSize`。

```bash
trainpublish --dataset coco --bucket traincache --check-dataset coco-dataset.yaml
```

### WarmupTask 字段

WarmupTask 字段都写在 `spec` 里，标「必填」的没有默认值。

| 字段 | 类型 | 默认值 | 生效范围 | 作用 |
|---|---|---|---|---|
| `dataSetRef.name` | 字符串 | 必填 | controller-manager | 同 namespace 的 DataSet 名，创建后不可修改 |
| `targetRef` | 对象 | 必填 | controller-manager | 目标工作负载，含 `apiVersion`、`kind`（`Job`、`StatefulSet`、`Pod`）、`name`，可选 `podLabelSelector` |
| `podCount` | 整数 | 必填 | controller-manager | 训练 Pod 数，取值 1..64，创建后不可修改 |
| `preheatFanout` | 整数 | `2` | controller-manager | 每个 Pod 最多预热几个节点，CRD 最小 1；单候选节点时实际为 1；候选不足时排在前面的 Pod 取走节点，其余置 `MinUnmet`、预热块数为 0，门控按 `marginal_gain_insufficient` 提前放行 |
| `preheatFanoutMin` | 整数 | `1` | controller-manager | 每个 Pod 期望的预热节点数下限，不得超过 `preheatFanout`，实际不足时置 `MinUnmet` |
| `affinity` | 字符串 | 空 | controller-manager | 取 `Any`、`Pack`、`Spread`，只登记，不参与选节点 |
| `trainingType` | 字符串 | 必填 | controller-manager | 取 `epoch`、`shuffle`、`curriculum`、`static` |
| `podDetails[].index` | 整数 | 必填 | controller-manager | 0..podCount-1，须连续且不重复 |
| `podDetails[].resources` | 对象 | 必填 | controller-manager | 用于节点容量筛选的 requests |
| `podDetails[].initialConsumeFiles` | 字符串数组 | 空 | controller-manager | 本 Pod 依次消费的 tar 分片名，如 `shard-000.tar` |
| `podDetails[].k` | 整数 | `0` | controller-manager | 启动窗口块数，CRD 下限 0；`0` 或省略表示自动，显式值有效范围 1..该 Pod 的 `W_i`，超出时置 `Condition InvalidSpec=False` 并拒绝 |
| `gate.threshold` | 浮点 | 必填 | controller-manager | 就绪比例阈值，0..1 |
| `gate.gapMin` | 浮点 | 必填 | controller-manager | 边际收益差阈值，0..1 |
| `gate.slopeMin` | 浮点 | 必填 | controller-manager | 边际收益斜率阈值，每秒比例 |
| `gate.tMax` | duration | 必填 | controller-manager | 门控绝对超时 |
| `gate.minInterval` | duration | 必填 | controller-manager | 边际收益采样最小间隔 |
| `score.halfLife` | 浮点 | 必填 | controller-manager | 全局衰减评分半衰期，单位块 |
| `score.cutoff` | 整数 | 必填 | controller-manager | 截断距离，单位块；请求块数为 `min(max(K_i, score.cutoff), W_i)` |
| `candidate.requireReady` | 布尔 | `false` | controller-manager | 只选 Ready 节点 |
| `candidate.ignoreNoSchedule` | 布尔 | `false` | controller-manager | 忽略 NoSchedule 污点 |
| `candidate.minFreeDiskBytes` | 整数 | `0` | controller-manager | 候选节点最小剩余磁盘字节数 |

消费文件清单由 `podDetails[].initialConsumeFiles` 给出，块序按分片列出顺序展开，名字照抄 `spec.shards[].name`。全部 Pod 合起来必须覆盖全部分片、每个分片只出现一次；任一 Pod 缺失、写了未知分片、分片重复或没覆盖全部分片时，整组回退默认均分，`status.consumeOrderSource=Default`。`totalChunks < podCount` 时不回退，Controller 置 `Condition InvalidSpec=False` 并拒绝。`podDetails[].k` 为 0 或省略时，Controller 自动算每个 Pod 的 `K_i`。

启动窗口块数的算式与符号如下。

| 符号 | 计算 |
|---|---|
| `W_i` | 该 Pod 实际分到的块数：填消费文件清单时为所列分片的块数之和，默认均分时为区间长度 |
| `K_window` | `ceil(startupWindowBytes / chunkSize)` |
| `K_cache` | `floor(cacheCapacityBytes × maxFillFraction / (podCount × chunkSize))` |
| `K_i` | `clamp(min(W_i, K_window, K_cache), 1, W_i)` |

`cacheCapacityBytes=0` 时不算 `K_cache`，取 `clamp(min(W_i, K_window), 1, W_i)`。Controller 把算出的 K 写回 `spec.podDetails[].k`，随后 Requeue，并发 Normal 事件 `KDefaulted`。例：8 MiB 块、1 GiB 缓存、1 个 Pod，`startupWindowBytes` 用默认 512MiB、`maxFillFraction` 用默认 0.125，得 `K_window=64`、`K_cache=16`，`W_0` 足够时 `K_0=16`。

显式填 `k` 时按填写值执行，不做钳制。全部 Pod 的实际请求块数合计超过 `cacheCapacityBytes × maxFillFraction` 时，Controller 发 Warning 事件 `KExceedsFillLimit`，任务照常执行。

## 覆盖与优先级

取值在进程内按三层顺序解析：命令行 flag 优先于同名环境变量，环境变量优先于代码默认值。ConfigMap 与 Secret 不在这三层里，它们在环境变量上游，把键值注入成容器环境变量。

| 配置面 | 覆盖顺序 | 取值缺失或非法时的处理 |
|---|---|---|
| 集群运行时参数 | ConfigMap 键值注入成环境变量，环境变量优先于代码默认值 | 被引用的键缺失时 Pod 停在 `CreateContainerConfigError` |
| 调度器参数 | ConfigMap 键值注入成环境变量，环境变量优先于代码默认值 | 被引用的键缺失时 Pod 停在 `CreateContainerConfigError`；`schedulerScoreTTL` 与 `controllerScoreTTL` 取不同值时两个 TTL 键取同值 |
| checkpointd 镜像 | Pod 注解 `traincache.io/checkpoint-image` 或用户自己的 `checkpointImage` 键高于 ConfigMap 值 | 镜像为空时准入要求用户自供镜像 |
| 源站凭据 | Secret 是唯一来源，没有代码默认值 | Secret 缺失时 Pod 停在 `CreateContainerConfigError` |
| Agent 环境变量 | 环境变量优先于代码默认值 | `TRAINCACHE_VERIFY`、`TRAINCACHE_EVICT_POLICY`、`TRAINCACHE_EVICT_INTERVAL`、`TRAINCACHE_FETCH_RANGE_PARALLEL`、`TRAINCACHE_HEAT_*`、`TRAINCACHE_READ_STALL_MIN_WAIT_MS` 的非法值使 Agent 拒绝启动；`TRAINCACHE_READ_STALL_WINDOW_MS` 的非法值回退默认 |
| 控制面环境变量 | 环境变量优先于代码默认值 | 非法值使 controller 拒绝启动 |
| 网关环境变量 | 环境变量优先于代码默认值 | 非法值使网关拒绝启动；日志级别的未知取值退化为 `info` |
| 发布器命令行 flag | flag 值优先于 `TRAINCACHE_OBJSTORE_*` 环境变量，环境变量优先于代码默认值 | flag 解析失败或参数越界时退出 2 |
| 操作者命令行 flag | `--controller` 与 `--endpoint` 优先于 `TRAINCACHE_CONTROLLER_ENDPOINT` 环境变量，环境变量优先于集群内默认地址 | 候选地址都连不上时报错退出 |
| 数据集参数 | `spec` 字段须与桶级声明一致 | 必填字段缺失时准入拒绝 |
| 训练任务参数 | 显式字段优先于自动计算值 | 必填字段缺失或取值越界时准入拒绝 |

ConfigMap 与 Secret 的值不热生效，修改完 apply 要重启读取方工作负载。

| 读取方 | 修改完要重启的工作负载 |
|---|---|
| Agent | `ds/traincache-agentd` |
| controller-manager | `deploy/traincache-controller-manager` |
| webhook | `deploy/traincache-webhook` |
| 网关 | `deploy/traincache-gateway` |
| scheduler | `deploy/traincache-scheduler` |

```bash
kubectl apply -k controller/deploy
kubectl -n traincache rollout restart ds/traincache-agentd deploy/traincache-controller-manager deploy/traincache-webhook deploy/traincache-gateway
kubectl -n kube-system rollout restart deploy/traincache-scheduler
```

单独 apply `controller/deploy/agent/daemonset.yaml` 时先 apply ConfigMap。

## 主链路

一次集群运行时参数从加载到生效的顺序如下。

1. 管理员修改 ConfigMap `traincache-config` 或 Secret `traincache-objstore` 的键值并 apply。
2. 工作负载清单用 `configMapKeyRef` 或 `secretKeyRef` 把键注入容器环境变量；`configMapKeyRef` 只在 Pod 自己 namespace 里找对象，引用别的 namespace 的 ConfigMap 会让 Pod 停在 `CreateContainerConfigError`。
3. 容器启动时，Agent 读 `agent/svc/config.go` 与 `agent/svc/assemble.go`，网关读 `gateway/internal/config/config.go`，控制面读 `controller/internal/config/config.go`；环境变量值覆盖代码默认值。
4. 各进程在校验阶段按自己的失败语义处理非法值：Agent、网关与 controller 拒绝启动，`TRAINCACHE_READ_STALL_WINDOW_MS` 与网关日志级别回退默认。
5. 通过校验的值进入运行期组件：Agent 的缓存字节上限、预取提前量与淘汰策略，controller-manager 的 `K_window`、`K_cache` 与门控带宽上限，网关的并发上限、环形缓冲字节数与盘上占用上限。
6. ConfigMap 与 Secret 的值不热生效，读取方进程重启后才读到新值。

DataSet 与 WarmupTask 的参数走另一条路径：管理员 apply CRD，controller-manager 的下一次 reconcile 读到新 `spec`，WarmupTask 的 `k` 字段由 Controller 算完写回。

## 边界与竞态

| 场景 | 表现 | 处理 |
|---|---|---|
| 工作负载引用了 ConfigMap 里不存在的键 | Pod 停在 `CreateContainerConfigError` | 不回退代码默认值，`hack/verify-config-placement.sh` 校验每条引用的键与 namespace |
| `configMapKeyRef` 指向别的 namespace 的 ConfigMap | Pod 停在 `CreateContainerConfigError` | scheduler 的两个键放在 `kube-system` 的 `traincache-scheduler-config` |
| `schedulerScoreTTL` 与 `controllerScoreTTL` 取不同值 | 调度器与 controller 的分数有效期不一致 | 两个键取同值 |
| ConfigMap 键已修改但读取方进程未重启 | 进程仍用旧值 | apply 之后重启读取方工作负载 |
| Helm 装完手工 patch 的 ConfigMap 或 Deployment | 下次 `helm upgrade` 把手工修改覆盖 | 修改 chart `chart/traincache` 的 values 后统一升级 |
| `cacheCapacityBytes` 为 `0` | 字节维度淘汰关闭 | 只按磁盘水位淘汰，80% 触发、90% 紧急 |
| `gatewayCacheTotalBytes` 小于 `gatewayCacheDatasetBytes` | 网关拒绝启动 | 两个上限取满足大小关系的值 |
| 单 dataset 淘汰后全局占用仍超限 | 网关盘上的占用仍超上限 | 删除最久未出现的 dataset 目录 |
| `cacheCapacityBytes` 为 `0` 时算 `K_i` | `K_cache` 无意义 | 取 `clamp(min(W_i, K_window), 1, W_i)` |
| 显式填写的 `podDetails[].k` 超出该 Pod 的 `W_i` | 启动窗口块数超过实际分到的块数 | 置 `Condition InvalidSpec=False` 并拒绝 |
| `podDetails[].initialConsumeFiles` 缺失分片、写了未知分片、分片重复或没覆盖全部分片 | 消费顺序无法按清单展开 | 整组回退默认均分，`status.consumeOrderSource=Default` |
| `totalChunks` 小于 `podCount` | 无法给每个 Pod 分到块 | 不回退默认均分，Controller 置 `Condition InvalidSpec=False` 并拒绝 |
| 全部 Pod 的实际请求块数合计超过 `cacheCapacityBytes × maxFillFraction` | 预热总量超过缓存容量的允许份额 | Controller 发 Warning 事件 `KExceedsFillLimit`，任务照常执行 |
| 候选节点数少于 `preheatFanout` | 排在前面的 Pod 取走节点 | 其余 Pod 置 `MinUnmet`、预热块数为 0，门控按 `marginal_gain_insufficient` 提前放行 |
| `preheatFanoutMin` 大于 `preheatFanout` | 期望下限超过上限 | CRD 准入拒绝 |

## 外部依赖与代码锚点

| 锚点 | 行为 | 位置 |
|---|---|---|
| 集群运行时配置载体 | `traincache-config` 的 22 个键 | controller/deploy/agent/configmap.yaml:107-129 |
| 调度器配置载体 | `schedulerScoreTTL` 与 `schedulerLogLevel` | controller/deploy/scheduler/kube-scheduler-config.yaml:29-31 |
| checkpointd 镜像载体 | `checkpointImage` 的取值 | controller/deploy/webhook/checkpoint-image.yaml:15-16 |
| Agent 环境变量注入 | 12 个 `TRAINCACHE_*` 环境变量与两个 Secret 引用的注入位置 | controller/deploy/agent/daemonset.yaml:44-117 |
| 网关环境变量注入 | 源站参数与网关参数的注入位置，含两个 Secret 引用 | controller/deploy/gateway/deployment.yaml:44-99 |
| 控制面环境变量注入 | controller-manager 的 6 个 `configMapKeyRef` | controller/deploy/manager/deployment.yaml:38-73 |
| webhook 镜像注入 | `CHECKPOINT_IMAGE` 的 `configMapKeyRef` | controller/deploy/webhook/deployment.yaml:36-41 |
| scheduler 环境变量注入 | `SCHEDULER_SCORE_TTL` 与 `CONTROLLER_LOG_LEVEL` | controller/deploy/scheduler/deployment.yaml:138-147 |
| Agent 默认值与读取 | 默认值常量、`TRAINCACHE_*` 环境变量名、热度十一项默认值 | agent/svc/config.go:23-78、agent/svc/config.go:96-109、agent/svc/config.go:289-304 |
| Agent 淘汰策略与预取提前量 | `TRAINCACHE_EVICT_POLICY` 与 `TRAINCACHE_PREFETCH_LOOKAHEAD` 的读取 | agent/svc/assemble.go:34-38 |
| 控制面默认值与读取 | 环境变量名与默认值 | controller/internal/config/config.go:19-59 |
| 网关默认值与读取 | 环境变量名、默认值与配置结构体字段 | gateway/internal/config/config.go:19-45、gateway/internal/config/config.go:47-66 |
| 网关缓存根目录 | 代码常量 `/var/lib/traincache-gateway/cache` | gateway/internal/cache/layout.go:26-27 |
| chart 配置托管 | `config` 22 项与 `schedulerConfig` 2 项 | chart/traincache/values.yaml:96-125 |
| chart ConfigMap 渲染 | `config` 逐项渲染成 ConfigMap | chart/traincache/templates/agent-configmap.yaml:107-110 |
| chart 调度器 ConfigMap 渲染 | 两个键的渲染 | chart/traincache/templates/scheduler-configmap.yaml:29-31 |
| chart checkpointd 镜像渲染 | `checkpointImage` 的渲染 | chart/traincache/templates/webhook-checkpoint-image.yaml:15-16 |
| DataSet 字段 | `spec` 里的九个字段与必填项 | controller/config/crd/bases/traincache.io_datasets.yaml:106-195 |
| WarmupTask 字段 | `spec` 里的字段、必填项与 `preheatFanoutMin` 的准入规则 | controller/config/crd/bases/traincache.io_warmuptasks.yaml:49-362 |
| 落位门禁 | 三张 ConfigMap 与五份工作负载清单的引用校验 | hack/verify-config-placement.sh:17-28 |
| 发布器命令行参数 | `trainpublish` 的 flag 定义与环境变量兜底 | core/cmd/trainpublish/main.go:86-97 |
| 操作者命令行参数 | `--endpoint` 与 `--controller` 的定义 | agent/cmd/traincache/main.go:101-102 |
| 控制面地址解析 | `TRAINCACHE_CONTROLLER_ENDPOINT` 与集群内默认地址 | agent/cmd/traincache/resolve.go:22-25 |
| scheduler 评分日志 | `scheduler score` 与 `scheduler score rejected` 两行日志的字段 | controller/internal/scheduler/plugin.go:138-151 |
| e2e 日志断言 | 断言 `scheduler score` 行与注解键 | controller/e2e/run.sh:631-632 |

## 日志

scheduler 插件在每次打分决策打一行 `scheduler score`，注解非法被拒时打一行 `scheduler score rejected`。`scheduler score` 行只在 `schedulerLogLevel` 取 `debug` 时输出，`scheduler score rejected` 行按 warn 级别输出。

| 打点位置 | 级别 | 字段 |
|---|---|---|
| 每次打分决策 | debug | `pod`、`node`、`annotation_key`、`score`、`stale` |
| 注解非法被拒 | warn | `pod`、`node`、`annotation_key`、`err` |

| 字段 | 含义 | 取值 |
|---|---|---|
| `pod` | 目标训练 Pod | `<namespace>/<name>` |
| `node` | 候选节点 | 节点名 |
| `annotation_key` | 读取节点分数的注解键 | `CONTROLLER_SCORE_ANNOTATION` 的取值，默认 `traincache.io/node-scores` |
| `score` | 归一化前的节点分数 | 整数 |
| `stale` | 注解里的分数是否过期 | 布尔 |
| `err` | 拒绝原因 | 错误文本 |

日志内容不改变业务行为。
