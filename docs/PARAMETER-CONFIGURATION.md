# 参数配置
参数按落位对象分三层。

| 层 | 落位对象 | 生效方式 |
|---|---|---|
| 集群运行时 | ConfigMap `traincache-config`、ConfigMap `traincache-scheduler-config`、ConfigMap `traincache-checkpoint-image`、Secret `traincache-objstore`、五份工作负载清单 | 改 ConfigMap 或 Secret 后重启读取它的工作负载，改资源直接 apply |
| 数据集 | `trainpublish` 参数、DataSet CRD | 发布新快照，DataSet 重新 apply |
| 训练任务 | WarmupTask CRD | 重新 apply，`dataSetRef` 与 `podCount` 不可改 |

## ConfigMap traincache-config
文件 `controller/deploy/agent/configmap.yaml`，namespace `traincache`，22 个键。

| 键 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `cacheCapacityBytes` | 字节数字符串 | `"0"` | 节点本地缓存字节上限，`0` 关闭字节维度、只按磁盘水位（80% 触发、90% 紧急）淘汰；Agent 与 manager 读取，manager 用它算 `K_cache`，Agent 用它做订单预取降级判据（容量大于 0 且邻域预取窗口字节超过容量一半时该订单首批与邻域预取都不入队） |
| `prefetchLookahead` | 整数字符串 | `"16"` | 节点游标之后持续预取的块数，正整数；Agent 读取 |
| `evictPolicy` | 字符串 | `"heat"` | 淘汰顺序，取 `heat`、`lru`、`lfu`；非法值使 Agent 拒绝启动；DaemonSet 以 `TRAINCACHE_EVICT_POLICY` 注入 |
| `evictInterval` | duration | `"30s"` | 淘汰循环检查周期，需大于 0，非法值使 Agent 拒绝启动；DaemonSet 以 `TRAINCACHE_EVICT_INTERVAL` 注入，bench 的 evict-mix 族下发 `5s` |
| `datasetMetricsWhitelist` | 逗号分隔字符串 | `""` | 指标 `dataset` 标签保留原名的 DataSet 名单，为空时全部并入 `other`；只影响标签，不影响取数与缓存 |
| `startupWindowBytes` | 字节数字符串 | `"536870912"` | 启动窗口字节数，需大于 0；manager 读取，算式 `ceil(startupWindowBytes / chunkSize)` |
| `maxFillFraction` | 浮点字符串 | `"0.125"` | 全部 Pod 预热总量占缓存容量的上限，取值在 `(0,0.25]`；manager 读取 |
| `objstoreEndpoint` | 字符串 | 清单值 `"minio.minio.svc.cluster.local:9000"`，代码默认 `"127.0.0.1:9000"` | 源站端点，不带 scheme；Agent 与网关读取 |
| `objstoreBucket` | 字符串 | `"traincache"` | 单桶名，必须等于 `DataSet.spec.bucket`（`SubmitPreheat` 不带桶名）；Agent 与网关读取 |
| `objstoreSecure` | 布尔字符串 | `"false"` | `true`、`1`、`yes` 时用 HTTPS 连源站，其余取值走明文；Agent 与网关读取 |
| `objstoreCompression` | 布尔字符串 | `"false"` | 传输压缩开关，打开时 S3 客户端向源站声明 gzip、按原始字节算指纹；带 Range 的请求不参与协商；Agent 与网关读取 |
| `fetchRangeParallel` | 布尔字符串 | `"true"` | 每块拆成 4 条 Range GET 并行下载，关闭时每块一条整对象 GET；非法值使 Agent 拒绝启动 |
| `gatewayEndpoint` | 字符串 | `""` | 合并回源网关地址，形如 `traincache-gateway.traincache.svc.cluster.local:9413`，不带 scheme；空表示全部直连源站，非空时只有块 GET 走网关 |
| `gatewaySecure` | 布尔字符串 | `"false"` | Agent 到网关的 TLS 开关，取值独立于 `objstoreSecure` |
| `gatewayBucketConcurrency` | 整数字符串 | `"64"` | 网关到源站的并发下载上限，正整数，非法值使网关拒绝启动 |
| `gatewayBlockBufferBytes` | 字节数字符串 | `"10485760"` | 每个在途块的环形缓冲字节数，正整数，非法值使网关拒绝启动 |
| `gatewayCache` | 布尔字符串 | `"true"` | 网关磁盘缓存开关，`1`、`true`、`yes` 为开；只缓存 `<dataset>/blocks/` 前缀下带 Range 的块 GET，`CURRENT` 与 manifest 指针请求直连源站 |
| `gatewayCacheDatasetBytes` | 字节数字符串 | `"34359738368"` | 单个 dataset 在网关盘上的驻留上限，正整数；超出时先删该 dataset 里 mtime 最老的块 |
| `gatewayCacheTotalBytes` | 字节数字符串 | `"68719476736"` | 网关盘全局驻留上限，正整数且不小于 `gatewayCacheDatasetBytes`，否则网关拒绝启动；单 dataset 淘汰后仍超限时删最久未出现的 dataset 目录 |
| `controllerPollInterval` | duration | 清单值 `"1s"`，代码默认 `2s` | 轮询 Agent 进度的间隔；manager 读取 |
| `controllerScoreTTL` | duration | 清单值 `"10m"`，代码默认 `5m` | 节点分数有效期；manager 读取 |
| `gateNetworkBandwidthBytes` | 整数字符串 | `"0"` | 网络带宽上限，单位 bytes/sec，需不小于 0，负值使 controller 拒绝启动；`0` 关闭判断，非零时门控把 Agent 上报吞吐与该值的 0.8 倍比较 |

22 个键全部由同 namespace 的工作负载清单用 `configMapKeyRef` 引用（`configMapKeyRef` 是只在 Pod 自己 namespace 找对象的 env 引用方式）。缺任一被引用的键，该 Pod 停在 `CreateContainerConfigError`，不回退代码默认值。`hack/verify-config-placement.sh` 逐条校验五份清单的引用与 ConfigMap 的键、namespace 是否对应。

## Secret traincache-objstore
namespace `traincache`，由 Agent DaemonSet 与网关 Deployment 用 `secretKeyRef` 注入。

| 键 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `accessKey` | 字符串 | 空 | 源站静态 AK，环境变量 `TRAINCACHE_OBJSTORE_ACCESS_KEY`，Agent 与网关共用 |
| `secretKey` | 字符串 | 空 | 源站静态 SK，环境变量 `TRAINCACHE_OBJSTORE_SECRET_KEY`，Agent 与网关共用 |

节点需能访问对象存储，并带标签 `traincache.io/s3-access=true`；Controller 只在这个标签为 true 的节点里选预热目标，标签由管理员手工维护。

## ConfigMap traincache-scheduler-config
文件 `controller/deploy/scheduler/kube-scheduler-config.yaml`，namespace `kube-system`，同一对象里另有 `scheduler.yaml`（内联 KubeSchedulerConfiguration，挂进 Pod 后作为调度器配置）。scheduler 跑在 `kube-system`，读不到 `traincache` 里的 `traincache-config`，这两项因此放在本 namespace 的 ConfigMap 里。

| 键 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `schedulerScoreTTL` | duration | `"10m"` | scheduler 判定分数过期的有效期，代码默认 `5m`，必须与 `controllerScoreTTL` 同值 |
| `schedulerLogLevel` | 字符串 | `"debug"` | 注入 `CONTROLLER_LOG_LEVEL`；`debug` 时每个 (pod,node) 决策打一行 `scheduler score`，`controller/e2e/run.sh` 断言这行日志 |

## ConfigMap traincache-checkpoint-image
文件 `controller/deploy/webhook/checkpoint-image.yaml`，namespace `traincache`。

| 键 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `checkpointImage` | 字符串 | `ghcr.io/thewor1d877/traincache/traincache-checkpointd:v0.9.3` | 注入训练 Pod 的 checkpointd 镜像；发布清单由渲染脚本改成本次发布的 digest；Pod 注解 `traincache.io/checkpoint-image` 或用户自己的 ConfigMap 键覆盖它 |

## 工作负载资源
| 组件 | 清单 | chart values | requests | limits |
|---|---|---|---|---|
| controller-manager | `controller/deploy/manager/deployment.yaml` | `manager.resources` | 50m / 128Mi | 512Mi，无 CPU 上限 |
| webhook | `controller/deploy/webhook/deployment.yaml` | `webhook.resources` | 50m / 64Mi | 256Mi，无 CPU 上限 |
| kube-scheduler | `controller/deploy/scheduler/deployment.yaml` | `scheduler.resources` | 100m / 128Mi | 512Mi，无 CPU 上限 |
| traincache-agentd | `controller/deploy/agent/daemonset.yaml` | `agent.resources` | 100m / 256Mi | 4Gi，无 CPU 上限 |
| traincache-gateway | `controller/deploy/gateway/deployment.yaml` | `gateway.resources` | 100m / 256Mi | 1.5Gi，无 CPU 上限 |

Agent 缓存落在节点 hostPath `/var/cache/traincache`，不进容器内存，`limits.memory` 只限制 Agent 进程，缓存大小由 `cacheCapacityBytes` 与磁盘水位控制。网关缓存根目录 `/var/lib/traincache-gateway/cache` 是代码常量，清单只把卷挂到这条路径。

用 Helm 安装时资源、副本与两张 ConfigMap 都由 chart `chart/traincache` 的 `config`、`schedulerConfig`、各组 `resources` 托管，`helm upgrade` 应用；装完手工 patch 的 ConfigMap 或 Deployment 会被下次 upgrade 覆盖。ConfigMap 的值不热生效，改完 apply 再重启读取方：`kubectl apply -k controller/deploy`，然后 `kubectl -n traincache rollout restart ds/traincache-agentd deploy/traincache-controller-manager deploy/traincache-webhook deploy/traincache-gateway`，以及 `kubectl -n kube-system rollout restart deploy/traincache-scheduler`；单独 apply `controller/deploy/agent/daemonset.yaml` 时先 apply ConfigMap。

## Agent 代码默认键
这些键不出现在任何清单或 ConfigMap 里，取值只来自 `agent/svc/config.go`；热度与磁盘水位参数同样只在代码里有默认值。

| 键 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `TRAINCACHE_VERIFY` | 字符串 | `xxh3` | 校验级别，取 `xxh3` 或 `xxh3+sha256`，其他值拒绝启动 |
| `TRAINCACHE_CACHE_ROOT` | 路径 | `/var/cache/traincache` | 缓存根目录，须与 DaemonSet 的 hostPath 挂载一致 |
| `TRAINCACHE_GRPC_ADDR` | 地址 | `:9410` | Agent gRPC 监听地址，DaemonSet 的 `hostPort` 同值 |
| `TRAINCACHE_METRICS_ADDR` | 地址 | `:9411` | 指标监听地址，DaemonSet 的 `hostPort` 同值 |
| `TRAINCACHE_ORDERS_DIR` | 路径 | `/run/traincache/orders` | OrderSource ring 目录 |
| `TRAINCACHE_INDEX_REFRESH_INTERVAL` | duration | `5s` | 快照跟随刷新周期 |
| `TRAINCACHE_LOCAL_GC_INTERVAL` | duration | `10m` | 节点本地孤儿块副本清扫周期，任一数据集索引读不到或损坏时这一轮不删任何块，删除数计入指标 `traincache_gc_blocks_removed_total` |
| `TRAINCACHE_READ_STALL_MIN_WAIT_MS` | 整数 | `100` | `read_stall` 入直方图的最小等待毫秒，需大于 0 |
| `TRAINCACHE_READ_STALL_WINDOW_MS` | 整数 | `5000` | `read_stall` 归因关联窗口毫秒，以帧 `ts` 为中心前后各该值，非法值回退默认 |
| `TRAINCACHE_OBJSTORE_PROBE_CONDITIONAL_WRITE` | 布尔 | `false` | 启动时探测后端条件写；临时开启用 `kubectl -n traincache set env ds/traincache-agentd TRAINCACHE_OBJSTORE_PROBE_CONDITIONAL_WRITE=true`，下次 `kubectl apply -k controller/deploy` 会改回 |
| `TRAINCACHE_DEBUG_ADDR` | 地址 | `127.0.0.1:6060` | `/debug/loglevel` 监听地址，只接受回环地址，显式设为空关闭端点 |
| `TRAINCACHE_HEAT_DECAY_AGE` | duration | `24h` | 超过该年龄的记录直接衰减热度 |
| `TRAINCACHE_HEAT_DUMP_INTERVAL` | duration | `30m` | `heatmap.json` 的 dump 间隔 |
| `TRAINCACHE_HEAT_DECAY_INTERVAL` | duration | `24h` | 全体热度乘衰减因子的间隔 |
| `TRAINCACHE_HEAT_DECAY_FACTOR` | 比例 | `0.5` | 衰减因子，取值 `(0,1]` |
| `TRAINCACHE_HEAT_OPEN_BETA` | 比例 | `0.15` | 单次打开的热度增量系数，取值 `(0,1]` |
| `TRAINCACHE_HEAT_TOUCH_HALF_LIFE` | duration | `6h` | 新鲜度半衰期 |
| `TRAINCACHE_HEAT_CALIBRATE_WINDOW` | 整数 | `100` | 交叉校准滑动窗口，需大于 0 |
| `TRAINCACHE_HEAT_CALIBRATE_THRESHOLD` | 比例 | `0.8` | 匹配率低于该值触发重对齐，取值 `(0,1]` |
| `TRAINCACHE_HEAT_DISK_TRIGGER_PERCENT` | 百分比 | `80` | 磁盘利用率触发线，取值 0..100 |
| `TRAINCACHE_HEAT_DISK_DELTA_PERCENT` | 百分比 | `5` | 触发后 Sweep 的回落幅度，取值 0..100 |
| `TRAINCACHE_HEAT_DISK_CRITICAL_PERCENT` | 百分比 | `90` | 激进 Sweep 与告警触发线，取值 0..100 |

## 控制面参数
manager、webhook、scheduler 的取值来自 `controller/internal/config/config.go`；`traincache` 命令读操作者 shell 的环境变量，不写进清单，也不进 ConfigMap。

| 键 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `CONTROLLER_POLL_INTERVAL` | duration | `2s` | 轮询 Agent 进度的间隔；清单从 `controllerPollInterval` 注入 `1s` |
| `CONTROLLER_SCORE_TTL` | duration | `5m` | 节点分数有效期；清单从 `controllerScoreTTL` 注入 `10m` |
| `SCHEDULER_SCORE_TTL` | duration | `5m` | scheduler 判定分数过期的有效期；清单从 `schedulerScoreTTL` 注入 `10m` |
| `CONTROLLER_AGENT_PORT` | 整数 | `9410` | Controller 连接 Agent 的 gRPC 端口，须与 Agent 实际监听一致 |
| `CONTROLLER_AGENT_TIMEOUT` | duration | `5s` | 单次 Agent 调用超时 |
| `CONTROLLER_SCORE_ANNOTATION` | 字符串 | `traincache.io/node-scores` | 训练 Pod 上写节点分数的注解键，三端共用 |
| `CONTROLLER_GATE_NAME` | 字符串 | `traincache.io/warmup` | 调度门标记键，webhook、scheduler、训练 Pod 三端共用 |
| `CONTROLLER_MAX_CHUNKS` | 整数 | `10000000` | 单任务块数上限 |
| `CONTROLLER_LOG_LEVEL` | 字符串 | `info` | 取 `debug`、`info`、`warn`、`error`；scheduler 从 `schedulerLogLevel` 取 `debug` |
| `CONTROLLER_LEADER_ELECTION` | 布尔 | `false` | 多副本时开启 |
| `CONTROLLER_METRICS_ADDR` | 地址 | `:9412` | Prometheus 指标监听 |
| `CONTROLLER_HEALTH_ADDR` | 地址 | `:8081` | `healthz`、`readyz` 监听，探针按同名端口引用 |
| `CONTROLLER_WEBHOOK_ADDR` | 地址 | `:9443` | webhook server 监听，Service 443 转发到这里 |
| `CONTROLLER_NAMESPACE` | 字符串 | 空 | 只校验格式并记进启动日志；manager 始终 watch 全部 namespace，webhook 准入范围由 `objectSelector` 的 `traincache.io/warmup: enabled` 决定 |
| `CONTROLLER_DEBUG_ADDR` | 地址 | `127.0.0.1:6060` | `/debug/loglevel` 监听地址，只接受回环地址 |
| `CHECKPOINT_IMAGE` | 字符串 | 空 | 本次发布的 checkpointd 镜像；装配值来自 `traincache-checkpoint-image` 的 `checkpointImage`，为空时准入要求用户自供镜像 |
| `TRAINCACHE_CONTROLLER_ENDPOINT` | 地址 | `traincache-controller-manager.traincache.svc:9412` | CLI 按节点名解析 Agent 地址时访问的控制面地址，与 flag `--controller` 作用相同 |

## 数据集参数
一个桶只有一个块大小，记录在桶根 `_traincache/format.json`，内容形如 `{"version":1,"chunkSize":67108864}`。第一次往空桶发布时由 `trainpublish --chunk-size` 写入，默认 64 MiB；之后每次发布先读这个文件，不传 `--chunk-size` 就沿用，传不同的值直接失败。改块大小要清空桶重新发布或换桶；桶里已有数据但没有这个文件时，第一次发布显式传历史块大小。DataSet 字段都在 `spec` 下，改完重新 apply。

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `endpoint` | 字符串 | 无 | S3 兼容端点，须与 Agent 的 `objstoreEndpoint` 一致 |
| `bucket` | 字符串 | 无 | 桶名，须与 Agent 的 `objstoreBucket` 一致 |
| `datasetName` | 字符串 | 无 | 桶内前缀 `dataset/<name>/`，须与发布器的 `--dataset` 一致 |
| `secretRef` | 对象 | 无 | 同 namespace 的 Secret 名，该 Secret 含 `accessKey`、`secretKey` |
| `snapshotID` | 字符串 | 空 | 空表示当前 CURRENT，指定后固定读该快照 |
| `chunkSize` | 整数 | 无 | 必须等于桶的块大小 |
| `shards` | 数组 | 无 | 发布产物的分片列表，每项含 `name`、`count`、`lastChunkSize` |
| `accessibleNodeSelector` | 对象 | 空 | 在 `s3-access=true` 的节点里再收窄 |
| `shuffle` | 布尔 | `false` | 数据集是否支持 shuffle，只登记 |

手写 DataSet 后用 `trainpublish --dataset coco --bucket traincache --check-dataset coco-dataset.yaml` 校验 `datasetName` 与 `chunkSize`。发布器 flag、默认值与退出码在 `CLI-INTERFACE.md` 的 trainpublish 一节，与本文不重复。

## 训练任务参数
WarmupTask 字段都在 `spec` 下，标「必填」的没有默认值。

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `dataSetRef.name` | 字符串 | 必填 | 同 namespace 的 DataSet 名，创建后不可改 |
| `targetRef` | 对象 | 必填 | 目标工作负载，含 `apiVersion`、`kind`（`Job`、`StatefulSet`、`Pod`）、`name`，可选 `podLabelSelector` |
| `podCount` | 整数 | 必填 | 训练 Pod 数，取值 1..64，创建后不可改 |
| `preheatFanout` | 整数 | `2` | 每个 Pod 最多预热几个节点，CRD 最小 1；单候选节点时实际为 1；候选不足时排在前面的 Pod 取走节点，其余记 `MinUnmet`、预热块数为 0，门控按 `marginal_gain_insufficient` 提前放行 |
| `preheatFanoutMin` | 整数 | `1` | 每个 Pod 期望的预热节点数下限，不得超过 `preheatFanout`，实际不足时置 `MinUnmet` |
| `affinity` | 字符串 | 空 | 取 `Any`、`Pack`、`Spread`，只登记，不参与选节点 |
| `trainingType` | 字符串 | 必填 | 取 `epoch`、`shuffle`、`curriculum`、`static` |
| `podDetails[].index` | 整数 | 必填 | 0..podCount-1，须连续且不重复 |
| `podDetails[].resources` | 对象 | 必填 | 用于节点容量筛选的 requests |
| `podDetails[].initialConsumeFiles` | 字符串数组 | 空 | 本 Pod 依次消费的 tar 分片名，如 `shard-000.tar` |
| `podDetails[].k` | 整数 | `0` | 启动窗口块数，CRD 下限 0；`0` 或省略表示自动，显式值有效范围 1..该 Pod 的 `W_i`，超出时置 `Condition InvalidSpec=False` 并拒绝 |
| `gate.threshold` | 浮点 | 必填 | 就绪比例阈值，0..1 |
| `gate.gapMin` | 浮点 | 必填 | 边际收益差阈值，0..1 |
| `gate.slopeMin` | 浮点 | 必填 | 边际收益斜率阈值，每秒比例 |
| `gate.tMax` | duration | 必填 | 门控绝对超时 |
| `gate.minInterval` | duration | 必填 | 边际收益采样最小间隔 |
| `score.halfLife` | 浮点 | 必填 | 全局衰减评分半衰期，单位块 |
| `score.cutoff` | 整数 | 必填 | 截断距离，单位块；请求块数为 `min(max(K_i, score.cutoff), W_i)` |
| `candidate.requireReady` | 布尔 | `false` | 只选 Ready 节点 |
| `candidate.ignoreNoSchedule` | 布尔 | `false` | 忽略 NoSchedule 污点 |
| `candidate.minFreeDiskBytes` | 整数 | `0` | 候选节点最小剩余磁盘字节数 |

消费文件清单由 `podDetails[].initialConsumeFiles` 给出，块序按分片列出顺序展开，名字照抄 `spec.shards[].name`。全部 Pod 合起来必须覆盖全部分片、每个分片只出现一次；任一 Pod 缺失、写了未知分片、分片重复或没覆盖全部分片时，整组回退默认均分，`status.consumeOrderSource=Default`。`totalChunks < podCount` 时不回退，Controller 置 `Condition InvalidSpec=False` 并拒绝。`podDetails[].k` 为 0 或省略时，Controller 自动算每个 Pod 的 `K_i`。

| 符号 | 计算 |
|---|---|
| `W_i` | 该 Pod 实际分到的块数：填消费文件清单时为所列分片的块数之和，默认均分时为区间长度 |
| `K_window` | `ceil(startupWindowBytes / chunkSize)` |
| `K_cache` | `floor(cacheCapacityBytes × maxFillFraction / (podCount × chunkSize))` |
| `K_i` | `clamp(min(W_i, K_window, K_cache), 1, W_i)` |

`cacheCapacityBytes=0` 时不算 `K_cache`，取 `clamp(min(W_i, K_window), 1, W_i)`。Controller 把算出的 K 写回 `spec.podDetails[].k`，随后 Requeue，并发 Normal 事件 `KDefaulted`。例：8 MiB 块、1 GiB 缓存、1 个 Pod，`startupWindowBytes` 用默认 512MiB、`maxFillFraction` 用默认 0.125，得 `K_window=64`、`K_cache=16`，`W_0` 足够时 `K_0=16`。

显式填 `k` 时按填写值执行，不做钳制。全部 Pod 的实际请求块数合计超过 `cacheCapacityBytes × maxFillFraction` 时，Controller 发 Warning 事件 `KExceedsFillLimit`，任务照常执行。
