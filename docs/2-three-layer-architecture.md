## 层1 k8s control plane

DataSet 声明数据子集与消费顺序提示，WarmupTask 记录每个 Pod 的预热节点和窗口。Controller 调谐两种 CRD，通过 gRPC 向节点 Agent 下发块引用，读取 Agent 回报的就绪进度。

### 筛选与预热

Controller 根据节点资源、健康、数据可达性和 Job 亲和性筛出候选节点。预热按 Job 消费顺序发送块引用，以启动窗口为高优先级，其余块进入低优先级队列。Agent 校验并持久化块后，就绪计数才增加。

启动窗口由 `startupWindowBytes` 推导块数，默认 536870912 字节；`maxFillFraction` 默认 0.125，限制全部 Pod 窗口占缓存容量的比例。候选节点的选择与预热随 Job 提交开始，训练中的消费顺序由后续订单更新。

### 门控与评分

webhook 给带 `traincache.io/warmup=enabled` 标签的 Pod 添加 SchedulingGate，名称默认 `traincache.io/warmup`。Gate 存在时 Pod 保持 Pending。

`controller/internal/gate/gate.go` 按固定顺序判定：先检查绝对超时 `TMax`，再检查每个 Pod 是否至少有一个候选节点达到启动窗口整数阈值，最后检查边际收益。超时返回 `Degraded` 与 `tmax_exceeded`；全部达标返回 `Released` 与 `all_pods_ready`；首批达标后，剩余 Pod 的缺口大且就绪斜率低于阈值时返回 `Released` 与 `marginal_gain_insufficient`；其余保持 `Hold`。

Scheduler 读取 Controller 写入的节点分数，用全局位置衰减就绪度选择节点。分数覆盖启动窗口与后续消费位置，窗口外按距离衰减并设置截断。预热超时或评分缺失时按调度降级路径处理。

### 训练阶段

启动预取使用 SchedulingGate 阻塞调度，超时移除 Gate。训练中 Agent 持续预取，缓存压力超过窗口容量一半时该订单降级为按需回源。阶段切换由 DataLoader 钩子的新订单或 stage_switch 事件触发，Agent 替换消费顺序并重新计算预取前沿。

## 层2 节点层

Agent 以 DaemonSet 每节点运行一个实例，持有本地 CAS、下载器、索引 Catalog、预取器、订单发现与指标。Controller 的预热指令进入 P0 队列，训练订单进入持续预取队列；相同块合并在途请求，本地命中时不再访问源站。

Agent 将块写入 `/var/cache/traincache`，训练 Pod 以只读 hostPath 挂载同一目录。训练进程直接读本地盘与 page cache，Agent 不参与训练读 I/O；实际消费信号由 DataLoader 钩子旁路采集。

默认 `TRAINCACHE_PREFETCH_LOOKAHEAD=16`。订单包含的 `PrefetchChunks` 决定首批优先级窗口，缺省使用 lookahead。阶段切换事件不带 dataset 时，Agent 以最近成功安装的订单补齐归属。

下载器默认把每块拆成四条 Range GET。`core/objectstore/store.go` 的 `RangeStore.GetRange` 使用闭区间 `[start,end]`，`agent/svc/assemble.go:170-173` 默认启用该路径；后端只实现整对象 Get 时退回整对象读取。

## 层3 数据源

数据源为 S3 兼容对象存储，本地演练使用 MinIO，集群外可接 COS、OSS 或 S3。索引对象与数据块放在同一桶，CURRENT 通过源站条件写提交。

合并回源网关默认关闭。`agent/svc/assemble.go:109-120` 仅在 `TRAINCACHE_GATEWAY_ENDPOINT` 非空时构造网关后端。`agent/svc/backend.go:49-128` 将 `GetObject` 与 `GetRange` 路由到网关，其余方法直连源站。

网关不可用、传输失败或超时时，Agent 进入退避并周期性探测恢复。未向调用方写出字节的请求可同次直连源站，已写出字节则返回错误。写请求不经过网关，CURRENT 的 `PutIfMatch` 直接提交源站。

## 数据面约定

训练读路径使用 `/var/cache/traincache` 下的本地块和内核 page cache。Agent 只承担回源、校验、持久化与预取，消费进程不经过 Agent 的读取接口。缓存未命中时由 Agent 补块，预取进度只影响等待时间。
