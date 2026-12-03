# TrainCache 介绍

TrainCache 为 Kubernetes 训练 Job 提供块级预热、调度门控、节点评分与训练中的持续预取。数据源是 S3 兼容对象存储，训练进程通过 hostPath 读取本地缓存与内核 page cache。

## 调度与训练两段数据流

Job 提交后，DataSet 声明数据子集，WarmupTask 记录 Pod 的候选节点与启动窗口。Controller 向候选节点 Agent 下发块级预热指令，根据已校验并持久化的块数决定 SchedulingGate 放行或超时降级。Scheduler 用带位置衰减的节点就绪度评分选择落点。

Pod 启动后，DataLoader 钩子通过 Unix Socket 上报实际消费块和阶段切换。Agent 按消费游标预取后续块，默认邻域为 16 块；epoch、shuffle 或 curriculum 切换时安装新顺序。缓存未命中时由 Agent 回源，预取降级不改变读取正确性。

## 代码与部署形态

Controller、Scheduler、webhook 和 Agent 分进程运行；Agent 以 DaemonSet 部署。S3 客户端使用 minio-go，源站与合并回源网关分别配置。

网关默认关闭。配置 `TRAINCACHE_GATEWAY_ENDPOINT` 后，Agent 的 `GetObject` 与 `GetRange` 路由到网关；网关不可用且未写出字节时同次直连源站。`Put`、`Delete`、`GetETag`、`PutIfMatch`、`List` 始终直连源站，快照 CURRENT 由源站条件写提交。

下载器默认将每块拆成四条 Range GET 并行读取。条件写探测默认关闭；指标 `traincache_objectstore_conditional_write_supported=0` 在未开启探测时也成立。

## Fluid 与 JuiceFS 实测边界

Fluid 的缓存亲和是粗粒度二进制加事后注入。Pod 引用 Dataset A，节点上有 A 的 Runtime 就加分，没有就不加分。这层判定只依据节点上是否存在这个 Dataset 的 runtime 或缓存，缓存了多少比例、哪些块参与加分都不进这个判定。

亲和注入发生在 Pod 创建之后，由 webhook 往 spec 里加 nodeAffinity。Pod 自带 affinity 或 nodeSelector 时跳过注入。

预热与调度互盲。DataLoad 拿不到调度信息，不知道哪个 Job 需要哪些分片，手动拉取只能拉全量。webhook 注入亲和时只检查节点上有没有 Runtime，不检查这个 Dataset 的数据拉了多少、拉了哪几块，Job 可能被派到 Runtime 开着但数据只拉了 10% 的节点。

工业方案的预热针对整个 Dataset 或某个 prefix，不针对具体 Job 要读的那几个分片。预热是独立、手动创建的 CRD，调度不按 DataLoad 的块级进度门控。

JuiceFS 社区版只有单机本地缓存，分布式缓存组（一致性哈希环、peer 间共享块）、IORPC、RDMA 都是企业版能力。社区版在本地缓存模式里能完成裸挂载的冷读、warmup 与热读。

kind 集群上 Fluid 1.1.0-alpha.9 与 JuiceFS CE 1.3.0 的实测结果是 webhook 对训练 Pod 零注入，没有 FUSE sidecar、nodeAffinity 或 nodeSelector。挂载由 Fluid CSI 与节点上的 FUSE Pod 完成，缓存亲和偏好留在 `JuiceFSRuntime.status.cacheAffinity`，没有写进训练 Pod。

三 epoch 换序读实验中，三个切换点都没有超前于读取的自动预取。结论只覆盖这组版本与场景，Fluid 文档描述的其他 Runtime 与场景的注入行为未实测。

ACK ack-fluid 与 JuiceFS EE 的缓存组、亲和调度和定时 DataLoad 只有文档级记录，仓库里没有部署清单、版本锁与运行证据，不进实测对比。

