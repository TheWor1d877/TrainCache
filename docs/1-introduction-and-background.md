## TrainCache 介绍

TrainCache 为 Kubernetes 训练 Job 提供块级预热、调度门控、节点评分与训练中的持续预取。数据源是 S3 兼容对象存储，训练进程通过 hostPath 读取本地缓存与内核 page cache。

### 调度与训练两段数据流

Job 提交后，DataSet 声明数据子集，WarmupTask 记录 Pod 的候选节点与启动窗口。Controller 向候选节点 Agent 下发块级预热指令，根据已校验并持久化的块数决定 SchedulingGate 放行或超时降级。Scheduler 用带位置衰减的节点就绪度评分选择落点。

Pod 启动后，DataLoader 钩子通过 Unix Socket 上报实际消费块和阶段切换。Agent 按消费游标预取后续块，默认邻域为 16 块；epoch、shuffle 或 curriculum 切换时安装新顺序。缓存未命中时由 Agent 回源，预取降级不改变读取正确性。

### 代码与部署形态

Controller、Scheduler、webhook 和 Agent 分进程运行；Agent 以 DaemonSet 部署。S3 客户端使用 minio-go，源站与合并回源网关分别配置。

网关默认关闭。配置 `TRAINCACHE_GATEWAY_ENDPOINT` 后，Agent 的 `GetObject` 与 `GetRange` 路由到网关；网关不可用且未写出字节时同次直连源站。`Put`、`Delete`、`GetETag`、`PutIfMatch`、`List` 始终直连源站，快照 CURRENT 由源站条件写提交。

下载器默认将每块拆成四条 Range GET 并行读取。条件写探测默认关闭；指标 `traincache_objectstore_conditional_write_supported=0` 在未开启探测时也成立。

### Fluid 与 JuiceFS 实测边界

现勘使用 Kubernetes v1.37.0、Fluid 1.1.0-alpha.9 与 JuiceFS CE 1.3.0，数据为 16 个约 126MiB 的 tar 对象，合计约 2.0GiB。

该组合的 webhook 对训练 Pod 零注入，未增加 FUSE sidecar、nodeAffinity 或 nodeSelector。挂载由 Fluid CSI 与节点上的 FUSE Pod 完成；`JuiceFSRuntime.status.cacheAffinity` 记录 `preferredDuringSchedulingIgnoredDuringExecution`、weight 100、required 为空，未写入训练 Pod。这一结果描述实测版本；Fluid 文档还描述其他 Runtime 与场景的注入行为。

Pod 创建、调度和容器启动均发生在 08:33:39Z。DataLoad 在之后手动执行，调度器不读取块级预热进度。三 epoch 换序读实验中，三个切换点的客户端日志、Dataset cached 字段和 UFS 流量均未出现超前于读取的自动预取。热 epoch 命中 page cache，流量观测的区分力受限，自动预取缺失的日志证据更强。

JuiceFS CE 1.3.0 在本地缓存模式下完成裸挂载冷读、warmup 与热读。ACK ack-fluid 与 JuiceFS EE 的缓存组、亲和调度和定时 DataLoad 只保留文档级能力记录，没有该仓库内的实测证据。

### 设计与验证入口

`2-three-layer-architecture.md` 描述控制面、节点 Agent 与数据源的当前接口；`3-field-survey.md` 给出现勘版本、实验读数与证据强度；`0-cloud-object-storage-deployment.md` 保留源站、网关、Secret、webhook 与验收配置。

训练读取使用本地盘，验证可在 CPU 训练循环中完成。epoch 是 Pod 内消费阶段，阶段切换进入节点内预取策略。
