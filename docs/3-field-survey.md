# Fluid 与 JuiceFS 机制现勘报告

Fluid 1.1.0-alpha.9 与 JuiceFS CE 1.3.0 的实测组合未联动预热与调度，也未按训练阶段或消费顺序自动预取。训练 Pod 的 webhook 注入 diff 为零，挂载由 CSI 完成；手动 DataLoad 与 `juicefs warmup` 可用。结论受版本、数据集和 page cache 混杂约束。

## 环境与证据

| 组件 | 版本与形态 | 证据 |
|---|---|---|
| kind | 3 节点，Kubernetes v1.37.0，containerd 2.3.4 | `kubectl-get-nodes.txt`、`kind-repair-log.txt` |
| Fluid | chart 1.1.0-alpha.9，APP VERSION 1.1.0-36f0467 | `fluid-version.txt`、`fluid-install-helm.txt` |
| Fluid 组件 | dataset-controller、juicefsruntime-controller、fluid-webhook、fluidapp-controller、fluid-csi 均 Running | `fluid-pods-after-reinstall.txt` |
| JuiceFS 客户端 | CE 1.3.0，mount 镜像 `ce-v1.3.0` | `standalone-baseline-clean.txt`、`juicefsruntime-log-3epoch.txt` |
| JuiceFSRuntime | `jfsdemo`，`/dev/shm`，MEM，quota 1Gi | `jfsruntime-describe.yaml` |
| 元数据 | redis:7-alpine 单实例，AOF 未开 | `fluid-install-helm.txt`、`import-pod.log` |
| 对象存储 | MinIO latest，`train-data`，16×约126MiB tar，约2.0GiB | `kind-repair-log.txt` |
| 训练 Pod | busybox `train-demo`，三 epoch 换序读 | `train-pod-3epoch.log` |

证据文件均位于 `../survey/evidence/`。镜像经宿主机预拉后 `kind load` 入集群；Fluid 使用离线 chart 安装，启用 `runtime.juicefs.enabled=true`。

裸对象先写入 MinIO，再由 `juicefs sync` 导入 JuiceFS 文件系统。该客户端已移除 `juicefs import`，导入通过 `jfs://` 目标完成。

## webhook 与挂载

`pod-before-injection.yaml` 与 `pod-after-injection.yaml` 的对比结果为：FUSE sidecar 零注入，nodeAffinity 与 nodeSelector 零注入，仅有 Kubernetes 默认字段。Pod 内只有一个 busybox 用户容器。

Fluid CSI node plugin 与每节点一个的 `jfsdemo-fuse` Pod 完成挂载，训练 Pod 通过 PVC 看到普通 volumeMount。`runtime-status.txt` 记录 `status.cacheAffinity`：worker 标签为 `fluid.io/f-default-jfsdemo=true`，策略为 `preferredDuringSchedulingIgnoredDuringExecution`，weight 100，required 为空；该偏好未写入训练 Pod。

这是 1.1.0-alpha.9 与 JuiceFSRuntime 组合的实测结果。Fluid 文档描述其他版本、Runtime 与场景的注入行为，不能替代本装置的 Pod diff。

## Pod 调度与 DataLoad

`timeline-notes.txt` 记录 creationTimestamp、PodScheduled 与 startTime 均为 08:33:39Z。Pod 创建后立即调度到 `traincache-worker` 并启动，DataLoad 在之后手动创建。

调度器未消费块级预热进度。该装置中数据已导入文件系统，冷读由 FUSE 读取承担。

## warmup 与污染异常

`dataload-timing.txt` 记录 10:00:11 开始的 warmup 为 0 files (0 B)，同文件注明当时 MinIO 中只有裸对象，数据未导入 JuiceFS。`import-pod.log` 记录 08:13:35 开始的 sync，因此首次 warmup 空结果与数据导入时序一致。

`import-pod.log:6` 的源 URI 为 `minio://.../train-data//train-data/`，重复路径把 JuiceFS 自身数据块镜像进文件系统。校验发现 548 个文件、3.95GiB，其中 16 个 tar 约 1.97GiB，其余为 `traincache-demo/chunks/`。污染 warmup 的 548 files (3.9GiB) 仅作为异常记录，基线使用删除该目录后重建空缓存的干净数据。

DataLoad 在 warmup 为空后仍以 Complete 结束，见 `dataload-status.txt`。warmup 结果需要结合文件系统内容与导入日志判读。

## 三 epoch 换序读

`train-demo` 对 16 个 tar 逐个读取，每 epoch 约2.0GiB。E0 升序，E1 使用 `random.Random(17)` 置换，E2 使用 `random.Random(42)` 置换；实际读序与脚本一致。

观测窗口为 13:26:15Z 至 13:29:20Z。切换点 A 为 13:27:18.797Z 冷启动；B 为 13:27:19.704Z，E0 到 E1；C 为 13:27:19.894Z，E1 到 E2。

| 观测 | 结果 | 证据 |
|---|---|---|
| 客户端与预热日志 | A 点读前无自动预热；B、C 点 warmup/prefetch 关键词零命中，miss 不增长 | `fluid-runtime-log-3epoch.txt`、`juicefsruntime-log-3epoch.txt` |
| Dataset cached | B 点后两次采样为空；A 点后首次非空为 13:28:11Z 采样的 54.44MiB，晚于 13:27:20.074Z 读完 | `dataset-status-samples.yaml` |
| UFS 流量 | E0 冷读增加 2,123,741,306B；B、C 点无批量增量 | `minio-traffic-counters.txt` |

E0 耗时 0.90s；E1 约0.19s、E2 约0.18s，均命中 page cache，UFS 零流量。三个切换点与三个观测点全部被动，未发现超前于读取的自动预取。窗口外手动 DataLoad 可预热整卷 19 files (2.0GiB)，耗时 1.0656s；两分片子集 253MiB，耗时 126.7ms，见 `dataload-manual-check.txt`。

## 证据强度与限制

日志级证据较强：读前零预热动作、关键词零命中、miss 全部随 E0 读取产生。UFS 观测受 page cache 削弱，热 epoch 未激励缓存 miss；同节点手动预热的流量也不经过跨节点 eth0。Dataset cached 首次更新晚于读取属于弱佐证，该字段存在统计滞后。

节点 `/dev/shm` 只有64MB，客户端将 1GiB 声明容量调整为 60,397,976B，约57.6MiB，装不下单个126MiB分片，见 `fluid-runtime-log-3epoch.txt`。kind 内网直连 MinIO 使冷读达到约1.9GB/s，压缩了冷热差。

## JuiceFS CE 裸挂载基线

`../survey/manifests/jfs-standalone.yaml` 直接挂载同一文件系统，不经过 Fluid。`standalone-baseline-clean.txt` 使用干净16分片与空缓存重测。

| 项 | 结果 |
|---|---|
| 客户端 | juicefs 1.3.0+2025-07-03.30190ca1 |
| 挂载 | metaurl 指向集群 redis；`--cache-dir /cache --cache-size 3072` |
| 冷读 | 947 ms |
| warmup | 16 files (2.0GiB)，588 ms |
| 热读 | 166 ms |
| 缓存占用 | 2.0G |

旧 `standalone-baseline.txt` 的 1037ms、1193ms、354ms 与2.9G来自3.9GiB污染数据，只保留为异常记录。

## 能力边界

| 项目 | 开源 Fluid 与 JuiceFS CE 实测 | 商业产品文档记录 |
|---|---|---|
| 缓存亲和 | `status.cacheAffinity` 为软偏好，未注入 Pod | ACK ack-fluid 记录亲和感知调度与多级亲和 |
| 预热 | DataLoad 与 `juicefs warmup` 手动可用 | ACK 记录 Once/Cron DataLoad；JuiceFS EE 记录缓存组 warmup |
| 块级门控 | 未见 SchedulingGate 或块级就绪度 | 未取得可复核仓库来源 |
| 阶段感知 | 三 epoch 实验未见自动预取 | 未取得可复核仓库来源 |
| 分布式缓存 | CE 只有本地缓存 | JuiceFS EE 文档记录缓存组、IORPC 与 RDMA |
| 加速运行时 | Fluid 提供开源 Runtime | ACK ack-fluid 与 JuiceFS EE 的具体运行时未实测 |

ACK ack-fluid 与 JuiceFS EE 一列均为文档级未实测记录。仓库内没有其部署清单、版本锁或运行证据，不用于实测对比；其具体版本能力不进入结论。

现勘支持的缺口是：该开源组合缺少 Job 子集到候选节点预热、块级就绪度门控与调度放行的联动，也缺少从消费顺序或阶段切换到持续预取的接续。缓存亲和停留在节点是否具备 worker 的二值状态，未表达 Job 所需块的完成比例。
