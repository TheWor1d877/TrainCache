# Fluid 与 JuiceFS 机制现勘报告

Fluid 1.1.0-alpha.9 与 JuiceFS CE 1.3.0 在 kind 集群上的组合没有把预热进度接入调度，也没有按训练阶段或消费顺序自动预取数据。训练 Pod 的 webhook 注入 diff 为零，挂载由 CSI 完成；手动 DataLoad 与 `juicefs warmup` 可用。实测结论受版本、数据集与操作系统页缓存三项限制。

## 环境与证据

| 组件 | 版本与形态 | 证据 |
|---|---|---|
| kind | 3 节点，Kubernetes v1.37.0，containerd 2.3.4 | `kubectl-get-nodes.txt` |
| Fluid | chart 1.1.0-alpha.9，APP VERSION 1.1.0-36f0467；dataset-controller、juicefsruntime-controller、fluid-webhook、fluidapp-controller、fluid-csi 均 Running | `fluid-version.txt`、`fluid-pods-after-reinstall.txt` |
| JuiceFS 客户端 | CE 1.3.0，mount 镜像 `ce-v1.3.0` | `kind-repair-log.txt`、`standalone-baseline-clean.txt` |
| JuiceFSRuntime | `jfsdemo`，`/dev/shm`，MEM，quota 1Gi | `jfsruntime-describe.yaml` |
| 元数据与对象存储 | redis:7-alpine 单实例，AOF 未开；MinIO 单实例，`train-data`，16 个 tar 合计约 2.0GiB | `import-pod.log`、`kind-repair-log.txt` |
| 训练 Pod | busybox `train-demo`，三 epoch 换序读 | `train-pod-3epoch.log` |

证据文件位于 `../survey/evidence/`，装置清单位于 `../survey/manifests/`。裸对象先写入 MinIO，再由 `juicefs sync` 导入 JuiceFS 文件系统。

## webhook 注入前后 diff 与挂载

训练 Pod 的注入 diff 为零：FUSE sidecar 容器、nodeAffinity、nodeSelector 在注入前后都没有出现，用户容器保持 1 个 busybox（`pod-before-injection.yaml`、`pod-after-injection.yaml`）。两份 Pod YAML 的其余差异只有 Kubernetes 默认字段与创建后回填的 status。

挂载由 Fluid 的 CSI node plugin（每节点一个）与消费节点上的 `jfsdemo-fuse` Pod 完成，训练 Pod 通过 PVC 看到普通 volumeMount。

`JuiceFSRuntime.status.cacheAffinity` 以软偏好给出缓存亲和：标签 `fluid.io/f-default-jfsdemo`，策略 `preferredDuringSchedulingIgnoredDuringExecution`，weight 100，required 段为空（`runtime-status.txt`）。该偏好没有写入训练 Pod。以上注入结论覆盖 Fluid 1.1.0-alpha.9 与 JuiceFSRuntime 组合。

## 调度与预热

训练 Pod 创建后立即调度到 `traincache-worker` 并启动，DataLoad 对象在 Pod 启动之后手动创建（`timeline-notes.txt`）。调度器没有消费块级预热进度；该装置中数据已经导入文件系统，冷读由 FUSE 读取承担。

| 观测项 | 结果 | 证据 |
|---|---|---|
| 首次 DataLoad 预热 | 0 files (0 B)，发生在数据导入 JuiceFS 之前 | `dataload-timing.txt`、`import-pod.log` |
| 污染来源 | 源 URI 里 `train-data` 出现两次，sync 把 JuiceFS 自身的数据块镜像进文件系统 | `import-pod.log` |
| 导入校验 | 548 个文件、3.95GiB，其中 16 个 tar 合计 1.97GiB，其余为 `traincache-demo/chunks/` 目录里的分块文件 | `import-pod.log` |
| 受污染目录预热 | 548 files (3.9GiB)，只作异常记录；基线改用删除该目录后重建的空缓存 | `standalone-baseline.txt` |
| DataLoad 终态 | 预热返回空集后仍以 Complete 结束 | `dataload-status.txt` |
| 手动 DataLoad 预热 | 整卷 19 files (2.0GiB)，耗时 1.0656 s；两分片子集 253MiB，耗时 0.1267 s | `dataload-manual-check.txt` |

预热结果需要结合文件系统内容与导入日志判读。

## 三 epoch 换序读

训练 Pod 逐个读取 16 个 tar，每个 epoch 的读取量约 2.0GiB。E0 按文件名升序，E1 与 E2 分别用 `random.Random(17)`、`random.Random(42)` 置换文件名，日志里的实际读序与置换结果一致（`train-pod-3epoch.log`）。观测窗口为 2026-10-13T13:26:15Z 至 2026-10-13T13:29:20Z。

三个切换点是 A 训练 Pod 冷启动 2026-10-13T13:27:18.797Z、B E0 到 E1 2026-10-13T13:27:19.704Z、C E1 到 E2 2026-10-13T13:27:19.894Z。

| 观测 | 结果 | 证据 |
|---|---|---|
| 客户端与预热日志 | A 点读前无自动预热；B、C 点 warmup/prefetch 关键词零命中，miss 不增长 | `fluid-runtime-log-3epoch.txt`、`juicefsruntime-log-3epoch.txt` |
| Dataset cached | B 点之后 13:27:20Z 至 13:28:01Z 的 5 次采样为空；首次非空是 13:28:11Z 采样的 54.44MiB，晚于读完时刻 13:27:20.074Z | `dataset-status-samples.yaml` |
| UFS 流量 | E0 冷读增加 2,123,741,306B；B、C 点无批量增量 | `minio-traffic-counters.txt` |

三个 epoch 的读取耗时分别为 E0 约 0.90 s、E1 约 0.19 s、E2 约 0.18 s（`train-pod-3epoch.log`）。后两个 epoch 命中操作系统页缓存，UFS 零流量。三个切换点与三个观测点的判定都是被动，窗口内没有超前于读取的自动预取。

## 证据强度与限制

日志级证据较强：读取前没有预热动作，warmup 与 prefetch 关键词在窗口内零命中，块缺失全部由 E0 冷读产生。

UFS 流量观测被操作系统页缓存削弱，热 epoch 没有产生缓存缺失；同节点的手动预热流量也不经过跨节点 eth0。kind 内网直连 MinIO，冷读速率约 2.4GB/s，冷热 epoch 的耗时差受这一带宽水平限制。

Dataset 的 cached 字段首次非空晚于读完时刻，属弱佐证，该字段的统计存在滞后。

节点的 `/dev/shm` 只有 64MiB，客户端把 1GiB 声明容量调整为 60,397,976B，约 57.6MiB，装不下单个 126MiB 分片（`fluid-runtime-log-3epoch.txt`）。

## JuiceFS CE 裸挂载基线

裸挂载对照组不经 Fluid，直接用 `juicefs mount` 挂同一文件系统（`../survey/manifests/jfs-standalone.yaml`），干净基线删除 `traincache-demo` 目录后重建空缓存重新测量，客户端为 juicefs 1.3.0+2025-07-03.30190ca1。

| 项 | 结果 | 证据 |
|---|---|---|
| 挂载参数 | metaurl 指向集群 redis，`--cache-dir /cache --cache-size 3072` | `../survey/manifests/jfs-standalone.yaml` |
| 冷读耗时 | 0.947 s | `standalone-baseline-clean.txt` |
| 预热结果 | 16 files (2.0GiB)，耗时 0.588 s | `standalone-baseline-clean.txt` |
| 热读耗时 | 0.166 s | `standalone-baseline-clean.txt` |
| 缓存占用 | 2.0GiB | `standalone-baseline-clean.txt` |

旧基线 `standalone-baseline.txt` 的冷读 1.037 s、预热 1.193 s、热读 0.354 s 与缓存占用 2.9GiB 来自 3.9GiB 污染数据，只作异常记录。

## 能力边界

| 项目 | 开源 Fluid 与 JuiceFS CE 实测 | 商业产品文档记录 |
|---|---|---|
| 缓存亲和 | `JuiceFSRuntime.status.cacheAffinity` 为软偏好，未注入 Pod | ACK ack-fluid 记录亲和感知调度与多级亲和 |
| 预热 | DataLoad 与 `juicefs warmup` 手动可用 | ACK 记录 Once/Cron DataLoad；JuiceFS EE 记录缓存组 warmup |
| 块级门控 | 未见 SchedulingGate 或块级就绪度 | 未取得可复核仓库来源 |
| 阶段感知 | 三 epoch 实验未见自动预取 | 未取得可复核仓库来源 |
| 分布式缓存 | CE 只有本地缓存 | JuiceFS EE 文档记录缓存组、IORPC 与 RDMA |
| 加速运行时 | Fluid 提供开源 Runtime | ACK ack-fluid 与 JuiceFS EE 的具体运行时未实测 |

第二列来自商业产品文档。本仓库没有对应的部署清单、版本锁与运行证据，这列结论与第一列的实测结论分开使用。ACK ack-fluid 与 JuiceFS EE 的具体版本能力不进入判定。

## 结论与缺口判定

该开源组合缺少从 Job 子集到候选节点的预热，块级就绪度门控与调度放行之间没有联动；消费顺序与阶段切换之后也没有持续预取的接续。

缓存亲和只表达节点是否具备 worker 的二值状态，没有表达 Job 所需块的完成比例。
