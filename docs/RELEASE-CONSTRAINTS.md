# 发布约束

## 版本

| 位置 | 取值 |
|---|---|
| git tag | `vX.Y.Z`，版本号的唯一来源 |
| 镜像 tag | 与 tag 逐字相同的 `vX.Y.Z`；发布清单里的镜像引用一律用 `@sha256:<digest>` |
| 二进制版本 | 构建期用 `-X main.version=<tag>` 写入；六个组件的 `main` 包各有一份 `var version = "dev"` 供覆盖 |
| `CHANGELOG.md` 版本标题 | `## [vX.Y.Z] - YYYY-MM-DD` |
| `chart/traincache/Chart.yaml` 的 `appVersion` | 等于最新 git tag |
| `chart/traincache/Chart.yaml` 的 `version` | chart 独立版本号，与 `appVersion` 分开递增 |

- `hack/verify-release-metadata.sh` 以最新 git tag 为基准校验上述取值：`controller/deploy` 里的镜像只允许 `dev`、该 tag 或 digest；`kustomization.yaml` 的 `newTag` 只允许 `dev` 或该 tag；chart 五个镜像的默认 tag 等于 `newTag`；六个 Dockerfile 的 `ARG VERSION` 默认值等于该 tag，且不得出现 registry 参数。
- `CHANGELOG.md` 发版前补 `vX.Y.Z` 条目，`dev` 的日常提交不写。版本标题唯一、按版本号降序、日期为 `YYYY-MM-DD`；`## 未发布` 至多一个且排在最前，发版时改成 `vX.Y.Z`。Release 正文取该版本标题下的段落，取不到则 tag job 失败。
- 版本号在 Release 转正那一刻才算用掉。候选构建、晋升、附件上传阶段的失败都不消耗版本号，重跑同一个 tag job 仍用同一个版本号。查旧版本接口用 `git show <tag>:<path>`。

## 镜像

### 组件与镜像名

| 组件 | Dockerfile | 镜像名 |
|---|---|---|
| controller-manager | `controller/deploy/manager/Dockerfile` | `ghcr.io/thewor1d877/traincache/controller-manager` |
| webhook | `controller/deploy/webhook/Dockerfile` | `ghcr.io/thewor1d877/traincache/webhook` |
| kube-scheduler | `controller/deploy/scheduler/Dockerfile` | `ghcr.io/thewor1d877/traincache/kube-scheduler` |
| traincache-agentd | `agent/Dockerfile` | `ghcr.io/thewor1d877/traincache/traincache-agentd` |
| traincache-gateway | `gateway/Dockerfile` | `ghcr.io/thewor1d877/traincache/traincache-gateway` |
| traincache-checkpointd | `checkpoint/Dockerfile` | `ghcr.io/thewor1d877/traincache/traincache-checkpointd` |

- 镜像名固定，不带镜像站前缀；仓库内任何文件不写私有 registry 域名。
- checkpointd 没有自己的 Deployment，由准入注入训练 Pod 当 sidecar。它的 digest 写进 ConfigMap `traincache-checkpoint-image`（键 `checkpointImage`），webhook 用环境变量 `CHECKPOINT_IMAGE` 读取，作为注入镜像的发布默认值。

### 构建

- 从仓库根构建，`ARG VERSION` 的默认值等于最新 git tag；候选构建与发布构建显式传随后要打的 tag，例如 `docker build -f agent/Dockerfile --build-arg VERSION=vX.Y.Z -t ghcr.io/thewor1d877/traincache/traincache-agentd:vX.Y.Z .`。
- 基础镜像在 Dockerfile 里写官方短名，从 docker.io 拉取，走宿主 docker daemon 的 `registry-mirrors`，构建命令不带 registry 参数。
- 本机批量构建用 `hack/build-images.sh`：环境变量 `TAG` 默认取仓库清单的版本标签，位置参数给组件名（`manager`、`webhook`、`scheduler`、`agent`、`gateway`、`checkpoint`）只构建子集。脚本先把基础镜像补成官方短名，本机只有带镜像站前缀的同名副本时用 `docker tag` 复用；两种名字都不在本机时立即失败，并打印 `docker pull` 与 `docker tag` 两条处理命令。每个镜像带标签 `io.traincache.src-fp`，值是构建时的源码指纹。

### 清单

- 仓库清单与 `controller/deploy/kustomization.yaml` 的 `images:` 写同一个版本标签。kustomization 的 `images:` 覆盖各组件清单里的镜像引用，渲染用 `kubectl kustomize controller/deploy`；组件 YAML 里的标签不手改。
- 发布清单一律用 digest：`hack/render-install.sh <版本> <manager> <webhook> <scheduler> <agent> <gateway> <checkpoint> [输出]` 收六个 digest，把四个 Deployment 与 Agent 的 DaemonSet 的镜像改成 `@sha256:<digest>`，再 patch `traincache-checkpoint-image` 写入 checkpointd 的 digest。输出默认 `install.yaml`。候选镜像另打 `sha-<7 位短 sha>` 标签供人工复现，清单与发布物只出现 `@sha256`。
- kind 环境（在 Docker 里跑 Kubernetes 的本地集群工具）用 `hack/kind-load.sh <cluster> <image>...` 导入镜像，单平台导出；清单的 `imagePullPolicy` 是 `IfNotPresent`，节点沿用同名旧镜像，换 digest 才会重拉。

### Helm chart

- chart 在 `chart/traincache`，values 默认值与 `controller/deploy` 的渲染结果逐项一致，`make verify-chart` 比对两边，默认 values 下除 Namespace 外必须完全相等。chart 不注入 Helm 自有标签。
- chart 只改模板与 values 时不改镜像内容：不重发镜像、不占用版本号、不写 `CHANGELOG.md`。
- values 的镜像默认 tag 与 kustomization 的 `newTag` 同源，六个 digest 默认为空字符串；发布安装用 `--set images.<组件>.digest=sha256:...` 覆盖，`webhook.checkpointImage.digest` 覆盖注入的 checkpointd。
- CRD 放在 `chart/traincache/crds/`：`helm install` 时创建，`helm upgrade` 不更新，`helm uninstall` 不删除。升级 CRD 用 `kubectl apply -f chart/traincache/crds/`。
- chart 不带 Namespace 对象，安装用 `--create-namespace`；scheduler 固定在 `kube-system`，不跟随 Release namespace；网关副本固定 1，不提供 values。对象名固定（ServiceAccount、ClusterRole、ConfigMap 等），同一集群只装一个 release。

## 发布

### registry

- 镜像托管在 GHCR（GitHub Container Registry），路径 `ghcr.io/thewor1d877/traincache/<组件>`，namespace 是 GitHub 账号 `thewor1d877`，全小写，首次 push 自动建包。
- 推送方需要 `packages: write` 权限；CI 用 `GITHUB_TOKEN` 登录 `ghcr.io`。
- package 可见性改成 Public 后匿名可拉。仓库 public 不等于 package public。`release-smoke` 在临时 kind 集群里按 digest 匿名拉镜像，package 不是 Public 时装机段失败。

### 产物

| 文件 | 内容 |
|---|---|
| `install.yaml` | 单文件安装清单，六个镜像都用 digest 引用 |
| `traincache-<tag>-images.tar` | 六个镜像的 `docker save` 归档 |
| `traincache-linux-amd64` | gRPC 客户端 |
| `trainpublish-linux-amd64` | 快照发布器 |
| `SHA256SUMS` | 前四项的校验和 |

- 全部镜像 `docker save` 进同一个 tar，共享基础层只存一份；tar 保留 GHCR 全名，导入后与清单引用逐字相同，不需要 retag。只发 linux/amd64。
- `install.yaml` 与两个 CLI 由候选构建产出，不入库；tag job 直接复用候选文件，不重建镜像。
- 发布包不含 `controller/deploy/observability/`，也不含 minio、busybox、kindest/node 与对象存储。
- 候选 artifact 名 `release-candidate-<7 位短 sha>`，保留 14 天，内容是 `install.yaml`、两个 CLI、`candidate.json`（候选元数据：`sha`、`short_sha`、`version`、六个组件 digest、`created_at`）与 `SHA256SUMS`。artifact 不含 Helm chart。

### CLI

- 两个二进制：gRPC 客户端 `traincache`（`agent/cmd/traincache`）与快照发布器 `trainpublish`（`core/cmd/trainpublish`）。候选构建按 linux/amd64、`CGO_ENABLED=0`、`-trimpath -ldflags "-s -w"` 编译。

```bash
sha256sum --ignore-missing -c SHA256SUMS
install -m 0755 traincache-linux-amd64 /usr/local/bin/traincache
install -m 0755 trainpublish-linux-amd64 /usr/local/bin/trainpublish
traincache help
trainpublish -h
```

- `traincache` 也可从 Agent 镜像的 `/usr/local/bin/traincache` 取出，用 `docker create`、`docker cp`、`docker rm` 三步；`trainpublish` 不在镜像里，只能下载发布物或自行编译。
- 集群内访问控制面用 Service `traincache-controller-manager.traincache.svc:9412`，也可用 `--controller` 或环境变量 `TRAINCACHE_CONTROLLER_ENDPOINT` 指向别处。
- Agent 只监听 Pod IP，集群外访问先做 `kubectl -n traincache port-forward pod/<agentd-pod> 9410:9410`。

## CI

`verify.yml`、`e2e.yml`、`release-candidate.yml`、`release.yml`、`release-smoke.yml` 都在 `.github/workflows/`；`verify.yml` 与 `e2e.yml` 也可手动触发。

| 事件 | 分支或 tag | 跑什么 |
|---|---|---|
| push | `dev`、`main` | `verify.yml`：controller、core、agent、gateway、checkpoint 五个模块的 build、vet、`go test -race`、gofmt；MinIO 上的条件写集成测试；`kubectl kustomize controller/deploy` 渲染；`make verify-chart` |
| pull_request | 任意目标分支；目标分支为 `main` 时多一个 job | `verify.yml`：五个模块的 build、vet、`go test -race`、gofmt，加 MinIO 条件写集成测试、`kubectl kustomize` 渲染与 `make verify-chart`；目标分支 `main` 时另跑 `make verify-metadata`（版本一致性、文档相对链接、配置落位） |
| pull_request | 目标分支 `main` | `e2e.yml`：kind 集群跑 `make e2e` 作为合并门禁，另有 checkpoint 保存恢复与 gateway 合流两个独立 kind 演练 |
| workflow_dispatch | `main` | `release-candidate.yml`：输入 `version`（必填，`vX.Y.Z`）与可选 `sha`，构建六个镜像并推 `:sha-<7 位短 sha>` |
| workflow_run 或 workflow_dispatch | 候选提交 | `release-smoke.yml`：候选构建成功后自动跑，也可手动给 `sha`（40 位）与可选 `run_id`；校验候选文件齐全与哈希、六个 digest 可解析、临时 kind 集群装机 |
| push | tag `v*` | `release.yml`：断言候选与 tag 一致，把候选 digest 晋升成 `:vX.Y.Z`，打镜像 tar，建 Release 并转正 |

### 要求

- `main` 只收 PR，`verify` 与 kind `e2e` 的检查设为 required；`dev` 允许直推。CI 不跑 bench。
- 权限：`release-candidate` 与 `release` 需要 `packages: write`；`release` 另需 `contents: write`（建 Release、传附件、转正）与 `actions: read`（查候选 run、下载 artifact）；`release-smoke` 需要 `contents: read` 与 `actions: read`。
- tag job 的三条断言缺一即停，不晋升、不建 Release：候选 `candidate.json` 的 `version` 与 tag 逐字相等；候选 `sha` 与 tag 指向的提交相同；同一 sha 有成功的 `release-smoke` 运行。
- 候选 artifact 保留 14 天，tag 要在候选构建后 14 天内打。超期或未改代码的重跑都按同一 sha 重建候选，`version` 不变；要改代码就回 PR，用新提交重建候选，`version` 仍不变。
- 遗留的 draft Release 要先 `gh release delete <tag>` 再重跑 tag job，否则 `gh release create` 因同名 Release 已存在而失败。
- `release-smoke.yml` 要先合入 `main`，`workflow_run` 才会注册。

## 前提条件

- 用 chart 安装需要 Kubernetes 1.28 及以上与 Helm 3。
- webhook 的服务端证书 Secret `traincache-webhook-tls`（`traincache` namespace，键 `tls.crt` 与 `tls.key`）与签发 CA 的 base64 内容不在清单里，安装方自备；两条准入规则的 caBundle 装机时写入。用 chart 时分别取 `webhook.existingSecret` 与 `webhook.caBundle`。

### 对象存储

- 后端是 minio-go v7，S3 API 兼容的存储都能接：COS、OSS、S3、MinIO。

| 操作 | 用途 |
|---|---|
| `GetObject` | Agent 按块拉对象，并行开关打开时每个块发 4 条带 Range 头的 GetObject |
| `StatObject`（HEAD） | 读前确认对象存在 |
| `ListObjects`（递归） | 枚举快照与索引对象 |
| `PutObject` 带 `If-None-Match: *` 或 `If-Match` | 发布索引，冲突必须回 412 |
| SigV4 加静态 accessKey 与 secretKey | 鉴权 |

- 键布局：索引在 `dataset/<dataset>/snapshots/<id>/`，含 `manifest.json` 与 `shard-<fp8>.idx`；数据块在 `<dataset>/blocks/<path>#<chunk>`；桶根 `_traincache/format.json` 记录块大小。单桶，一个桶只有一个块大小；改块大小要清空桶重新发布，或者换一个桶。条件写可用性用 `trainpublish --probe-conditional-write` 探测。
- 端点与凭据分两处，必须指向同一个桶。控制面：DataSet 的 `spec.endpoint`（不带 scheme）、`spec.bucket`、`spec.secretRef`，Secret 键 `accessKey` 与 `secretKey`，与 DataSet 同 namespace。Agent：`TRAINCACHE_OBJSTORE_ENDPOINT`、`TRAINCACHE_OBJSTORE_BUCKET`、`TRAINCACHE_OBJSTORE_SECURE`、`TRAINCACHE_OBJSTORE_ACCESS_KEY`、`TRAINCACHE_OBJSTORE_SECRET_KEY`。
- ConfigMap 的 `objstoreBucket` 必须等于 `DataSet.spec.bucket`，不一致时每个块读取都失败。
- 控制面读凭证按 namespace 授权：`controller/deploy/manager/rbac.yaml` 只授 `traincache` 一个 namespace 的 `secrets: get`，不授集群级读权限。DataSet 放到别的 namespace，要在该 namespace 补一份 Role 加 RoleBinding，给 ServiceAccount `traincache-controller-manager` 的 `secrets: get`，写法在 `controller/e2e/manifests/tenant.yaml`。漏授时 DataSet 停在 `Ready=False`，condition 报 `StorageUnreachable`。

### 训练负载

- 训练镜像自备，仓库不构建、不发布。e2e 用 busybox 加 `sleep` 作为占位负载。
- OrderSource sidecar `agent/ordersrc/ordersrc.py` 跑在训练 Pod 里，只 import 标准库，需要 python3.6 及以上；读 miss 与阶段切换事件由训练代码的钩子上报，不插桩时 Agent 退到 inotify 兜底。
- `WarmupTask.spec.preheatFanout` 不填时默认 2，`preheatFanoutMin` 默认 1。多节点预热会让预热 IO 与缓存占用最多翻倍，要单节点预热就显式写 `preheatFanout: 1`；单节点候选时实际只分配 1 个预热节点，不触发 `MinUnmet`。

### 运行时参数

- 参数落在两个 ConfigMap：`traincache` namespace 的 `traincache-config`（`controller/deploy/agent/configmap.yaml`，22 项）与 `kube-system` 的 `traincache-scheduler-config`（`controller/deploy/scheduler/kube-scheduler-config.yaml`，2 项，同一对象还挂 `scheduler.yaml`）。数据集层与训练任务层的参数落在 DataSet 与 WarmupTask 两个 CRD 上，不进 ConfigMap。键、默认值、读取方与改完重启哪个工作负载写在 `docs/PARAMETER-CONFIGURATION.md`。
- 五份工作负载清单没有 `value:` 字面量 env：凭证走 Secret，节点名走 Downward API，等于代码默认的参数不写，其余写进工作负载自己 namespace 的 ConfigMap 并用 `configMapKeyRef` 引用。
- ConfigMap 或被引用的配置项缺失时，读取方 Pod 停在 `CreateContainerConfigError`，不回退到内置默认值。
- 改值只需编辑 ConfigMap 并重启对应工作负载。`cacheCapacityBytes` 被 Agent 与 Controller 读取，改完重启两者；`objstoreEndpoint`、`objstoreBucket`、`objstoreSecure`、`objstoreCompression` 被 Agent 与网关读取，改完重启两者。
