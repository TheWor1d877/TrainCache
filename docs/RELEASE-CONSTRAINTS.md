# 发版约束

发版的合规判定覆盖六个约束面：版本号与镜像 tag 的一致性、镜像命名与标签策略、发布清单的渲染方式、仓库内容约束、镜像拉取与故障处理、故障升级策略。每条规则都带判据与落点，发版人按表逐项核对即可判断一次发版是否合规。

## 落点与装配

| 约束面 | 载体 | 生效位置 | 校验方式 |
|---|---|---|---|
| 版本号与镜像 tag 一致性 | git tag `vX.Y.Z` | 仓库清单、chart、六个 Dockerfile、`CHANGELOG.md` | `hack/verify-release-metadata.sh` |
| 镜像命名与标签策略 | 六个 Dockerfile 与 `controller/deploy/kustomization.yaml` | `ghcr.io/thewor1d877/traincache/<组件>` | `hack/verify-release-metadata.sh` |
| 发布清单渲染 | `hack/render-install.sh` | `install.yaml` | `hack/verify-release-assets.sh`、`hack/release-smoke.sh` |
| Helm chart 安装 | `chart/traincache` | `chart/traincache/templates`、`chart/traincache/crds` | `make verify-chart` |
| 仓库内容约束 | 仓库内 Dockerfile、清单、脚本与文档 | 全部文件 | `hack/verify-release-metadata.sh` |
| 镜像拉取与故障处理 | 宿主 docker daemon 与 `hack/kind-load.sh` | `/etc/docker/daemon.json`、kind 节点镜像库 | `docker pull` 与 `kind load` |
| 镜像仓库与发布权限 | GHCR 与 `.github/workflows/` | `packages: write`、`contents: write`、`actions: read` | 流水线运行结果 |
| 发布产物 | `release-candidate.yml` 与 `release.yml` | Release 附件与候选 artifact | `hack/verify-release-assets.sh` |
| 持续集成门禁 | `verify.yml` 与 `e2e.yml` | PR 到 `main` 的 required 检查 | 分支保护设置 |
| 安装前提与运行时参数 | chart、ConfigMap、Secret、DataSet 与 WarmupTask | 集群与训练 Pod | `hack/verify-config-placement.sh` |

## 约束条目

### 版本与镜像标签

| 条目 | 规则 | 判据 | 落点 |
|---|---|---|---|
| 版本号唯一来源 | 版本号只由 git tag `vX.Y.Z` 给出 | `git tag --list 'v[0-9]*'` 的最新一条 | `hack/verify-release-metadata.sh:12` |
| 镜像 tag | 与 git tag 逐字相同，写成 `vX.Y.Z` | 仓库清单里的标签等于该 tag | `hack/verify-release-metadata.sh:12` |
| 发布清单镜像引用 | 一律写 `@sha256:<digest>` | `install.yaml` 里六条 digest 引用齐全 | `hack/verify-release-assets.sh:33-38` |
| 二进制版本注入 | 构建期用 `-X main.version=<tag>` 写入 | 六个 Dockerfile 都带这条 ldflags | `hack/verify-release-metadata.sh:128` |
| 版本变量 | 六个组件的 `main` 包各有一份 `var version = "dev"` 供覆盖 | 该行在六个 main 文件里都存在 | `hack/verify-release-metadata.sh:131-134` |
| CHANGELOG 版本标题 | 写成 `## [vX.Y.Z] - YYYY-MM-DD` | 标题唯一、按版本号降序、日期格式一致 | `hack/verify-release-metadata.sh:136-183` |
| CHANGELOG 条目时机 | 发版前补 `vX.Y.Z` 条目，`dev` 的日常提交不写 | 未发布小节至多一个且排在最前 | `hack/verify-release-metadata.sh:156-176` |
| chart appVersion | 等于最新 git tag | `appVersion` 与版本基准逐字相等 | `hack/verify-release-metadata.sh:98-100` |
| chart version | chart 独立版本号，与 `appVersion` 分开递增 | chart 版本号不与 appVersion 共用序列 | `hack/verify-release-metadata.sh:98-100` |
| 仓库清单镜像标签 | `controller/deploy` 里的镜像只允许 `dev`、该 tag 或 digest | 镜像行落在三个允许取值内 | `hack/verify-release-metadata.sh:17-29` |
| kustomization newTag | 只允许 `dev` 或该 tag | 五个组件的 `newTag` 落在两个允许取值内 | `hack/verify-release-metadata.sh:37-44` |
| chart 镜像默认 tag | 五个镜像的默认 tag 等于 `newTag` | values 的 tag 与 kustomization 的 `newTag` 逐字相等 | `hack/verify-release-metadata.sh:61-79` |
| chart 镜像默认 digest | 六个 digest 默认值都是空字符串 | `digest: ""` 在 values 里出现六次 | `hack/verify-release-metadata.sh:81-83` |
| Dockerfile 版本默认值 | 六个 Dockerfile 的 `ARG VERSION` 默认值等于该 tag，且不得出现 registry 参数 | `ARG VERSION=<tag>` 命中、`ARG REGISTRY` 不命中 | `hack/verify-release-metadata.sh:125-129` |

### 镜像命名与构建

| 组件 | Dockerfile | 镜像名 |
|---|---|---|
| controller-manager | `controller/deploy/manager/Dockerfile` | `ghcr.io/thewor1d877/traincache/controller-manager` |
| webhook | `controller/deploy/webhook/Dockerfile` | `ghcr.io/thewor1d877/traincache/webhook` |
| kube-scheduler | `controller/deploy/scheduler/Dockerfile` | `ghcr.io/thewor1d877/traincache/kube-scheduler` |
| traincache-agentd | `agent/Dockerfile` | `ghcr.io/thewor1d877/traincache/traincache-agentd` |
| traincache-gateway | `gateway/Dockerfile` | `ghcr.io/thewor1d877/traincache/traincache-gateway` |
| traincache-checkpointd | `checkpoint/Dockerfile` | `ghcr.io/thewor1d877/traincache/traincache-checkpointd` |

| 条目 | 规则 | 判据 | 落点 |
|---|---|---|---|
| 镜像名 | 固定为 `ghcr.io/<owner>/<仓库名>/<组件>`，不带镜像站前缀 | 组件名、Dockerfile 与镜像名三者一一对应 | `hack/build-images.sh:26-41` |
| 镜像站前缀 | 仓库内任何文件不写私有 registry 域名 | 清单里的镜像主机名只有 `ghcr.io` | `hack/verify-release-metadata.sh:185-195` |
| 构建上下文 | 从仓库根构建 | 构建命令的上下文参数是仓库根 | `agent/Dockerfile:5-8` |
| 构建版本参数 | `ARG VERSION` 的默认值等于最新 git tag；候选构建与发布构建显式传随后要打的 tag | `docker build --build-arg VERSION=vX.Y.Z` | `hack/build-images.sh:171-177` |
| 基础镜像写法 | Dockerfile 里写官方短名，从 docker.io 拉取 | `FROM` 行不含镜像站域名 | `hack/verify-release-metadata.sh:126` |
| 拉取加速 | 走宿主 docker daemon 的 `registry-mirrors`，构建命令不带 registry 参数 | `/etc/docker/daemon.json` 的 `registry-mirrors` 生效 | `hack/build-images.sh:16-19` |
| 批量构建入口 | `hack/build-images.sh` 的环境变量 `TAG` 默认取仓库清单的版本标签，位置参数给组件名只构建子集 | `TAG` 未给时取清单版本标签 | `hack/build-images.sh:24`、47-64 |
| 基础镜像本地复用 | 本机只有带镜像站前缀的同名副本时用 `docker tag` 复用 | 复用后本地存在官方短名的镜像 | `hack/build-images.sh:102-140` |
| 基础镜像缺失 | 两种名字都不在本机时立即失败，并打印 `docker pull` 与 `docker tag` 两条处理命令 | 脚本以非零码退出并打印两条命令 | `hack/build-images.sh:142-160` |
| 源码指纹标签 | 每个镜像带标签 `io.traincache.src-fp`，值是构建时的源码指纹 | 镜像上的标签值等于指纹计算结果 | `hack/build-images.sh:169-177` |

候选构建与发布构建的命令形态：

```bash
docker build -f agent/Dockerfile --build-arg VERSION=vX.Y.Z -t ghcr.io/thewor1d877/traincache/traincache-agentd:vX.Y.Z .
```

### 发布清单渲染

| 条目 | 规则 | 判据 | 落点 |
|---|---|---|---|
| 仓库清单与 kustomization 同源 | 仓库清单与 `controller/deploy/kustomization.yaml` 的 `images:` 写同一个版本标签 | 两处标签逐字相同 | `hack/verify-release-metadata.sh:37-44` |
| 渲染命令 | 用 `kubectl kustomize controller/deploy` 渲染 | 渲染结果与 kustomization 的 `images:` 一致 | `controller/deploy/kustomization.yaml:1-9` |
| 组件 YAML 标签 | 组件 YAML 里的标签不手工修改，由 kustomization 的 `images:` 覆盖 | 组件 YAML 里没有写死的浮动标签 | `controller/deploy/kustomization.yaml:18-32` |
| 发布清单 digest | 发布清单一律用 digest：四个 Deployment 与 Agent 的 DaemonSet 的镜像改成 `@sha256:<digest>` | 渲染结果里六条 digest 引用齐全 | `hack/render-install.sh:38-53` |
| checkpointd digest | patch `traincache-checkpoint-image` 写入 checkpointd 的 digest | ConfigMap 的 `checkpointImage` 是 digest 引用 | `hack/render-install.sh:54-61` |
| checkpointd 注入方式 | checkpointd 没有自己的 Deployment，由准入注入训练 Pod 当 sidecar；它的 digest 写进 ConfigMap `traincache-checkpoint-image`（键 `checkpointImage`），webhook 用环境变量 `CHECKPOINT_IMAGE` 读取，作为注入镜像的发布默认值 | 清单里没有 checkpointd 的 Deployment | `controller/deploy/webhook/checkpoint-image.yaml:16` |
| 渲染输出 | 输出默认 `install.yaml` | 默认输出文件名是 `install.yaml` | `hack/render-install.sh:21` |
| 渲染命令签名 | `hack/render-install.sh <版本> <manager> <webhook> <scheduler> <agent> <gateway> <checkpoint> [输出]` | 参数个数是七个或八个，六个 digest 都形如 `sha256:<64 位 hex>`，版本号形如 `vX.Y.Z` | `hack/render-install.sh:15-27` |
| 候选镜像标签 | 候选镜像另打 `sha-<7 位短 sha>` 标签供人工复现，清单与发布物只出现 `@sha256` | 候选构建推的是短 sha 标签，发布物里没有短 sha 标签 | `.github/workflows/release-candidate.yml:68-73` |

### Helm chart 安装

| 条目 | 规则 | 判据 | 落点 |
|---|---|---|---|
| chart 与清单同源 | chart 在 `chart/traincache`，values 默认值与 `controller/deploy` 的渲染结果逐项一致 | 默认 values 渲染时除 Namespace 外必须完全相等 | `hack/verify-chart.sh:15-18` |
| chart 自有标签 | chart 不注入 Helm 自有标签 | 两边渲染结果的对象字段完全相等 | `hack/verify-chart.sh:37` |
| 纯模板修改 | chart 只调整模板与 values 时不动镜像内容：不重发镜像、不占用版本号、不写 `CHANGELOG.md` | 仓库没有新增镜像与版本标题 | `Makefile:44-46` |
| 镜像 digest 覆盖 | 发布安装用 `--set images.<组件>.digest=sha256:...` 覆盖，`webhook.checkpointImage.digest` 覆盖注入的 checkpointd | 渲染结果里镜像引用是 digest | `hack/verify-chart.sh:80-87` |
| CRD 位置 | CRD 放在 `chart/traincache/crds/`：`helm install` 时创建，`helm upgrade` 不更新，`helm uninstall` 不删除 | CRD 文件只出现在 `crds/` 目录 | `hack/verify-chart.sh:17` |
| CRD 升级 | 升级 CRD 用 `kubectl apply -f chart/traincache/crds/` | CRD 文件与 controller 源目录逐字相同 | `chart/traincache/README.md:66-69` |
| Namespace 对象 | chart 不带 Namespace 对象，安装用 `--create-namespace` | 渲染结果里没有 Namespace 对象 | `hack/verify-chart.sh:37` |
| scheduler 位置 | scheduler 固定在 `kube-system`，不跟随 Release namespace | 渲染结果里 scheduler 的 namespace 是 `kube-system` | `chart/traincache/values.yaml:71-74` |
| 网关副本数 | 网关副本固定 1，不提供 values | 渲染结果里网关副本数是 1 | `chart/traincache/values.yaml:83-90` |
| 对象名 | 对象名固定（ServiceAccount、ClusterRole、ConfigMap 等），同一集群只装一个 release | 渲染结果里的对象名与清单逐字相同 | `hack/verify-chart.sh:64-69` |

### 仓库内容约束

| 条目 | 规则 | 判据 | 落点 |
|---|---|---|---|
| 私有域名 | 仓库内任何文件（Dockerfile、清单、脚本、文档）不出现私有镜像站域名 | 清单里的镜像主机名只有 `ghcr.io` | `hack/verify-release-metadata.sh:185-195` |
| 基础镜像名 | Dockerfile 中基础镜像写官方短名，不写私人镜像站前缀 | `FROM` 行不含镜像站域名 | `agent/Dockerfile:16`、36 |
| registry 构建参数 | Dockerfile 不设 registry 参数 | `ARG REGISTRY` 不命中 | `hack/verify-release-metadata.sh:126` |
| Go module 代理 | Go module 通过 `ARG GOPROXY` 配置，默认值使用公共代理 | 默认值是公共代理地址 | `agent/Dockerfile:19` |
| 公开代理 | 公共代理不在禁止范围内 | 代理地址不是私有域名 | `agent/Dockerfile:19` |

### 镜像拉取与故障处理

| 条目 | 规则 | 判据 | 落点 |
|---|---|---|---|
| 拉取加速入口 | Docker 拉取加速统一通过 `/etc/docker/daemon.json` 的 `registry-mirrors` 配置 | 配置文件里有 `registry-mirrors` 项 | `hack/build-images.sh:16-19` |
| 集群环境差异 | k8s/containerd 不读取 `daemon.json` | 节点上无 `registry-mirrors` 生效路径 | `hack/kind-load.sh:8-14` |
| 集群拉取失败 | 镜像拉取失败时，先在宿主机执行 `docker pull`，再通过 `kind load` 导入集群 | 节点上存在该镜像 | `hack/kind-load.sh:42-60` |
| 清单镜像名 | 不得为清单中的镜像名添加域名前缀 | 清单里的镜像名以 `ghcr.io` 开头 | `hack/verify-release-metadata.sh:185-195` |
| kind 导入方式 | kind 环境（在 Docker 里跑 Kubernetes 的本地集群工具）用 `hack/kind-load.sh <cluster> <image>...` 导入镜像，单平台导出 | 归档只含本机平台的层 | `hack/kind-load.sh:47-59` |
| 节点镜像复用 | 清单的 `imagePullPolicy` 是 `IfNotPresent`，节点沿用同名旧镜像，换 digest 才会重拉 | 节点上的镜像摘要与清单一致 | `controller/deploy/manager/deployment.yaml:29` |
| 故障升级 | 拉取问题长时间无法解决时，保留当前进度并中断操作，交由用户处理 | 操作中止，工作目录保留 | `hack/build-images.sh:142-160` |

### 镜像仓库与发布权限

| 条目 | 规则 | 判据 | 落点 |
|---|---|---|---|
| 托管位置 | 镜像托管在 GHCR（GitHub Container Registry），路径 `ghcr.io/thewor1d877/traincache/<组件>` | 推送目标域名是 `ghcr.io` | `.github/workflows/release-candidate.yml:65` |
| namespace | namespace 是 GitHub 账号 `thewor1d877`，全小写，首次 push 自动建包 | 包名全小写 | `.github/workflows/release-candidate.yml:65` |
| 推送权限 | 推送方需要 `packages: write` 权限 | 工作流的 `permissions` 含 `packages: write` | `.github/workflows/release-candidate.yml:21-23` |
| CI 登录 | CI 用 `GITHUB_TOKEN` 登录 `ghcr.io` | 登录步骤的 password 取自 `secrets.GITHUB_TOKEN` | `.github/workflows/release-candidate.yml:54-58` |
| 包可见性 | package 可见性改成 Public 后匿名可拉，仓库 public 不等于 package public | 匿名 `docker manifest inspect` 成功 | `hack/verify-release-assets.sh:73-80` |
| 匿名拉取验证 | `release-smoke` 在临时 kind 集群里按 digest 匿名拉镜像，package 不是 Public 时装机段失败 | 装机段成功 | `.github/workflows/release-smoke.yml:84-88` |
| release 权限 | `release` 另需 `contents: write`（建 Release、传附件、转正）与 `actions: read`（查询候选 run、下载 artifact） | 工作流的 `permissions` 三个键齐全 | `.github/workflows/release.yml:11-14` |
| release-smoke 权限 | `release-smoke` 需要 `contents: read` 与 `actions: read` | 工作流的 `permissions` 两个键齐全 | `.github/workflows/release-smoke.yml:23-25` |

### 发布产物

| 条目 | 规则 | 判据 | 落点 |
|---|---|---|---|
| 安装清单 | `install.yaml` 是单文件安装清单，六个镜像都用 digest 引用 | 清单里六条 digest 引用齐全 | `hack/render-install.sh:64` |
| 镜像归档 | `traincache-<tag>-images.tar` 是六个镜像的 `docker save` 归档 | 归档里六个镜像齐全 | `.github/workflows/release.yml:110-116` |
| gRPC 客户端 | `traincache-linux-amd64` 是 gRPC 客户端 | 文件名与产物清单一致 | `.github/workflows/release-candidate.yml:94-95` |
| 快照发布器 | `trainpublish-linux-amd64` 是快照发布器 | 文件名与产物清单一致 | `.github/workflows/release-candidate.yml:96-97` |
| 校验和 | `SHA256SUMS` 覆盖前四项 | 校验和逐项对得上 | `.github/workflows/release.yml:123-124` |
| 归档内容 | 全部镜像 `docker save` 进同一个 tar，共享基础层只存一份；tar 保留 GHCR 全名，导入后与清单引用逐字相同，不需要 retag | 导入后的镜像名与清单引用逐字相同 | `.github/workflows/release.yml:104-116` |
| 平台 | 只发 linux/amd64 | 候选构建的 `GOARCH` 是 `amd64` | `.github/workflows/release-candidate.yml:94-97` |
| 产物来源 | `install.yaml` 与两个 CLI 由候选构建产出，不入库；tag job 直接复用候选文件，不重建镜像 | Release 步骤只复制候选文件 | `.github/workflows/release.yml:118-124` |
| 发布包范围 | 发布包不含 `controller/deploy/observability/`，也不含 minio、busybox、kindest/node 与对象存储 | 渲染资源列表不含 observability 目录 | `controller/deploy/kustomization.yaml:10-17` |
| 候选 artifact | 候选 artifact 名 `release-candidate-<7 位短 sha>`，保留 14 天，内容是 `install.yaml`、两个 CLI、`candidate.json` 与 `SHA256SUMS` | artifact 保留天数与文件清单齐全 | `.github/workflows/release-candidate.yml:128-139` |
| 候选元数据 | `candidate.json` 含 `sha`、`short_sha`、`version`、六个组件 digest、`created_at` | 六个 digest 齐全 | `.github/workflows/release-candidate.yml:100-126` |
| artifact 范围 | artifact 不含 Helm chart | artifact 路径列表里没有 chart 目录 | `.github/workflows/release-candidate.yml:133-137` |

### 命令行与访问入口

| 条目 | 规则 | 判据 | 落点 |
|---|---|---|---|
| 两个二进制 | gRPC 客户端 `traincache`（`agent/cmd/traincache`）与快照发布器 `trainpublish`（`core/cmd/trainpublish`） | 两个命令入口存在 | `agent/cmd/traincache/main.go:1-13`、`core/cmd/trainpublish/main.go:1-21` |
| 编译口径 | 候选构建按 linux/amd64、`CGO_ENABLED=0`、`-trimpath -ldflags "-s -w"` 编译 | 构建参数四项齐全 | `.github/workflows/release-candidate.yml:91-98` |
| 客户端取出 | `traincache` 也可从 Agent 镜像的 `/usr/local/bin/traincache` 取出，用 `docker create`、`docker cp`、`docker rm` 三步 | 镜像里有该文件 | `agent/Dockerfile:38-39` |
| 发布器取出 | `trainpublish` 不在镜像里，只能下载发布物或自行编译 | 镜像里没有该文件 | `agent/Dockerfile:38-39` |
| 控制面访问 | 集群内访问控制面用 Service `traincache-controller-manager.traincache.svc:9412` | Service 的端口是 9412 | `controller/deploy/manager/service.yaml:16-19` |
| 控制面地址覆盖 | 也可用 `--controller` 或环境变量 `TRAINCACHE_CONTROLLER_ENDPOINT` 指向别处 | 两个入口都存在 | `agent/cmd/traincache/resolve.go:25`、46-52 |
| Agent 访问范围 | Agent 只监听 Pod IP，集群外访问先做 `kubectl -n traincache port-forward pod/<agentd-pod> 9410:9410` | Agent 的 gRPC 地址是 `:9410` | `agent/svc/config.go:24` |

```bash
sha256sum --ignore-missing -c SHA256SUMS
install -m 0755 traincache-linux-amd64 /usr/local/bin/traincache
install -m 0755 trainpublish-linux-amd64 /usr/local/bin/trainpublish
traincache help
trainpublish -h
```

### 持续集成门禁

| 事件 | 分支或 tag | 跑什么 |
|---|---|---|
| push | `dev`、`main` | `verify.yml`：controller、core、agent、gateway、checkpoint 五个模块的 build、vet、`go test -race`、gofmt；MinIO 上的条件写集成测试；`kubectl kustomize controller/deploy` 渲染；`make verify-chart` |
| pull_request | 任意目标分支；目标分支为 `main` 时多一个 job | `verify.yml`：五个模块的 build、vet、`go test -race`、gofmt，加 MinIO 条件写集成测试、`kubectl kustomize` 渲染与 `make verify-chart`；目标分支 `main` 时另跑 `make verify-metadata`（版本一致性、文档相对链接、配置落位） |
| pull_request | 目标分支 `main` | `e2e.yml`：kind 集群跑 `make e2e` 作为合并门禁，另有 checkpoint 保存恢复与 gateway 合流两个独立 kind 演练 |
| workflow_dispatch | `main` | `release-candidate.yml`：输入 `version`（必填，`vX.Y.Z`）与可选 `sha`，构建六个镜像并推 `:sha-<7 位短 sha>` |
| workflow_run 或 workflow_dispatch | 候选提交 | `release-smoke.yml`：候选构建成功后自动跑，也可手动给 `sha`（40 位）与可选 `run_id`；校验候选文件齐全与哈希、六个 digest 可解析、临时 kind 集群装机 |
| push | tag `v*` | `release.yml`：断言候选与 tag 一致，把候选 digest 晋升成 `:vX.Y.Z`，打镜像 tar，建 Release 并转正 |

| 条目 | 规则 | 判据 | 落点 |
|---|---|---|---|
| 工作流清单 | `verify.yml`、`e2e.yml`、`release-candidate.yml`、`release.yml`、`release-smoke.yml` 都在 `.github/workflows/` | 五个文件存在 | `.github/workflows/verify.yml:1` |
| 手动触发 | `verify.yml` 与 `e2e.yml` 也可手动触发 | 两个工作流的 `on` 含 `workflow_dispatch` | `.github/workflows/verify.yml:7`、`.github/workflows/e2e.yml:8` |
| 分支策略 | `main` 只收 PR，`verify` 与 kind `e2e` 的检查项是 required；`dev` 允许直推 | 分支保护把两个检查项列进 required 列表 | `.github/workflows/e2e.yml:6-7` |
| bench 边界 | CI 不跑 bench | 五个工作流里没有 bench 调用 | `.github/workflows/verify.yml:1-113` |
| tag 断言 | tag job 的三条断言缺一即停，不晋升、不建 Release：候选 `candidate.json` 的 `version` 与 tag 逐字相等；候选 `sha` 与 tag 指向的提交相同；同一 sha 有成功的 `release-smoke` 运行 | 三条断言全部通过才进入晋升步骤 | `.github/workflows/release.yml:51-77` |
| 候选有效期 | 候选 artifact 保留 14 天，tag 要在候选构建后 14 天内打 | artifact 的 `retention-days` 是 14 | `.github/workflows/release-candidate.yml:138` |
| 候选重建 | 超期或未修改代码的重跑都按同一 sha 重建候选，`version` 不变；要修改代码就回 PR，用新提交重建候选，`version` 仍不变 | 重建时 `version` 输入不变 | `.github/workflows/release-candidate.yml:9-19` |
| 遗留 draft | 遗留的 draft Release 要先 `gh release delete <tag>` 再重跑 tag job，否则 `gh release create` 因同名 Release 已存在而失败 | Release 创建前没有同名 Release | `.github/workflows/release.yml:135-145` |
| workflow_run 注册 | `release-smoke.yml` 要先合入 `main`，`workflow_run` 才会注册 | 工作流文件在 `main` 分支上 | `.github/workflows/release-smoke.yml:7-10` |

### 安装前提与证书

| 条目 | 规则 | 判据 | 落点 |
|---|---|---|---|
| chart 安装前提 | 用 chart 安装需要 Kubernetes 1.28 及以上与 Helm 3 | 安装时集群版本与 Helm 版本达标 | `chart/traincache/README.md:8` |
| 服务端证书 | webhook 的服务端证书 Secret `traincache-webhook-tls`（`traincache` namespace，键 `tls.crt` 与 `tls.key`）与签发 CA 的 base64 内容不在清单里，安装方自备 | 清单里没有该 Secret | `controller/deploy/webhook/deployment.yaml:37-41` |
| caBundle 注入 | 两条准入规则的 caBundle 装机时写入 | 渲染结果里两条规则的 caBundle 相同 | `hack/verify-chart.sh:89-108` |
| chart 证书入口 | 用 chart 时分别取 `webhook.existingSecret` 与 `webhook.caBundle` | 两个 values 键存在 | `chart/traincache/values.yaml:49-54` |

### 对象存储配置

| 操作 | 用途 | 落点 |
|---|---|---|
| `GetObject` | Agent 按块拉对象，并行开关打开时每个块发 4 条带 Range 头的 GetObject | `core/objectstore/s3.go:44-45`、67-68 |
| `StatObject`（HEAD） | 读前确认对象存在 | `core/objectstore/s3.go:119-120` |
| `ListObjects`（递归） | 枚举快照与索引对象 | `core/objectstore/s3.go:157-168` |
| `PutObject` 带 `If-None-Match: *` 或 `If-Match` | 发布索引，冲突必须回 412 | `core/objectstore/s3.go:130-141` |
| SigV4 加静态 accessKey 与 secretKey | 鉴权 | `core/objectstore/gateway.go:165` |

| 条目 | 规则 | 判据 | 落点 |
|---|---|---|---|
| 后端 | 后端是 minio-go v7，S3 API 兼容的存储都能接：COS、OSS、S3、MinIO | 客户端按 S3 协议对接 | `core/go.mod:6` |
| 键布局 | 索引在 `dataset/<dataset>/snapshots/<id>/`，含 `manifest.json` 与 `shard-<fp8>.idx`；数据块在 `<dataset>/blocks/<path>#<chunk>`；桶根 `_traincache/format.json` 记录块大小 | 桶里三类键的位置与命名一致 | `core/objectstore/blockkey.go:12-14` |
| 单桶单块大小 | 单桶，一个桶只有一个块大小；修改块大小要清空桶重新发布，或者换一个桶 | 桶根声明里的块大小与发布用值一致 | `core/cmd/trainpublish/format.go:24-33` |
| 条件写探测 | 条件写可用性用 `trainpublish --probe-conditional-write` 探测 | 探测命令返回可用或不可用 | `core/cmd/trainpublish/main.go:96` |
| 端点与凭据位置 | 端点与凭据分两处，必须指向同一个桶。控制面：DataSet 的 `spec.endpoint`（不带 scheme）、`spec.bucket`、`spec.secretRef`，Secret 键 `accessKey` 与 `secretKey`，与 DataSet 同 namespace。Agent：`TRAINCACHE_OBJSTORE_ENDPOINT`、`TRAINCACHE_OBJSTORE_BUCKET`、`TRAINCACHE_OBJSTORE_SECURE`、`TRAINCACHE_OBJSTORE_ACCESS_KEY`、`TRAINCACHE_OBJSTORE_SECRET_KEY` | 控制面与 Agent 的端点、桶名逐字相同 | `controller/config/crd/bases/traincache.io_datasets.yaml:106-122`、`agent/svc/config.go:26-80` |
| 桶名一致 | ConfigMap 的 `objstoreBucket` 必须等于 `DataSet.spec.bucket`，不一致时每个块读取都失败 | 两处桶名逐字相同 | `docs/PARAMETER-CONFIGURATION.md:23` |
| 命名空间级授权 | 控制面读凭证按 namespace 授权：`controller/deploy/manager/rbac.yaml` 只授 `traincache` 一个 namespace 的 `secrets: get`，不授集群级读权限 | Role 的 namespace 是 `traincache`，verbs 只有 `get` | `controller/deploy/manager/rbac.yaml:64-74` |
| 追加授权 | DataSet 放到别的 namespace，要在该 namespace 补一份 Role 加 RoleBinding，给 ServiceAccount `traincache-controller-manager` 的 `secrets: get`，写法在 `controller/e2e/manifests/tenant.yaml` | 租户 namespace 里有一份 Role 与 RoleBinding | `controller/e2e/manifests/tenant.yaml:37-62` |
| 授权缺失表现 | 漏授时 DataSet 停在 `Ready=False`，condition 报告 `StorageUnreachable` | DataSet 的 condition 上有该原因 | `controller/internal/controller/dataset/controller.go:129` |

### 训练负载与运行时参数

| 条目 | 规则 | 判据 | 落点 |
|---|---|---|---|
| 训练镜像 | 训练镜像自备，仓库不构建、不发布。e2e 用 busybox 加 `sleep` 作为占位负载 | 仓库里没有训练镜像的 Dockerfile | `agent/deploy/train-pod.yaml:24-27` |
| OrderSource sidecar | OrderSource sidecar `agent/ordersrc/ordersrc.py` 跑在训练 Pod 里，只 import 标准库，需要 python3.6 及以上 | 脚本的 import 只用标准库 | `agent/ordersrc/ordersrc.py:14`、18-21 |
| 读 miss 上报 | 读 miss 与阶段切换事件由训练代码的钩子上报，不插桩时 Agent 退到 inotify 兜底 | 采集层同时接受钩子事件与 inotify 事件 | `agent/svc/follow.go:158` |
| 预热扇出默认值 | `WarmupTask.spec.preheatFanout` 不填时默认 2，`preheatFanoutMin` 默认 1 | CRD 的 default 值 | `controller/config/crd/bases/traincache.io_warmuptasks.yaml:228-253` |
| 预热扇出代价 | 多节点预热会让预热 IO 与缓存占用最多翻倍，要单节点预热就显式写 `preheatFanout: 1` | 显式写入的 fanout 值是 1 | `controller/config/crd/bases/traincache.io_warmuptasks.yaml:228-241` |
| 单节点候选 | 单节点候选时实际只分配 1 个预热节点，不触发 `MinUnmet` | Assignment 落在下界之内 | `controller/config/crd/bases/traincache.io_warmuptasks.yaml:231-241` |
| 参数落位 | 参数落在两个 ConfigMap：`traincache` namespace 的 `traincache-config`（`controller/deploy/agent/configmap.yaml`，22 项）与 `kube-system` 的 `traincache-scheduler-config`（`controller/deploy/scheduler/kube-scheduler-config.yaml`，2 项，同一对象还挂 `scheduler.yaml`） | 两个 ConfigMap 的键数与 namespace | `controller/deploy/agent/configmap.yaml:107-129`、`controller/deploy/scheduler/kube-scheduler-config.yaml:29-31` |
| CRD 层参数 | 数据集层与训练任务层的参数落在 DataSet 与 WarmupTask 两个 CRD 上，不进 ConfigMap | 两个 CRD 的字段不进 ConfigMap | `controller/config/crd/bases/traincache.io_datasets.yaml:106-122` |
| 参数清单文档 | 键、默认值、读取方与修改后需要重启哪个工作负载写在 `docs/PARAMETER-CONFIGURATION.md` | 文档里逐键列出四项 | `docs/PARAMETER-CONFIGURATION.md:13-38` |
| 清单 env 写法 | 五份工作负载清单没有 `value:` 字面量 env：凭证走 Secret，节点名走 Downward API，等于代码默认的参数不写，其余写进工作负载自己 namespace 的 ConfigMap 并用 `configMapKeyRef` 引用 | 五份清单里没有 `value:` 字段 | `controller/deploy/agent/configmap.yaml:15-18` |
| 缺失配置项 | ConfigMap 或被引用的配置项缺失时，读取方 Pod 停在 `CreateContainerConfigError`，不回退到内置默认值 | Pod 停在 `CreateContainerConfigError` | `controller/deploy/agent/configmap.yaml:16-18` |
| 参数生效 | 修改 ConfigMap 的值后重启对应工作负载 | 对应工作负载重新创建 | `docs/PARAMETER-CONFIGURATION.md:6` |
| 双读参数 | `cacheCapacityBytes` 被 Agent 与 Controller 读取，修改后重启两者 | 两处读取同一个键 | `agent/svc/config.go:157-159`、`controller/internal/config/config.go:56` |
| 网关共享参数 | `objstoreEndpoint`、`objstoreBucket`、`objstoreSecure`、`objstoreCompression` 被 Agent 与网关读取，修改后重启两者 | 两处读取同一批键 | `docs/PARAMETER-CONFIGURATION.md:22-25` |

## 版本与镜像一致性

四处版本写法按顺序对齐，任何一处偏离都算不合规。

1. 唯一来源：版本号只由 git tag `vX.Y.Z` 给出。仓库内不单独定义版本号，校验脚本以最新 git tag 为基准。
2. 镜像 tag：仓库清单、kustomization 的 `newTag` 与 chart 的五个镜像默认 tag 都取这一个 tag，逐字相同。候选构建推 `sha-<7 位短 sha>` 标签，发布清单改写成 `@sha256:<digest>`。
3. 二进制注入版本：六个 Dockerfile 的 `ARG VERSION` 默认值等于该 tag，构建时用 `-X main.version=<tag>` 注入到二进制。六个 `main` 包各有一份 `var version = "dev"` 供覆盖。
4. CHANGELOG 标题：发版前在 `CHANGELOG.md` 补一条 `## [vX.Y.Z] - YYYY-MM-DD`，标题唯一、按版本号降序。`## 未发布` 至多一个且排在最前，发版时改成 `vX.Y.Z`。Release 正文取该版本标题之后的段落，取不到则 tag job 失败。

版本号在 Release 转正那一刻才算用掉。候选构建、晋升、附件上传阶段的失败都不消耗版本号，重跑同一个 tag job 仍用同一个版本号。查看旧版本接口用 `git show <tag>:<path>`。

## 发版主链路

一次发版按以下顺序执行。

1. 准备候选：给 `release-candidate.yml` 传 `version`（必填，`vX.Y.Z`）与可选 `sha`，工作流构建六个镜像并推 `sha-<7 位短 sha>` 标签。
2. 渲染候选清单：工作流调 `hack/render-install.sh`，传入六个 digest，产出 `install.yaml`，六个镜像引用全是 `@sha256`。
3. 编译命令行：工作流按 linux/amd64、`CGO_ENABLED=0`、`-trimpath -ldflags "-s -w"` 编译 `traincache` 与 `trainpublish` 两个二进制。
4. 上传候选 artifact：工作流把 `install.yaml`、两个 CLI、`candidate.json` 与 `SHA256SUMS` 上传成 `release-candidate-<7 位短 sha>`，保留 14 天。
5. 验证候选：候选构建成功后 `release-smoke.yml` 自动运行，校验候选文件齐全与哈希、六个 digest 可解析、在临时 kind 集群装机。
6. 打 tag：在候选验证通过之后打 `vX.Y.Z` tag，tag 要落在候选构建后的 14 天内。
7. 晋升与发布：`release.yml` 断言候选 `candidate.json` 的 `version` 与 tag 逐字相等、候选 `sha` 与 tag 指向的提交相同、同一 sha 有成功的 `release-smoke` 运行。三条断言全过才把候选 digest 晋升成 `:vX.Y.Z`。
8. 产出发布物：工作流打镜像 tar，复制候选的 `install.yaml` 与两个 CLI，生成 `SHA256SUMS`，取 `CHANGELOG.md` 里该版本标题之后的段落作为 Release 正文。
9. 转正 Release：工作流先用 `gh release create --draft` 建出带附件的 draft Release，再把它转正。转正那一刻版本号才算用掉。

## 边界与失败处理

| 场景 | 表现 | 处理 |
|---|---|---|
| 集群内镜像拉取失败 | 节点拉不到镜像 | 先在宿主机执行 `docker pull`，再通过 `kind load` 导入集群；清单里的镜像名不添加域名前缀 |
| 基础镜像不在本机 | `hack/build-images.sh` 输出两种名字都没有 | 脚本打印 `docker pull` 与 `docker tag` 两条处理命令后退出，不发起拉取 |
| 拉取问题长时间无法解决 | 节点镜像一直缺失 | 保留当前进度并中断操作，交由用户处理 |
| 节点沿用旧镜像 | `imagePullPolicy` 是 `IfNotPresent`，节点上有同名旧镜像 | 换 digest 才会重拉；需要换镜像时先清理节点上的同名副本 |
| package 不是 Public | 匿名拉镜像失败 | 把 package 可见性改成 Public；仓库 public 不等于 package public |
| 候选与 tag 不一致 | 候选 `candidate.json` 的 `version` 或 `sha` 与 tag 不符 | tag job 停止，不晋升、不建 Release；用同一版本号重建候选 |
| 没有成功的 smoke | 同一 sha 上没有成功的 `release-smoke` 运行 | tag job 停止；先跑候选与 smoke 再打 tag |
| 候选 artifact 超期 | 候选构建超过 14 天 | 同一 sha 重建候选，`version` 不变 |
| 遗留 draft Release | `gh release create` 因同名 Release 已存在而失败 | 先 `gh release delete <tag>` 再重跑 tag job |
| CHANGELOG 取不到正文 | Release 正文为空 | tag job 失败；在 `CHANGELOG.md` 补该版本条目 |
| 版本号消耗 | 候选构建、晋升、附件上传阶段失败 | 不消耗版本号；重跑同一个 tag job 仍用同一个版本号 |
| 查看旧版本接口 | 需要看某个已发布 tag 对应的文件内容 | 用 `git show <tag>:<path>` |
| 缺失配置项 | 读取方 Pod 停在 `CreateContainerConfigError` | 补上被引用的配置项；不回退到内置默认值 |
| 命名空间授权缺失 | DataSet 停在 `Ready=False`，condition 报告 `StorageUnreachable` | 在该 namespace 补 Role 与 RoleBinding，给 ServiceAccount `traincache-controller-manager` 的 `secrets: get` |
| 桶名不一致 | ConfigMap 的 `objstoreBucket` 与 `DataSet.spec.bucket` 不相等，每个块读取失败 | 把两处桶名改成同一个 |
| chart 安装前提不满足 | Kubernetes 低于 1.28 或 Helm 低于 3 | 升级集群或 Helm 后再装 |
| caBundle 缺失 | 带 `traincache.io/checkpoint` 标签的 Pod 被准入拒绝 | 装机时写入签发 CA 的 base64 内容 |
| CRD 版本比代码旧 | `helm upgrade` 不更新 `crds/` 里的 CRD | 用 `kubectl apply -f chart/traincache/crds/` 更新 |

## 外部依赖与代码锚点

| 锚点 | 行为 | 位置 |
|---|---|---|
| 版本基准 | 从最新 git tag 取版本基准，作为全部校验的基准 | hack/verify-release-metadata.sh:12 |
| 清单镜像标签取值 | 部署清单里的镜像只允许 `dev`、当前 tag 或 digest | hack/verify-release-metadata.sh:17-29 |
| kustomization 标签取值 | 五个部署组件的 `newTag` 只允许 `dev` 或当前 tag | hack/verify-release-metadata.sh:37-44 |
| checkpointd 镜像承载 | checkpointd 的取值放在 ConfigMap，webhook 用环境变量读取 | hack/verify-release-metadata.sh:46-59 |
| chart 与清单同源 | chart 的镜像默认 tag 等于 `newTag`，默认 digest 为空，`appVersion` 等于当前 tag | hack/verify-release-metadata.sh:61-100 |
| Dockerfile 版本参数 | 六个 Dockerfile 的 `ARG VERSION` 默认值等于当前 tag，且不设 registry 参数 | hack/verify-release-metadata.sh:104-129 |
| 二进制版本变量 | 六个 main 包各有一份 `var version = "dev"` | hack/verify-release-metadata.sh:131-134 |
| CHANGELOG 标题校验 | 版本标题唯一、降序、日期格式一致，未发布小节至多一个 | hack/verify-release-metadata.sh:136-183 |
| 私有 registry 校验 | 清单里的镜像主机名只允许 `ghcr.io` | hack/verify-release-metadata.sh:185-195 |
| tag 与 CHANGELOG 对齐 | HEAD 上的 `v*` tag 在 CHANGELOG 有条目，发版时该版本是首条 | hack/verify-release-metadata.sh:197-208 |
| 批量构建参数 | `TAG` 默认取仓库清单的版本标签，位置参数给组件名 | hack/build-images.sh:24、47-64 |
| 组件与镜像映射 | 六个组件的 Dockerfile 与镜像名一一对应 | hack/build-images.sh:26-41 |
| 基础镜像本地复用 | 本机带镜像站前缀的副本用 `docker tag` 补成官方短名 | hack/build-images.sh:102-140 |
| 基础镜像缺失处理 | 两种名字都不在本机时打印处理命令并退出 | hack/build-images.sh:142-160 |
| 构建与指纹标签 | 构建时传 `VERSION` 并打 `io.traincache.src-fp` 标签 | hack/build-images.sh:169-177 |
| 发布清单渲染 | 六个 digest 写成 kustomization 的 `images:`，并 patch checkpointd 的 ConfigMap | hack/render-install.sh:33-62 |
| 渲染结果校验 | 渲染结果里没有浮动标签，六条 digest 引用齐全 | hack/render-install.sh:66-75 |
| kind 导入 | 归档只导本机平台，再用 `kind load image-archive` 导入 | hack/kind-load.sh:42-60 |
| chart 与 kustomize 比对 | 默认 values 渲染时两边结果逐字段相等，跳过 Namespace | hack/verify-chart.sh:15-18、37 |
| chart digest 覆盖 | `--set` 覆盖后镜像引用换成 `@sha256` | hack/verify-chart.sh:80-87 |
| chart caBundle 注入 | 两条准入规则的 caBundle 取同一个值 | hack/verify-chart.sh:89-108 |
| 候选产物校验 | `install.yaml` 里六条 digest 引用，校验和逐项对得上 | hack/verify-release-assets.sh:33-38、56-71 |
| 匿名可拉校验 | 六个 GHCR digest 用 `docker manifest inspect` 逐条解析 | hack/verify-release-assets.sh:73-80 |
| 临时集群装机 | 临时 kind 集群按 digest 装 `install.yaml` | hack/release-smoke.sh:47-53 |
| 候选镜像构建 | 六个镜像按 `VERSION` 构建并推 `sha-<7 位短 sha>` 标签 | .github/workflows/release-candidate.yml:60-81 |
| 候选元数据 | `candidate.json` 含 `sha`、`short_sha`、`version`、六个 digest 与 `created_at` | .github/workflows/release-candidate.yml:100-126 |
| 候选 artifact | artifact 名 `release-candidate-<7 位短 sha>`，保留 14 天 | .github/workflows/release-candidate.yml:128-139 |
| 候选校验与装机 | 校验候选文件与 digest，再在临时 kind 集群装机 | .github/workflows/release-smoke.yml:81-88 |
| tag 断言 | 候选 `version`、候选 `sha`、成功的 `release-smoke` 三条断言 | .github/workflows/release.yml:51-77 |
| 镜像晋升 | 候选 digest 晋升成 `:vX.Y.Z`，并检查晋升后的引用含候选 digest | .github/workflows/release.yml:85-102 |
| 发布物收集 | 镜像 tar、候选文件与 `SHA256SUMS` | .github/workflows/release.yml:104-124 |
| Release 正文与转正 | 取 CHANGELOG 正文建 draft Release，再转正 | .github/workflows/release.yml:126-148 |
| 仓库清单镜像标签 | 五个部署镜像的 `newTag` | controller/deploy/kustomization.yaml:22-32 |
| 渲染资源范围 | 渲染只覆盖控制面六个目录，observability 目录不在其中 | controller/deploy/kustomization.yaml:10-17 |
| 组件清单镜像行 | 组件 YAML 里写的是版本标签，由 kustomization 的 `images:` 覆盖 | controller/deploy/manager/deployment.yaml:28 |
| 节点拉取策略 | 组件清单的 `imagePullPolicy` 是 `IfNotPresent` | controller/deploy/manager/deployment.yaml:29 |
| checkpointd 镜像默认值 | ConfigMap 的 `checkpointImage` 承载注入镜像的发布默认值 | controller/deploy/webhook/checkpoint-image.yaml:16 |
| webhook 读取注入镜像 | webhook 用 `CHECKPOINT_IMAGE` 环境变量读 ConfigMap | controller/deploy/webhook/deployment.yaml:37-41 |
| chart 镜像默认值 | 五个镜像的 repository、tag 与 digest 默认值 | chart/traincache/values.yaml:10-30 |
| chart webhook 参数 | 服务端证书 Secret 名、caBundle 与 checkpointd 镜像默认值 | chart/traincache/values.yaml:41-59 |
| chart scheduler 参数 | scheduler 固定在 `kube-system` | chart/traincache/values.yaml:71-74 |
| chart 网关参数 | 网关副本固定 1，不提供 values | chart/traincache/values.yaml:83-90 |
| chart 版本号 | chart 的 `appVersion` 与 `version` | chart/traincache/Chart.yaml:5-6 |
| chart CRD 副本 | DataSet 与 WarmupTask 的 CRD 文件 | chart/traincache/crds/traincache.io_datasets.yaml:1-313 |
| CRD 源文件 | controller 侧的 CRD 源文件，与 chart 里的副本逐字相同 | controller/config/crd/bases/traincache.io_datasets.yaml:1-313 |
| DataSet 存储字段 | `spec.bucket`、`spec.endpoint` 与 `spec.secretRef` 的定义 | controller/config/crd/bases/traincache.io_datasets.yaml:106-122 |
| 预热扇出字段 | `preheatFanout` 默认 2，`preheatFanoutMin` 默认 1 | controller/config/crd/bases/traincache.io_warmuptasks.yaml:228-253 |
| 命名空间级凭据授权 | `traincache` namespace 的 Role 只授 `secrets: get` | controller/deploy/manager/rbac.yaml:64-74 |
| 租户 namespace 授权 | 其他 namespace 的 Role 与 RoleBinding 写法 | controller/e2e/manifests/tenant.yaml:37-62 |
| 运行时参数 | `traincache-config` 的 22 个键 | controller/deploy/agent/configmap.yaml:107-129 |
| 调度器参数 | `traincache-scheduler-config` 的 2 个键与 `scheduler.yaml` | controller/deploy/scheduler/kube-scheduler-config.yaml:29-31 |
| 对象存储实现 | S3 兼容后端的读取、列举与条件写 | core/objectstore/s3.go:44-168 |
| 条件写实现 | `PutObject` 带 `If-None-Match: *` 或 `If-Match`，冲突返回 412 | core/objectstore/s3.go:130-141 |
| 块对象键 | 块对象的键格式 `<dataset>/blocks/<path>#<chunk>` | core/objectstore/blockkey.go:12-14 |
| 客户端 SDK | minio-go v7 | core/go.mod:6 |
| 静态凭据 | SigV4 加静态 accessKey 与 secretKey | core/objectstore/gateway.go:165 |
| 条件写探测 | `trainpublish --probe-conditional-write` 探测后端条件写可用性 | core/cmd/trainpublish/main.go:96 |
| 桶级声明 | 桶根 `_traincache/format.json` 的块大小声明 | core/cmd/trainpublish/format.go:24-33 |
| Agent 监听地址 | Agent 的 gRPC 地址默认 `:9410` | agent/svc/config.go:24 |
| Agent 缓存容量键 | `cacheCapacityBytes` 的读取与默认值 | agent/svc/config.go:157-159 |
| Controller 缓存容量键 | `cacheCapacityBytes` 的读取与默认值 | controller/internal/config/config.go:56 |
| 控制面 Service | 控制面 Service 的端口 9412 | controller/deploy/manager/service.yaml:16-19 |
| 客户端地址覆盖 | `--controller` 与 `TRAINCACHE_CONTROLLER_ENDPOINT` 两个入口 | agent/cmd/traincache/resolve.go:25、46-52 |
| CLI 二进制位置 | gRPC 客户端入口与快照发布器入口 | agent/cmd/traincache/main.go:1-13、core/cmd/trainpublish/main.go:1-21 |
| Agent 镜像内容 | 镜像里带 agentd 与 traincache 两个二进制 | agent/Dockerfile:38-39 |
| 基础镜像与版本参数 | `FROM` 官方短名、`ARG GOPROXY` 与 `ARG VERSION` 的默认值 | agent/Dockerfile:16、19-20、36 |
| 版本注入 | `-X main.version=${VERSION}` 写入二进制 | agent/Dockerfile:33 |
| OrderSource 写端 | sidecar 脚本只用标准库 | agent/ordersrc/ordersrc.py:14、18-21 |
| 训练 Pod 侧注入 | 占位训练容器与 ordersrc sidecar 的写法 | agent/deploy/train-pod.yaml:24-27、56-67 |
| 校验入口 | `verify-metadata` 与 `verify-chart` 两个 Makefile 目标 | Makefile:37-46 |
| 发布入口 | `release-install` 与 `release-smoke` 两个 Makefile 目标 | Makefile:52-60 |
