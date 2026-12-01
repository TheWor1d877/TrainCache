# TrainCache 云对象存储部署指南

TrainCache Agent 通过 `core/objectstore/s3.go` 的 minio-go SDK 访问 S3 兼容存储。服务端可以是 MinIO、腾讯云 COS、阿里云 OSS 或 AWS S3，客户端不依赖 MinIO Server。

## 源站配置

`agent/svc/config.go` 的 `Load()` 读取以下环境变量。

| 变量 | 含义 | 默认 |
|---|---|---|
| `TRAINCACHE_OBJSTORE_ENDPOINT` | 源站域名或 `host:port`，不带 scheme | `127.0.0.1:9000` |
| `TRAINCACHE_OBJSTORE_ACCESS_KEY` | AccessKey | 空 |
| `TRAINCACHE_OBJSTORE_SECRET_KEY` | SecretKey | 空 |
| `TRAINCACHE_OBJSTORE_BUCKET` | 已创建的桶名 | `traincache` |
| `TRAINCACHE_OBJSTORE_SECURE` | `1`/`true`/`yes` 使用 HTTPS | false |
| `TRAINCACHE_OBJSTORE_COMPRESSION` | `1`/`true`/`yes` 声明 gzip | false |
| `TRAINCACHE_FETCH_RANGE_PARALLEL` | 每块拆成四条 Range GET 并行下载 | true |
| `TRAINCACHE_OBJSTORE_PROBE_CONDITIONAL_WRITE` | 装配期探测条件写 | false |

凭证为空时匿名访问。`agent/svc/assemble.go:103-120` 只构造客户端，不验证网络与凭证；参数或客户端构造失败会使启动返回错误。源站访问失败会在后续读取、写入或条件写探测中暴露。

`agent/svc/assemble.go:170-173` 将 Range 并行开关传给下载器。`core/objectstore/store.go:44-52` 定义 `RangeStore.GetRange`，读取闭区间 `[start,end]`；下载器对支持区间读取的后端启用并行分片。

## 对象布局与提交

v1 使用单桶，dataset 通过对象键前缀隔离。

| 对象键 | 内容 | 生成位置 |
|---|---|---|
| `dataset/<dataset>/CURRENT` | 当前快照 ID 与 manifest 指纹 | `core/index/format.go` |
| `dataset/<dataset>/snapshots/<id>/manifest.json` | 快照清单 | `core/index/format.go` |
| `dataset/<dataset>/snapshots/<id>/shard-<fp8>.idx` | 索引分片 | `core/index/format.go` |
| `dataset/<dataset>/readers/<nodeid>.json` | 读者心跳 | `core/index/readers.go` |
| `<dataset>/blocks/<path>#<chunk>` | 裸数据块 | `core/objectstore/blockkey.go` |

桶根 `_traincache/format.json` 保存 `{"version":1,"chunkSize":N}`。发布器首次创建，之后只读；已有桶的块大小必须与声明一致。

`core/index/writer.go:257-307` 先读回 manifest、校验索引分片与块，再调用 `PutIfMatch(CURRENT, ..., expectedETag)`。条件写冲突返回 `index: commit conflict`，其他错误返回 `index: commit CURRENT`。提交失败会触发本次新上传对象的尽力清理；调用方按错误决定是否重试整个发布。

条件写探测开启后，Agent 用临时键和不匹配的 ETag 调用 `PutIfMatch`，期望 412。`agent/svc/assemble.go:196-205` 在探测失败时输出 WARN 并继续启动，成功时只写指标。指标 `traincache_objectstore_conditional_write_supported` 在未开启探测时保持 0，因此 0 需结合探测开关判读。探测失败不触发乐观写回退。

## 合并回源网关

网关默认关闭，配置非空 `TRAINCACHE_GATEWAY_ENDPOINT` 后启用。`TRAINCACHE_GATEWAY_SECURE` 独立控制 Agent 到网关的 TLS，默认 false；`TRAINCACHE_OBJSTORE_ENDPOINT` 与 `TRAINCACHE_OBJSTORE_SECURE` 始终描述源站。

| 请求 | 网关开启后的路由 |
|---|---|
| `GetObject`、`GetRange` | Agent 经网关读取 |
| `Put`、`Delete`、`GetETag`、`PutIfMatch`、`List` | Agent 直连源站 |

`agent/svc/backend.go:49-128` 对两种读取使用相同的后端选择与降级规则。网关不可用、传输失败或超时时进入退避；未向调用方写出字节的请求才允许同次直连源站。写请求由源站条件写提交。网关与 Agent 共用源站凭证，Secret 名均为 `traincache-objstore`，键为 `accessKey`、`secretKey`。

## 清单接入

`controller/deploy/agent/daemonset.yaml` 以 DaemonSet 运行 Agent，每个节点一个实例。它从 `traincache-config` 读取 `objstoreEndpoint`、`objstoreBucket`、`objstoreSecure`、`objstoreCompression`、`fetchRangeParallel`、`gatewayEndpoint`、`gatewaySecure`，从 `traincache-objstore` 读取凭证。ConfigMap 缺少被引用的键会阻止容器启动。

清单默认值为 MinIO 地址 `minio.minio.svc.cluster.local:9000`、桶 `traincache`、源站与网关均关闭 TLS、网关地址为空。`prefetchLookahead` 为 `16`，`cacheCapacityBytes` 为 `0`，`evictPolicy` 为 `heat`，`evictInterval` 为 `30s`。`startupWindowBytes` 为 `536870912`，`maxFillFraction` 为 `0.125`。

Helm chart 位于 `chart/traincache`。凭证 Secret 由 `objstore.existingSecret` 指定，默认 `traincache-objstore`。接入云存储时保持清单引用的键存在，替换源站地址、桶和 TLS 开关。

```bash
kubectl -n traincache create secret generic traincache-objstore \
  --from-literal=accessKey='<AccessKey>' \
  --from-literal=secretKey='<SecretKey>'
```

训练节点需带手工标签 `traincache.io/s3-access=true`，TrainCache 组件不写该标签。

## webhook 证书

`controller/deploy/webhook/deployment.yaml` 将 Secret `traincache-webhook-tls` 挂到 `/tmp/k8s-webhook-server/serving-certs`。静态清单 `controller/deploy/webhook/mutatingwebhook.yaml` 的两条规则均保留空 `caBundle`，安装方填入服务证书的签发 CA。

`pods.traincache.io` 的 `failurePolicy` 为 `Ignore`，证书失效时 Pod 仍可创建，WarmupTask 记录 `Condition GateInjectionDegraded`。`pods-checkpoint.traincache.io` 的 `failurePolicy` 为 `Fail`，证书失效时拒绝创建带 checkpoint 标签的 Pod。

Helm 用 `webhook.existingSecret` 指定证书 Secret，默认 `traincache-webhook-tls`；用 `webhook.caBundle` 传入 CA，安装时写入两条规则。`controller/e2e/run.sh` 与 `hack/release-smoke.sh` 的自签证书填充属于测试装置。

## 验收

Agent 启动成功不表示源站可达。先确认 Pod Running，再观察实际读取或发布日志；凭证错误、DNS 失败与连接超时在对应请求中返回。

```bash
kubectl -n traincache get pods -l app.kubernetes.io/name=traincache-agentd
curl -s localhost:9411/metrics | grep conditional_write_supported
```

开启条件写探测后，三大云厂商的指标期望为 1；未开启时该指标为 0。网络或凭证故障可通过实际读取复现：

```bash
mc alias set mycos https://cos.ap-guangzhou.myqcloud.com '<SecretId>' '<SecretKey>'
mc ls mycos/
mc put mycos/my-train-data/test-key.txt "hello world"
mc --etag="00000000000000000000000000000000" put mycos/my-train-data/test-key.txt "should fail"
```

最后一条命令应返回 412。COS 示例端点为 `cos.<region>.myqcloud.com`，OSS 为 `oss-<region>.aliyuncs.com`，S3 为 `s3.<region>.amazonaws.com`。

## 最小权限

专用子用户只授权目标桶。COS 策略可授予 `cos:GetObject`、`cos:PutObject`、`cos:DeleteObject`，桶级授予 `cos:ListBucket`、`cos:GetBucketLocation`，资源限定到桶及其对象。OSS 与 S3 使用对应的 `oss:*`、`s3:*` 动作名，并按桶和对象前缀收紧 Resource。
