`traincache` 是 Agent 的 gRPC 客户端，子命令有 `prefetch`、`node status`、`status`、`ls`、`resolve`，源码在 `agent/cmd/traincache`。
`trainpublish` 把本地 tar 切块上传到对象存储并提交一次索引快照，源码在 `core/cmd/trainpublish`。
`traincacheds` 列举、统计、删除与回收对象存储里的数据集索引，源码在 `core/cmd/traincacheds`。
`traincache` 与 Agent 同 tag 构建、随 Agent 镜像分发，没有版本查询命令，版本以镜像 tag 为准。

## 公共参数

| flag | 类型 | 默认值 | 必填 | 说明 |
|---|---|---|---|---|
| `--endpoint` | string | 空 | 否 | Agent 的 gRPC 地址，非空时直接用它建连；`resolve` 没有这个 flag |
| `--controller` | string | 环境变量 `TRAINCACHE_CONTROLLER_ENDPOINT`，未设置时 `traincache-controller-manager.traincache.svc:9412` | 否 | 控制面地址，按节点名解析 Agent 地址时向它发起查询；不带 scheme 时按 `http://` 处理；`ls` 注册了它但用不到 |
| `--node` | string | 空 | `prefetch`、`node status`、`status`、`resolve` 必填，`ls` 没有 | 目标节点名，填入请求的 `node`；`--endpoint` 留空时还用它解析地址；CLI 只校验非空，节点名与实际目标不符由 Agent 拒绝 |
| `--task-id` | string | 空 | `prefetch`、`status` 必填 | 预热任务 ID，填入请求的 `task_id`；`prefetch` 里同时是幂等键，同一 id 提交不同内容时 Agent 返回 `AlreadyExists` |
| `--dataset` | string | 空 | `ls` 必填，`prefetch` 带 `--files` 时必填 | dataset 名，填入请求的 `dataset`；`ls` 留空时本地报 `ls: --dataset 必填` 并退出 2，不发 RPC |
| `--snapshot-id` | string | 空，即当前 CURRENT | 否 | 快照 ID，填入请求的 `snapshot_id` |

每个子命令在自己的 FlagSet 上注册这些 flag，所以 flag 必须写在子命令之后；`traincache --endpoint X prefetch ...` 被当成未知子命令，退出 2。连接惰性建立，第一次 RPC 才拨号，每 RPC 的 context 超时 10 秒。

地址解析，`--endpoint` 非空时直接用它，留空时按顺序取第一个命中的结果：

1. `--node` 为空：用 `127.0.0.1:9410`。
2. 环境变量 `NODE_NAME` 等于 `--node`：用 `127.0.0.1:9410`。
3. 其余情况：向控制面发 `GET /resolve?node=<节点名>`，响应体是候选地址的 JSON 数组，按数组顺序逐个试连，用第一个连上的。

控制面非 200 响应、数组为空、控制面不可达、候选全部连不上都退出 1；单个候选试连超时 2 秒。试连判据是 gRPC 连接进入 Ready，端口可连但没有 Agent 应答不算连上。

## traincache prefetch

```
traincache prefetch --path PATH --node NODE (--chunks PATH:CHUNK,... | --files TAR,...) [--dataset NAME] [--snapshot-id ID] [--priority p0|p1|p2|p3]
```

| flag | 类型 | 默认值 | 必填 | 说明 |
|---|---|---|---|---|
| `--path` | string | 空 | 是 | 数据路径前缀，作为请求 `prefixes` 的唯一元素 |
| `--chunks` | string | 空 | 与 `--files` 二选一 | 逗号分隔的精确块清单，每项形如 `path:chunk`，填成请求 `chunks` 里的一个 `ChunkRef` |
| `--files` | string | 空 | 与 `--chunks` 二选一，且要同时给 `--dataset` | 逗号分隔的 tar 分片名，CLI 先调 `ListSnapshot` 展开成分片里的块，再填入请求 `chunks` |
| `--priority` | string | `p0` | 否 | 预取优先级，取值 `p0`、`p1`、`p2`、`p3`，大小写与首尾空格不敏感，映射到 `PreheatPriority` 枚举的 `P0` 到 `P3` |

调 `PreheatService.SubmitPreheat`，`generation` 字段不设置。`--chunks` 的每项按最后一个冒号切成 `path` 与 `chunk`，`chunk` 须为非负整数。`--files` 的展开顺序：调 `NodeService.ListSnapshot`，请求带 `dataset`、`snapshot_id`，`prefix` 留空；用快照条目的 `path` 精确匹配分片名，同一分片名只处理一次，处理顺序按命令行给出的顺序，分片内按 `chunk` 升序；每个命中条目生成一个 `ChunkRef`。

参数错误的 stderr 文案（均附用法，退出 2）：`prefetch: --task-id 与 --path 与 --node 必填`、`prefetch: --chunks 与 --files 只能给一个`、`prefetch: --chunks 或 --files 至少给一个`、`prefetch: --files 需要 --dataset 才能展开分片`、`prefetch: --priority="p9" 非法(仅支持 p0|p1|p2|p3)`、`prefetch: 块 "abc" 非法(需为 path:chunk)`。有分片名在快照里一个条目都没命中时，stderr 打印 `traincache: prefetch: 快照中找不到分片 <逗号分隔的分片名>`，退出 1。

输出固定一行 `accepted=<bool> task_id=<id> <message>`，三个字段取自响应；`accepted=false` 仍退出 0，拒绝原因在 `message` 里；`message` 为空时行尾留一个空格。

## traincache node status

用法 `traincache node status --node NODE [--item agent|catalog|space|tasks|rescan]`。

| flag | 类型 | 默认值 | 必填 | 说明 |
|---|---|---|---|---|
| `--item` | string | 空，即全量 | 否 | 只输出指定的一项；空串映射到 `UNSPECIFIED`，取值 `agent`、`catalog`、`space`、`tasks`、`rescan`，大小写与首尾空格不敏感，不支持缩写，非法取值打印 `node status: --item="x" 非法(仅支持 agent|catalog|space|tasks|rescan)` 并退出 2 |

调 `NodeService.GetNodeStatus`。输出是两列表格（键、值），左对齐，列间两空格；`NODE` 行总是第一行：

| 键 | 出现时机 | 值 |
|---|---|---|
| `NODE` | 总是 | 响应里的 `node` |
| `AGENT` | 全量、`--item agent` | `true` 或 `false` |
| `CACHE_ROOT`、`CACHED_BYTES`、`FREE_BYTES` | 全量、`--item space` | 缓存根目录路径、已缓存字节数、剩余空间字节数，后两者十进制 |
| `RUNNING_TASKS` | 全量、`--item tasks` | 运行中的预热任务数，十进制 |
| `RESCAN_PHASE` | 全量、`--item rescan` | `SAMPLING`、`FULL_SCAN`、`DONE`；响应未带 rescan 时为 `-` |
| `CATALOG` | 仅 `--item catalog` | 每个已登记 dataset/snapshot 一行，形如 `<dataset>/<snapshot> shards=<n> entries=<n>`；catalog 为空时没有这组行 |

`traincache node` 不带子命令打印 `traincache: node 需要子命令(status)`，未知子命令打印 `traincache: 未知 node 子命令 "x"(仅支持 status)`，都退出 2。

## traincache status

用法 `traincache status --node NODE --task-id ID`。无独有 flag。调 `PreheatService.GetPreheatStatus`，请求只带 `task_id`，`--node` 不参与请求、只用于建连。输出是两列表格，行序固定：

| 键 | 值 |
|---|---|
| `TASK_ID` | 任务 id |
| `NODE` | 响应里的 `node` |
| `PATHS` | 响应 `paths` 用逗号拼接，无空格 |
| `STATE` | `QUEUED`、`RUNNING`、`DONE`、`ERROR` |
| `TOTAL_BLOCKS`、`COMPLETED_BLOCKS`、`FAILED_BLOCKS` | 总块数、已完成块数、失败块数，十进制 |
| `STARTED_AT`、`UPDATED_AT` | 开始时间与最近更新时间，RFC3339，时间戳缺失或非法为 `-` |

## traincache ls

用法 `traincache ls --dataset NAME [--snapshot-id ID] [--prefix P] [--chunks]`。

| flag | 类型 | 默认值 | 必填 | 说明 |
|---|---|---|---|---|
| `--prefix` | string | 空，即不过滤 | 否 | 路径前缀过滤，填入请求的 `prefix` |
| `--chunks` | bool | `false` | 否 | 展开到块级明细；默认按文件聚合，只影响输出形态 |

调一次 `NodeService.ListSnapshot`，请求带 `dataset`、`snapshot_id`、`prefix`。输出带表头，左对齐，列间两空格，数字十进制：默认表头为 `FILE  CHUNKS  BYTES`，一个 tar 分片一行，三列是条目路径、块数、字节合计；带 `--chunks` 时表头为 `FILE  CHUNK  BYTES`，一个块一行，三列是条目路径、块序号（从 0 起）、字节数。

文件级按 `FILE` 字节序升序，块级按 `(FILE, CHUNK)` 升序；无匹配条目时只输出表头，退出 0。

## traincache resolve

用法 `traincache resolve --node NODE`。只有 `--controller` 与 `--node` 两个 flag，传 `--endpoint` 按 flag 解析失败退出 2；`--node` 为空时打印 `resolve: --node 必填` 并退出 2。

输出是候选地址，每行一个，如 `10.0.0.5:9410`，顺序就是 `prefetch`、`node status`、`status` 拨号时的试连顺序。不建 gRPC 连接，也不试连候选地址，只查控制面；控制面非 200 响应或不可达时打印错误，退出 1。

## 退出码

- `0`：成功，含 `accepted=false`、`ls` 无匹配条目；`help`、`-h`、`--help`（含 `node` 层的 help）也返回 0。
- `1`：建连或寻址失败（控制面不可达、非 200 响应、节点没有 Agent 地址、候选全部连不上）；RPC 失败时任一 gRPC 状态码（超时、`Unavailable`、`InvalidArgument`、`NotFound`、`AlreadyExists`、`Unimplemented`）都归此码；`prefetch --files` 在快照里找不到分片。
- `2`：无参数；未知子命令；`node` 缺子命令或未知 node 子命令；flag 解析失败；出现位置参数；必填 flag 为空；`--chunks` 与 `--files` 同时给或都没给、`--files` 缺 `--dataset`、`--chunks` 项格式非法；`--priority` 或 `--item` 取值非法。

## trainpublish

```
trainpublish --dataset NAME [options] <tar> [<tar>...]
trainpublish --dataset NAME --check-dataset PATH
```

| flag | 类型 | 默认值 | 必填 | 说明 |
|---|---|---|---|---|
| `--dataset` | string | 空 | 是 | 目标 dataset 名，写入 `dataset/<name>/` 前缀，须与 DataSet 的 `spec.datasetName` 一致 |
| `--endpoint` | string | 环境变量 `TRAINCACHE_OBJSTORE_ENDPOINT`，未设置时 `127.0.0.1:9000` | 否 | S3 兼容端点，不带 scheme |
| `--access-key` | string | 环境变量 `TRAINCACHE_OBJSTORE_ACCESS_KEY` | 否 | 静态 AK |
| `--secret-key` | string | 环境变量 `TRAINCACHE_OBJSTORE_SECRET_KEY` | 否 | 静态 SK |
| `--bucket` | string | 环境变量 `TRAINCACHE_OBJSTORE_BUCKET`，未设置时 `traincache` | 否 | 桶名，单桶 |
| `--secure` | bool | 环境变量 `TRAINCACHE_OBJSTORE_SECURE`，取 `1`、`true`、`yes` 为真 | 否 | 用 TLS 连对象存储 |
| `--chunk-size` | int64 | `67108864` | 否 | 切块字节数，须大于 0；只在空桶首次发布生效，桶里已有声明时沿用声明值，显式传入不同值时退出 1 |
| `--concurrency` | int | `4` | 否 | 并发上传数，须大于 0 |
| `--work-dir` | string | 空，即系统临时目录 | 否 | 临时目录的父目录，其下再建一个 `trainpublish-` 前缀目录 |
| `--keep-work-dir` | bool | `false` | 否 | 保留临时目录，并在 stderr 打印 `trainpublish: keeping work dir <dir>` |
| `--probe-conditional-write` | bool | 环境变量 `TRAINCACHE_OBJSTORE_PROBE_CONDITIONAL_WRITE` | 否 | 发布前探测后端条件写，探测失败退出 1 |
| `--check-dataset` | string | 空 | 否 | 只校验模式：读桶里的格式声明并校验该 DataSet 文件，不上传、不推进 CURRENT；设置时 `--dataset` 必填且不能带 tar 位置参数 |

flag 显式值优先于环境变量。桶格式声明写在对象键 `_traincache/format.json`，内容 `{"version":1,"chunkSize":<int64>}`：首次发布用条件写（`If-None-Match: *`）写入，并发首次发布只有一个进程写成功、其余回读已有声明；后端不支持条件写、声明里的 `version` 不是 1、`chunkSize` 不大于 0 都退出 1。每个 tar 的 `Path` 取 `filepath.Base`，重复文件名返回 `ErrDuplicatePath`，退出 1。

```
trainpublish --dataset coco --bucket traincache \
  --chunk-size 67108864 /data/coco-000.tar /data/coco-001.tar
# snapID=20261026T120000Z-a1b2c3 entries=1000000 bytes=68719476736 unique_blocks=980000
trainpublish --dataset coco --bucket traincache --check-dataset /data/coco-dataset.yaml
# ok dataset=coco chunk_size=67108864 dataset_file=/data/coco-dataset.yaml
```

退出码：`0` 发布成功或校验通过；`1` 文件打开、对象存储、格式声明、探测、发布失败，`--check-dataset` 校验不一致，或桶里还没有格式声明；`2` 缺 `--dataset`、没有 tar 参数、`--chunk-size` 或 `--concurrency` 不大于 0（仅发布模式校验）、`--check-dataset` 与 tar 位置参数同时出现、flag 解析失败。

## traincacheds

```
traincacheds ls datasets
traincacheds ls snapshots <ds>
traincacheds ls entries   <ds> [--prefix p/] [--limit n]
traincacheds stat         <ds> [--path p.tar]
traincacheds rm           <ds> (--path p.tar[,p.tar] | --prefix p/) [--dry-run] [--yes]
traincacheds gc           <ds> [--orphan-blocks] [--orphan-grace 24h] [--dry-run] [--yes]
```

| flag | 类型 | 默认值 | 必填 | 说明 |
|---|---|---|---|---|
| `--endpoint` | string | 环境变量 `TRAINCACHE_OBJSTORE_ENDPOINT`，未设置时 `127.0.0.1:9000` | 否 | S3 兼容端点，不带 scheme |
| `--access-key` | string | 环境变量 `TRAINCACHE_OBJSTORE_ACCESS_KEY` | 否 | 静态 AK |
| `--secret-key` | string | 环境变量 `TRAINCACHE_OBJSTORE_SECRET_KEY` | 否 | 静态 SK |
| `--bucket` | string | 环境变量 `TRAINCACHE_OBJSTORE_BUCKET`，未设置时 `traincache` | 否 | 桶名，单桶 |
| `--secure` | bool | 环境变量 `TRAINCACHE_OBJSTORE_SECURE` | 否 | 用 TLS 连对象存储 |
| `--prefix` | string | 空 | 否 | `ls entries` 的路径前缀过滤；`rm` 的前缀，展开成待删条目 |
| `--limit` | int | `0`，即不限 | 否 | `ls entries` 只保留前 n 条，不得小于 0 |
| `--path` | string | 空 | `rm` 必填（与 `--prefix` 二选一） | `stat` 只统计该路径下的条目；`rm` 是逗号分隔的待删路径，去空项并按首次出现去重 |
| `--dry-run` | bool | `false` | 否 | `rm`、`gc` 只报告不落盘，覆盖 `--yes` |
| `--yes` | bool | `false` | 否 | `rm`、`gc` 真正落盘；不带时只预览 |
| `--orphan-blocks` | bool | `false` | 否 | `gc` 附带删除不被任何快照引用的远端块对象 |
| `--orphan-grace` | duration | `24h` | 否 | `gc --orphan-blocks` 的最小区块年龄，不得小于 0，且必须与 `--orphan-blocks` 一起给 |

前五个对象存储 flag 对所有动词可用。各动词额外允许的 flag：`ls datasets`、`ls snapshots` 没有；`ls entries` 是 `--prefix`、`--limit`；`stat` 是 `--path`；`rm` 是 `--path`、`--prefix`、`--dry-run`、`--yes`；`gc` 是 `--dry-run`、`--yes`、`--orphan-blocks`、`--orphan-grace`。白名单外的 flag 打印 `flag --x does not apply to this command` 与用法，退出 2；`--` 之后的参数全部按位置参数处理。

- `ls datasets`：每行一个数据集名，判据是存在 `dataset/<数据集名>/CURRENT`；无匹配时不输出任何行。
- `ls snapshots <ds>`：每行一个快照 ID，CURRENT 指向的那行行尾加 ` current`；CURRENT 不存在时不加标记。
- `ls entries <ds>`：每行 `<path> <chunk> <size> <fp>`。
- `stat <ds>`：打印 `dataset=<ds> snapshot=<id> shards=<n> entries=<n>`；带 `--path` 时追加 `paths=<n> bytes=<n>`，`entries` 按过滤后的条目计，`shards` 仍是当前 manifest 的分片数。
- `rm`：无命中时打印 `nothing to remove`；预览打印 `would remove entries=<n> paths=<n> bytes=<n>`；落盘打印 `removed entries=<n> paths=<n> bytes=<n> snapshot=<id>`，`snapshot` 是本次提交的新快照 ID。删除只走提交新快照这条路，`--prefix` 的展开在 CLI 侧完成。
- `gc`：触发一次对象存储侧回收，删掉不再被引用的快照对象。孤儿块候选在删快照对象之前、用删除前的快照集合算好，预览与落盘看到同一批候选。

```
traincacheds gc coco
# would remove objects=2
traincacheds gc coco --orphan-blocks --yes
# removed objects=2 orphan_blocks=1 orphan_bytes=67108864
```

退出码：`0` 成功或预览正常结束；`1` 对象存储故障、数据集没有 CURRENT、CURRENT 段数不符、CURRENT 指向的 manifest 缺失或损坏、`gc --orphan-blocks` 删块失败；`2` 未知动词、`ls` 子命令不认识、位置参数个数不对、flag 不属于该动词、`rm` 的 `--path` 与 `--prefix` 同时给或都没给、`--limit` 小于 0、`--orphan-grace` 不带 `--orphan-blocks`、`--orphan-grace` 小于 0、带值 flag 缺值。
