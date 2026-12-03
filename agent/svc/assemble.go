package svc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"traincache/agent/collector"
	"traincache/agent/evictor"
	"traincache/agent/logagg"
	"traincache/agent/metrics"
	"traincache/agent/ordersource"
	"traincache/agent/prefetch"
	"traincache/agent/rescan"
	"traincache/core/cas"
	"traincache/core/fetch"
	"traincache/core/index"
	"traincache/core/objectstore"
)

// prefetchLookahead 是邻域预取提前量与淘汰硬保护窗口的默认值(16;
// 设计《回收与磁盘淘汰》"cursor 起 lookahead 块")。保留为 const 供测试引用。
// lookahead 是运行时值,由 TRAINCACHE_PREFETCH_LOOKAHEAD 环境变量覆盖
// (装配期一次性设置,无并发写);生产代码统一使用 lookahead。
const prefetchLookahead = 16

var lookahead = prefetchLookahead

// envEvictPolicy / envPrefetchLookahead 是 M4 淘汰策略与预取提前量的环境变量名。
const (
	envEvictPolicy       = "TRAINCACHE_EVICT_POLICY"
	envPrefetchLookahead = "TRAINCACHE_PREFETCH_LOOKAHEAD"
)

// defaultEvictPolicy 是默认淘汰策略名(M4:heat 档行为不变)。
const defaultEvictPolicy = "heat"

// selfOpenGuardTTL 是 Agent 自打开守卫的有效期(D36;覆盖 inotify 轮询与处理延迟)。
const selfOpenGuardTTL = 3 * time.Second

// Agent 是 svc 装配产物:持有配置与各子模块实例(设计《架构与依赖方向》:svc 是装配层;导出字段
// 供接线测试与探针注入)。collector 装配期构造,订单上下文由 provider 注入(D48),
// 不再绑 ring。
type Agent struct {
	Cfg         Config
	Metrics     *metrics.Registry
	Orders      *OrderDiscovery
	Prefetch    *PrefetchManager     // per-dataset 预取资源(§7.3)
	Preheat     *PreheatTasks        // 预热任务状态机(§7.2)
	CS          *cas.Store           // 本地 CAS
	Fetcher     *fetch.Fetcher       // 回源取数
	ObjectStore objectstore.Store    // 对象存储(装配注入点:生产 S3 兼容后端 / 测试 Mock)
	Rescan      *rescan.Rescanner    // 重扫描与坏块修复(M4/D28)
	Collector   *collector.Collector // 采集层(M5/D48;装配期构造,StartBackground 启动)
	Evictor     *evictor.Evictor     // 磁盘淘汰循环(M6/§7.6)
	HookSock    *HookSock            // 钩子收端(M5/§5.4)
	// LogAgg 是 60s 汇总日志聚合器(logging.md 的汇总行一节):下载与缓存两类汇总共用一条
	// ticker,由 StartBackground 启动;nil 表示不记汇总(仅测试装配)。
	LogAgg *logagg.Aggregator
	// ReaderRegistry 是 D38 读者登记器(设计《快照与回收》):声明本节点跟随的 snapID,
	// 供 GC 按读者确认删除。装配期构造,StartBackground 起心跳。
	ReaderRegistry *index.ReaderRegistry

	// selfOpen 是 Agent 自打开守卫(D36):prefetch/fetch/rescan/backfill/stall 归因的
	// 本地块读取先 Mark,collector 的 inotify 兜底以 SelfOpened 过滤。nil 安全。
	selfOpen *prefetch.SelfOpenGuard

	// localGCOnce 保证本地副本清扫循环只起一次(StartBackground 可能被重复调用;
	// 循环生命周期取首次注入的 signal ctx)。
	localGCOnce sync.Once

	// M9 阶段/归因骨架(D35;装配期构造,业务逻辑由 M9 填写)。
	phase *phaseTracker
	stall *stallAttributor

	// sourceState 是网关降级状态机(8.1 §4.3);TRAINCACHE_GATEWAY_ENDPOINT 为空时为 nil
	// (未启用网关,ObjectStore 即源站 store)。
	sourceState *sourceState
}

// gatewayRegion 是网关客户端的固定 SigV4 区域:非空可避免 minio-go 先发
// GET /<bucket>?location=,网关对外只需处理 GET 与 HEAD 对象请求。
const gatewayRegion = "us-east-1"

// gatewayMaxRetries 是网关客户端的 SDK 重试次数(8.1 §4.2/§6.5)。网关的 503
// (XTraincacheGatewayUnavailable / XTraincacheGatewaySlowDown)是控制信号:准入拒绝
// 应快速回退直连、网关下线应快速降级,不允许 SDK 按默认 10 次指数退避放大重试。
// minio-go v7.3.0 的该字段语义是「总尝试次数」,1 表示最多 1 次尝试(不重试),
// 远低于「最多 2 次」的上限。
const gatewayMaxRetries = 1

// Assemble 构造并持有子模块实例(依赖方向 cmd → svc → 子模块 → core 单向无环,设计《架构与依赖方向》):
// cas → objectstore(S3 兼容客户端)→ fetch → …(装配序见 assembleWith)。
//
// 网关接线(8.1 §4.3/§4.4):GatewayEndpoint 为空时与改动前完全一致,只构造源站 store;
// 非空时再构造网关 store 并包成 backendStore(Get 走选择器,其余方法直连源站)。
func Assemble(cfg Config) (*Agent, error) {
	store, err := objectstore.NewSourceS3Store(cfg.ObjstoreEndpoint, cfg.ObjstoreAccessKey,
		cfg.ObjstoreSecretKey, cfg.ObjstoreBucket, cfg.ObjstoreSecure,
		objectstore.Options{Compression: cfg.ObjstoreCompression})
	if err != nil {
		return nil, err
	}
	if cfg.GatewayEndpoint == "" {
		return assembleWith(store, cfg)
	}

	// 网关与 Agent 共用源站凭证/桶(8.1 §1.4);到网关的 TLS 由 GatewaySecure 独立控制。
	gateway, err := objectstore.NewS3StoreWithOptions(cfg.GatewayEndpoint, cfg.ObjstoreAccessKey,
		cfg.ObjstoreSecretKey, cfg.ObjstoreBucket, cfg.GatewaySecure,
		objectstore.Options{
			Region:      gatewayRegion,
			MaxRetries:  gatewayMaxRetries,
			Compression: cfg.ObjstoreCompression,
		})
	if err != nil {
		return nil, err
	}
	backend := newBackendStore(store, gateway)

	ag, err := assembleWith(backend, cfg)
	if err != nil {
		return nil, err
	}
	ag.sourceState = backend.state
	if ag.Metrics != nil {
		backend.state.setObservers(ag.Metrics.SetSourceMode, ag.Metrics.IncGatewayFallback)
		// 启动即把当前模式写进 gauge(配置网关 → 1)。
		ag.Metrics.SetSourceMode(backend.state.snapshotMode())
	}
	return ag, nil
}

// assembleWith 是 Assemble 的可测内核(objectstore 注入:生产 S3 兼容后端,测试 objectstore.Mock)。
// 构造序(设计裁决):cas → fetch → metrics(带 node 标签)→ PrefetchManager(+回调注入)
// → PreheatTasks → Rescan(catalogFor 复用 bundle)→ HookSock → Evictor → OrderDiscovery
// (+首 ring 回调);collector 由该回调在首个 ring 发现时构造并启动。
func assembleWith(obj objectstore.Store, cfg Config) (*Agent, error) {
	// M4:TRAINCACHE_PREFETCH_LOOKAHEAD 覆盖预取提前量(默认 16;装配期一次性设置)。
	if n, err := envPositiveInt(envPrefetchLookahead, lookahead); err == nil {
		lookahead = n
	} else {
		return nil, err
	}

	// M4:TRAINCACHE_EVICT_POLICY 选择淘汰策略(默认 heat;未知策略名拒绝启动)。
	policy, err := newEvictPolicyFromEnv()
	if err != nil {
		return nil, err
	}

	ag := &Agent{Cfg: cfg, ObjectStore: obj}

	cs, err := cas.New(cfg.CacheRoot, verifyLevel(cfg.Verify))
	if err != nil {
		return nil, err
	}
	ag.CS = cs

	// D36 self-open guard:fetch 在读回校验前登记指纹(通用钩子,core 不依赖 prefetch)。
	// 最早安装在 cas.Store 实例上(Open 前置观察者):本进程任何经 Store.Open 的读打开
	// (Commit 校验、fetch 读回、rescan/backfill 等)都登记为自打开;显式 Mark 点保留
	// (幂等无害)。必须在 fetch/prefetcher/rescan/backfill 构造之前完成。
	ag.selfOpen = prefetch.NewSelfOpenGuard(selfOpenGuardTTL)
	ag.Fetcher = fetch.New(obj, cs, fetch.Options{
		OnLocalOpen:   ag.selfOpen.Mark,
		RangeParallel: cfg.FetchRangeParallel, // 默认打开:每个块拆成 4 条 Range GET 并行取
	})

	// 指标层带 node 标签(traincache_agent_up / agent_degraded;设计《指标清单》 node 为第二正交维度)。
	ag.Metrics = metrics.New(metrics.Config{
		DatasetWhitelist: cfg.DatasetWhitelist,
		Node:             cfg.NodeName.String(),
	})
	// logging.md 的汇总行一节:逐块下载与缓存命中共用一个 60s 汇总聚合器(单 ticker);
	// 逐块明细走 Debug 采样,Info 只留窗口汇总。
	ag.LogAgg = logagg.New(logagg.Options{Verify: cfg.Verify})

	// M9 阶段跟踪器(窗口 K 取 lookahead)。
	ag.phase = newPhaseTracker(lookahead)
	ag.Prefetch = NewPrefetchManager(obj, cs, ag.Fetcher, ag.Metrics)
	ag.Prefetch.SetCacheCapacityBytes(cfg.CacheCapacityBytes) // 订单预取降级判据(字节维度)
	ag.Prefetch.SetSelfOpenGuard(ag.selfOpen)                 // D36:各 dataset 预取器的本地命中/读回打开
	ag.Prefetch.SetLogAggregator(ag.LogAgg)                   // logging.md 的汇总行一节:逐块下载计入 60s 汇总
	// D45/D38(设计《快照与回收》):快照跟随周期 + 读者登记器(grace = 2*刷新周期,
	// 与 core ReaderGrace 默认口径一致)。Follow/心跳由 StartBackground 注入 ctx 后启动。
	interval := cfg.indexRefreshInterval()
	ag.ReaderRegistry = index.NewReaderRegistry(obj, cfg.NodeName.String(), 2*interval)
	ag.Prefetch.SetIndexFollow(interval, ag.ReaderRegistry)
	// D40(设计《快照与回收》):条件写探测(默认关闭;不支持/失败只告警,不阻止启动)。
	if cfg.ObjstoreProbeConditionalWrite {
		probeCtx, cancel := context.WithTimeout(context.Background(), conditionalWriteProbeTimeout)
		probeErr := objectstore.ProbeConditionalWrite(probeCtx, obj)
		cancel()
		ag.Metrics.SetObjectstoreConditionalWriteSupported(probeErr == nil)
		if probeErr != nil {
			slog.Warn("对象存储条件写探测未通过(继续启动;提交冲突重试可能不可靠)",
				"err", probeErr)
		}
	}
	ag.Prefetch.phase = ag.phase
	// 块/事件 → dataset 归属:按 ring 订单/已知 bundle 解析,不要求索引命中(与
	// demand 同口径,钩子 resolveDataset;D45)。
	ag.phase.setDatasetResolver(func(ref ordersource.ChunkRef) (string, bool) {
		return ag.resolveDataset(ref)
	})
	// M9/D35 归因依赖:本地存在性 + 预取 pending/当前窗口(桩返回 false,逻辑由 M9 填写)。
	ag.stall = newStallAttributorWithThreshold(ag.stallLocalExists, ag.stallInflight,
		ag.stallCurrentWindow, cfg.ReadStallMinWaitMS, cfg.ReadStallWindowMS)
	ag.Preheat = NewPreheatTasks(cfg, ag.Prefetch)
	ag.Preheat.SetLogAggregator(ag.LogAgg) // 任务结束提前输出下载汇总
	// 读时坏块修复与块完成触达(D30)接线(实现见 wire.go)。
	ag.Prefetch.SetBlockDoneHook(ag.onBlockDone)
	ag.Prefetch.SetCorruptRepairHook(ag.repairCorrupt)
	// 新订单到达 → 刷新订单内块 t_touch(设计《回收与磁盘淘汰》任务 4;实现见 instrument.go/wire.go)。
	ag.Prefetch.SetOrderTouchHook(ag.onOrderTouch)

	// 采集层(D48/设计《热度与命中率》):装配期构造,订单上下文经 provider 注入,不再绑 ring;
	// Start 由 StartBackground 在 signal ctx 下调用(无 ring 也照常统计)。
	ag.Collector = collector.NewCollector(cfg.CacheRoot, ag.Metrics, collectorConfig(cfg.Heat))
	ag.Collector.SetOrderContextProvider(ag.orderContext)
	ag.Collector.SetAdvanceCallback(ag.onCalibratedAdvance)
	ag.Collector.SetOpenCallback(ag.onInotifyOpen)
	ag.Collector.SetOpenFilter(ag.selfOpen.SelfOpened)
	ag.Collector.SetLogAggregator(ag.LogAgg) // logging.md 的汇总行一节:命中/未命中计入 60s 汇总

	// 重扫描(M4):catalogFor 与预取管理器共用同一 bundle(同一 dataset 一个 Catalog)。
	ag.Rescan = rescan.New(cs, ag.Fetcher, obj, ag.catalogFor, rescanMetrics{ag.Metrics})
	ag.Rescan.SetSelfOpenMarker(ag.selfOpen.Mark) // D36:扫描校验/修复读回
	// M8/M9 指标接线(singleflight 合并钩子、限速上限、修复队列初始深度;见 metricswiring.go)。
	ag.wireMetrics()

	// 钩子收端(M5/设计《钩子 socket 协议》;路径见 hookSockPath)+ 三型 handler(见 wire.go)。
	ag.HookSock = New(hookSockPath(cfg), ag.Metrics, ag.hookHandlers())

	// 淘汰循环(M6/设计《回收与磁盘淘汰》):HeatSource = collector 快照(懒绑定适配),ProtectedSource =
	// 预取管理器(cursor 起 lookahead 块 + P0 在途),Sweep = 已知 dataset 逐个 core GC。
	// M4:注入 Policy(heat/lru/lfu,由 TRAINCACHE_EVICT_POLICY 选择;撤 W-TinyLFU 档)。
	ag.Evictor = evictor.New(cs, evictHeatSource{ag}, ag.Prefetch, ag.Metrics, policy, evictor.Config{
		BlockDir:           cfg.CacheRoot,
		Interval:           cfg.EvictInterval,
		TriggerPercent:     cfg.Heat.DiskTriggerPercent,
		DeltaPercent:       cfg.Heat.DiskDeltaPercent,
		CriticalPercent:    cfg.Heat.DiskCriticalPercent,
		Sweep:              ag.sweepDatasets,
		CacheCapacityBytes: cfg.CacheCapacityBytes,
	})

	// Store.Open/Put 观察者注册(D36 自打开守卫 + 设计《回收与磁盘淘汰》D43 字节维度累计;实现见 wiring.go,
	// 抽成方法是为了让装配级测试覆盖同一处注册)。
	ag.installStoreObservers(cs)

	// 发现循环由 agentd 在 signal ctx 下起 goroutine 运行(M2);handler = M2 日志行 + 预取
	// 接线(M3);订单通道状态由发现循环单写者聚合(D48)。
	ag.Orders = NewOrderDiscovery(cfg.OrdersDir, ag.Metrics, HandleOrder(ag.Prefetch))
	// 活跃数据集集合是归属解析的候选范围:发现循环每拍与每次订单投递后发布,
	// 预取管理器据此让旧数据集退出解析(设计《订单通道降级》)。
	ag.Orders.SetActiveCallback(ag.Prefetch.SetActiveDatasets)
	return ag, nil
}

// newEvictPolicyFromEnv 从 TRAINCACHE_EVICT_POLICY 环境变量创建淘汰策略(M4)。
// 可选值:heat/lru/lfu,默认 heat;未知策略名返回错误(拒绝启动并打印合法清单;
// 撤 W-TinyLFU 档后合法清单收缩为三档)。
func newEvictPolicyFromEnv() (evictor.Policy, error) {
	name := envOr(envEvictPolicy, defaultEvictPolicy)
	switch name {
	case "heat":
		return evictor.NewHeatPolicy(), nil
	case "lru":
		return &evictor.LRUPolicy{}, nil
	case "lfu":
		return evictor.NewLFUPolicy(), nil
	default:
		return nil, fmt.Errorf("svc: TRAINCACHE_EVICT_POLICY=%q 非法(可选: heat / lru / lfu)", name)
	}
}

// markSelfOpen 在 Agent 自身读取本地块前登记指纹(D36;nil 安全)。
func (a *Agent) markSelfOpen(fp cas.Fingerprint) {
	if a.selfOpen != nil {
		a.selfOpen.Mark(fp)
	}
}

// verifyLevel 把 svc 校验等级映射到 core cas 枚举(设计《部署与配置》:TRAINCACHE_VERIFY 透传)。
func verifyLevel(verify string) cas.VerifyLevel {
	if verify == VerifyXXH3SHA256 {
		return cas.VerifyXXH3SHA256
	}
	return cas.VerifyXXH3
}

// PrefetchManager 是 svc 的 per-dataset 预取资源管理器(设计《架构与依赖方向》 §3 装配层;设计《持续预取与阶段切换》):每个
// dataset 一个 Catalog 与 PersistentPrefetcher(共享 store/cas/fetcher/metrics,按
// 10.15 口径不再按 dataset 副本),mutex 串行化 bundle 表增改。三个入口:
// ForOrder(订单驱动)/ ForPreheat(预热 P0 入队)/ ForListSnapshot(条目枚举)。
type PrefetchManager struct {
	store    objectstore.Store
	cs       *cas.Store
	fetcher  *fetch.Fetcher
	m        *metrics.Registry
	selfOpen *prefetch.SelfOpenGuard // D36 自打开守卫(SetSelfOpenGuard 注入;m.mu 保护)
	logAgg   *logagg.Aggregator      // 60s 汇总聚合器(SetLogAggregator 注入;m.mu 保护)

	baseCtx context.Context // 预取器调度生命周期(Close 取消)
	cancel  context.CancelFunc

	// cacheCapacityBytes 是节点缓存容量字节维度上限(TRAINCACHE_CACHE_CAPACITY_BYTES;
	// 装配期经 SetCacheCapacityBytes 注入,m.mu 保护)。ForOrder 用它的一半与邻域预取窗口
	// 字节比较,决定是否把该订单预取降级为按需;0 = 字节维度未启用,不降级。
	cacheCapacityBytes int64

	mu      sync.Mutex
	bundles map[string]*datasetBundle
	// active 是订单源判定的活跃数据集集合(m.mu 保护)。空集 = 未判定或全部停滞,
	// 归属解析退化为遍历全部 bundle;非空时只在不含退役 dataset 的子集里解析。
	active map[string]struct{}

	// p0Done 是 P0 块完成分发(装配期经 SetP0Done 注册;回调在预取器调度协程内同步
	// 调用,故用 atomic 指针免锁读,回调路径不阻塞调度)。
	p0Done atomic.Pointer[p0DoneFunc]

	// blockDone/repair 是块完成触达与读时坏块修复钩子(装配期注入;同 p0Done 口径用
	// atomic 指针,回调路径(调度协程/工作协程)免锁读)。
	blockDone atomic.Pointer[blockDoneHook]
	repair    atomic.Pointer[corruptRepairHook]

	// orderTouch 是新 ConsumeOrder 到达时的 t_touch 刷新钩子(设计《回收与磁盘淘汰》任务 4;装配期经
	// SetOrderTouchHook 注入,ForOrder 调用链内原子读;见 instrument.go)。
	orderTouch atomic.Pointer[orderTouchHook]

	// p0Mu/p0Pending 记录 P0 在途块(ForPreheat 入队成功登记、完成回调移出;设计《回收与磁盘淘汰》硬保护)。
	p0Mu      sync.Mutex
	p0Pending map[p0Ref]int

	// orderMu 保护最近一次成功安装的订单(D48:钩子 stage_switch 帧不带 dataset,
	// 以其为基底构造下一单;无订单上下文时丢弃帧)。
	orderMu    sync.Mutex
	lastPodUID string
	lastOrder  ordersource.ConsumeOrder
	hasLast    bool

	// phase 是 M9 阶段跟踪器(装配期注入;各 dataset 的 OnStageSwitch 回调共用)。
	phase *phaseTracker

	// refreshInterval 是 Catalog.Follow 的刷新周期与心跳周期基数(设计《快照与回收》;
	// 装配期注入,零值由 Catalog 自身回退默认 5s)。
	refreshInterval time.Duration
	// registry 是 D38 读者登记器(原子指针:装配期注入后仅供 OnSnapshotChange 回调读)。
	registry atomic.Pointer[index.ReaderRegistry]
	// lifecycleCtx 是 Follow/心跳的生命周期 ctx(Agent.StartBackground 注入;
	// m.mu 保护,未注入前不启动 Follow,避免 context.Background 泄漏)。
	lifecycleCtx context.Context
	// followStarts 记录每个 dataset 的 Follow 启动次数(仅测试断言"只启动一次";
	// m.mu 保护)。
	followStarts map[string]int
}

// blockDoneHook 是块完成触达的 svc 侧签名(含 dataset 归属与该 dataset 的 Catalog,
// 供回调内解析指纹):err == nil = 块就绪/下载成功。在预取器调度协程内同步调用,
// 实现不得阻塞(见D30)。
type blockDoneHook func(dataset string, cat *index.Catalog, ref prefetch.ChunkRef, err error)

// corruptRepairHook 是读时坏块修复的 svc 侧签名(冻结语义:Quarantine + RepairOne;
// 在工作协程内调用,可阻塞)。返回 nil 且重开成功 → 预取器按就绪继续。
type corruptRepairHook func(ctx context.Context, dataset string, cat *index.Catalog, ref prefetch.ChunkRef) error

// p0Ref 是 P0 在途保护表的键(块身份;与 D31 键同粒度)。
type p0Ref struct {
	dataset string
	path    string
	chunk   int64
}

// p0DoneFunc 是 P0 块完成回调的 svc 侧签名(含 dataset 归属;在预取器调度协程内同步
// 调用,实现不得阻塞)。
type p0DoneFunc func(dataset string, ref prefetch.ChunkRef, err error)

// NewPrefetchManager 构造管理器(导出构造函数:测试注入 objectstore.Mock + 临时 cas +
// 自定义 fetch.Options;Assemble 以 env 配置的对象存储实参调用)。m 允许为 nil(无指标场景)。
// 调用方应经 Close 释放调度协程(测试清理;agentd 进程退出即回收)。
func NewPrefetchManager(store objectstore.Store, cs *cas.Store, f *fetch.Fetcher, m *metrics.Registry) *PrefetchManager {
	ctx, cancel := context.WithCancel(context.Background())
	return &PrefetchManager{
		store:        store,
		cs:           cs,
		fetcher:      f,
		m:            m,
		baseCtx:      ctx,
		cancel:       cancel,
		bundles:      make(map[string]*datasetBundle),
		p0Pending:    make(map[p0Ref]int),
		followStarts: make(map[string]int),
	}
}

// SetSelfOpenGuard 注入 Agent 自打开守卫(D36;装配期在首个 bundle 构造前调用一次)。
// 传 nil 解除。m.mu 串行化,bundleFor 在同一锁下读取。
func (m *PrefetchManager) SetSelfOpenGuard(g *prefetch.SelfOpenGuard) {
	m.mu.Lock()
	m.selfOpen = g
	m.mu.Unlock()
}

// SetLogAggregator 注入 60s 汇总聚合器(装配期在首个 bundle 构造前调用一次)。
// 传 nil 解除。m.mu 串行化,bundleFor 在同一锁下读取。
func (m *PrefetchManager) SetLogAggregator(a *logagg.Aggregator) {
	m.mu.Lock()
	m.logAgg = a
	m.mu.Unlock()
}

// SetCacheCapacityBytes 注入缓存容量字节上限(TRAINCACHE_CACHE_CAPACITY_BYTES;装配期
// 调用一次)。ForOrder 按它判断订单是否降级为按需预取;0 = 字节维度未启用。
func (m *PrefetchManager) SetCacheCapacityBytes(n int64) {
	m.mu.Lock()
	m.cacheCapacityBytes = n
	m.mu.Unlock()
}

// SetP0Done 注册 P0 块完成分发(装配期调用一次;传 nil 解除)。回调路径原子读。
func (m *PrefetchManager) SetP0Done(fn func(dataset string, ref prefetch.ChunkRef, err error)) {
	if fn == nil {
		m.p0Done.Store(nil)
		return
	}
	h := p0DoneFunc(fn)
	m.p0Done.Store(&h)
}

// SetBlockDoneHook 注册块完成触达钩子(装配期调用一次;传 nil 解除;实现不得阻塞)。
func (m *PrefetchManager) SetBlockDoneHook(fn blockDoneHook) {
	if fn == nil {
		m.blockDone.Store(nil)
		return
	}
	m.blockDone.Store(&fn)
}

// SetCorruptRepairHook 注册读时坏块修复钩子(装配期调用一次;传 nil 解除;可阻塞)。
func (m *PrefetchManager) SetCorruptRepairHook(fn corruptRepairHook) {
	if fn == nil {
		m.repair.Store(nil)
		return
	}
	m.repair.Store(&fn)
}

// dispatchBlockDone 把一次块完成转给已注册钩子(无注册则丢弃)。
func (m *PrefetchManager) dispatchBlockDone(dataset string, cat *index.Catalog, ref prefetch.ChunkRef, err error) {
	if h := m.blockDone.Load(); h != nil {
		(*h)(dataset, cat, ref, err)
	}
}

// dispatchRepair 把一次读时坏块的修复请求转给已注册钩子;无注册 → 报错(调用方走下载)。
func (m *PrefetchManager) dispatchRepair(ctx context.Context, dataset string, cat *index.Catalog, ref prefetch.ChunkRef) error {
	if h := m.repair.Load(); h != nil {
		return (*h)(ctx, dataset, cat, ref)
	}
	return errors.New("svc: 未装配坏块修复钩子")
}

// addP0Refs 登记 P0 在途块(设计《回收与磁盘淘汰》硬保护;ForPreheat 入队成功后调用)。
func (m *PrefetchManager) addP0Refs(dataset string, refs []prefetch.ChunkRef) {
	m.p0Mu.Lock()
	defer m.p0Mu.Unlock()
	for _, ref := range refs {
		m.p0Pending[p0Ref{dataset: dataset, path: ref.Path, chunk: ref.Chunk}]++
	}
}

// removeP0Ref 把一个 P0 块移出在途表(完成回调;调度协程内调用,锁内仅 map 操作)。
func (m *PrefetchManager) removeP0Ref(dataset string, ref prefetch.ChunkRef) {
	m.p0Mu.Lock()
	defer m.p0Mu.Unlock()
	k := p0Ref{dataset: dataset, path: ref.Path, chunk: ref.Chunk}
	if n := m.p0Pending[k]; n > 1 {
		m.p0Pending[k] = n - 1
		return
	}
	delete(m.p0Pending, k)
}

// p0Refs 取 P0 在途块快照。
func (m *PrefetchManager) p0Refs() []p0Ref {
	m.p0Mu.Lock()
	defer m.p0Mu.Unlock()
	out := make([]p0Ref, 0, len(m.p0Pending))
	for ref := range m.p0Pending {
		out = append(out, ref)
	}
	return out
}

// Close 取消管理器自有的调度 ctx(ForPreheat 启动的预取器随之退出;ForOrder 启动的
// 预取器生命周期归调用方 ctx)。
func (m *PrefetchManager) Close() { m.cancel() }

// dispatchP0 把一次 P0 块完成转给已注册分发(无注册则丢弃;仅 PreloadTasks 装配前窗口)。
func (m *PrefetchManager) dispatchP0(dataset string, ref prefetch.ChunkRef, err error) {
	if h := m.p0Done.Load(); h != nil {
		(*h)(dataset, ref, err)
	}
}

// datasetBundle 是单个 dataset 的预取资源(设计《持续预取与阶段切换》):Catalog(前缀分片加载/只读查询)与
// PersistentPrefetcher;started/stageSeen 记录调度启动与 dataset 绑定状态(bundle 锁保护;
// 阶段安装与 P0 入队在此锁内串行,保证 P0 抓取键的 dataset 绑定不早于首个订单交错)。
type datasetBundle struct {
	dataset    string
	catalog    *index.Catalog
	prefetcher *prefetch.PersistentPrefetcher

	mu        sync.Mutex
	started   bool // 预取器调度已启动(首个 ForOrder/ForPreheat)
	stageSeen bool // 已有 ConsumeOrder 绑定 dataset(否则 ForPreheat 以最小订单播种)
	// followStarted 表示该 dataset 的 Catalog.Follow 后台循环已启动(m.mu 保护;
	// 同一 dataset 只启动一次,设计《快照与回收》)。
	followStarted bool

	// lastOrder 是最近一次成功安装的 ConsumeOrder(设计《回收与磁盘淘汰》硬保护窗口按它取 cursor 起
	// lookahead 块;protectedFPs 在 bundle 锁下读)。
	lastOrder ordersource.ConsumeOrder
	hasOrder  bool
	// lastOrderAt 是最近一次成功安装订单的本地时间(b.mu 保护):归属解析在多个
	// 候选、多个活跃 dataset 同时命中同一 path+chunk 时取它最新者。
	lastOrderAt time.Time
	// followPrefixes 是当前订单的块路径前缀 hint(ForOrder 在首次索引加载前写入)。
	// Follow 首轮 tick 可能早于 lastOrder 安装,没有 hint 时会以空前缀走
	// RefreshManifest 并清空随后加载的映射;空订单写入非 nil 空切片显式清除。
	followPrefixes []string

	// fpGen/fpIndex 是按订单代际缓存的指纹反向索引(D36):键含 stageID、Chunk 数、
	// 首尾 ref,订单切换即重建。索引一经安装不再原地修改(重建换新 map),锁外查询安全。
	fpGen   fpIndexGen
	fpIndex map[cas.Fingerprint][]ordersource.ChunkRef
}

// fpIndexGen 是订单代际键(订单切换或块序列变化即变化)。
type fpIndexGen struct {
	stageID string
	n       int
	first   ordersource.ChunkRef
	last    ordersource.ChunkRef
}

// orderGeneration 返回订单的指纹索引代际键。
func orderGeneration(o ordersource.ConsumeOrder) fpIndexGen {
	g := fpIndexGen{stageID: o.StageID, n: len(o.Chunks)}
	if g.n > 0 {
		g.first, g.last = o.Chunks[0], o.Chunks[g.n-1]
	}
	return g
}

// bundleFor 取/建 dataset 的 bundle(惰性:首个入口触发构造)。initialPrefixes 非 nil
// 时随构造装入 followPrefixes——首次构造即携带订单前缀 hint,先于 Follow 启动
// (Follow 首轮检查不等定时器,D45);既有 bundle 忽略本参数,其前缀由
// orderPrefixes 跟随 followPrefixes/lastOrder 演进。无订单入口传 nil。
func (m *PrefetchManager) bundleFor(dataset string, initialPrefixes []string) *datasetBundle {
	m.mu.Lock()
	defer m.mu.Unlock()
	if b, ok := m.bundles[dataset]; ok {
		return b
	}
	cat := index.NewCatalog(m.store, dataset, index.Config{
		RefreshInterval: m.refreshInterval,
		OnSnapshotChange: func(ds, snapID string) {
			m.onSnapshotChange(ds, snapID)
		},
		OnSnapshotError: func(ds string, err error) {
			m.onSnapshotError(ds, err)
		},
	})
	pf := prefetch.New(cat, m.fetcher, m.cs, m.m, prefetch.Config{
		Lookahead:     lookahead,
		SelfOpenGuard: m.selfOpen, // D36:本地命中/读回/ETA 探测打开前 Mark
		LogAgg:        m.logAgg,   // logging.md 的汇总行一节:逐块下载/校验计入 60s 汇总
		OnP0Done: func(ref prefetch.ChunkRef, err error) {
			// 完成即移出 P0 在途保护表(在分发预热状态机之前,保持保护表新鲜)。
			m.removeP0Ref(dataset, ref)
			m.dispatchP0(dataset, ref, err)
		},
		OnDone: func(ref prefetch.ChunkRef, err error) { m.dispatchBlockDone(dataset, cat, ref, err) },
		OnCorrupt: func(ctx context.Context, ds string, ref prefetch.ChunkRef) error {
			if ds == "" {
				ds = dataset // 预取器按订单绑定 dataset;空值兜底用 bundle 归属
			}
			return m.dispatchRepair(ctx, ds, cat, ref)
		},
		// M9:每次 OnStageSwitch 通知 svc phaseTracker 迁移到 switch。
		OnStageSwitch: func(stageID string) {
			if m.phase != nil {
				m.phase.OnStageSwitchFor(dataset, stageID)
			}
		},
	})
	b := &datasetBundle{dataset: dataset, catalog: cat, prefetcher: pf}
	if initialPrefixes != nil {
		b.followPrefixes = initialPrefixes // 发布前装入,无并发读者
	}
	m.bundles[dataset] = b
	// D45(设计《快照与回收》):hint 在 b 发布前装入(创建与 m.mu 同段持有,Follow 的
	// prefixesFn 用 b.mu,无并发窗口);生命周期 ctx 未注入时 startFollowLocked
	// 空转,由 StartBackground 对既有 bundle 补启动。
	m.startFollowLocked(b)
	return b
}

// existingBundle 返回已存在的 dataset bundle(不触发构造;归因等只读路径用)。
func (m *PrefetchManager) existingBundle(dataset string) (*datasetBundle, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.bundles[dataset]
	return b, ok
}

// bundleNames 返回已有 bundle 的 dataset 名(升序稳定输出;状态 RPC/GC/心跳枚举用,
// 含已退出归属解析的 dataset)。归属解析用 resolutionNames():两者的分工不能混。
func (m *PrefetchManager) bundleNames() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	names := make([]string, 0, len(m.bundles))
	for name := range m.bundles {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// orderAt 返回该 dataset 最近一次成功安装订单的时间(零值 = 从未安装)。
func (b *datasetBundle) orderAt() time.Time {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.lastOrderAt
}

// SetActiveDatasets 用订单源判定的活跃数据集集合替换快照(装配期经
// OrderDiscovery.SetActiveCallback 注入;每拍与每次订单投递后调用)。
//   - 集合非空:归属解析只在该集合内进行,不在集合里的 bundle 退出解析(不删 map、
//     不停 Follow/预取器,在途块与保护集合照常);
//   - 集合为空:退化为遍历全部 bundle,保护"同一数据集重启、订单源短暂断流"的路径。
//
// 订单先于聚合拍到达的窗口由 ForOrder 入口的 MarkActiveDataset 覆盖。
func (m *PrefetchManager) SetActiveDatasets(names []string) {
	set := make(map[string]struct{}, len(names))
	for _, name := range names {
		if name != "" {
			set[name] = struct{}{}
		}
	}
	m.mu.Lock()
	m.active = set
	m.mu.Unlock()
}

// MarkActiveDataset 把订单入口自己的 dataset 并入活跃集合:订单先到、聚合拍后到
// 的窗口里,归属解析必须立即指向这个 dataset,不能等下一拍。
func (m *PrefetchManager) MarkActiveDataset(name string) {
	if name == "" {
		return
	}
	m.mu.Lock()
	if m.active == nil {
		m.active = make(map[string]struct{})
	}
	m.active[name] = struct{}{}
	m.mu.Unlock()
}

// datasetActive 报告该 dataset 是否仍在归属解析候选里(活跃集合为空时恒为 true,
// 退化为全量解析)。
func (m *PrefetchManager) datasetActive(name string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.active) == 0 {
		return true
	}
	_, ok := m.active[name]
	return ok
}

// resolutionNames 返回归属解析的候选 dataset:活跃集合非空时取活跃 ∩ 已有 bundle,
// 空集时取全部;顺序按最近安装订单时间降序,同时间按名字升序稳定。
// 只在解析路径调用;状态 RPC/GC/心跳仍用 bundleNames() 的全集。
func (m *PrefetchManager) resolutionNames() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	names := make([]string, 0, len(m.bundles))
	for name := range m.bundles {
		if len(m.active) > 0 {
			if _, ok := m.active[name]; !ok {
				continue
			}
		}
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool {
		ai := m.bundles[names[i]].orderAt()
		aj := m.bundles[names[j]].orderAt()
		if !ai.Equal(aj) {
			return ai.After(aj)
		}
		return names[i] < names[j]
	})
	return names
}

// orderSnapshot 返回该 dataset 当前订单(无订单/空订单 → false)。
func (b *datasetBundle) orderSnapshot() (ordersource.ConsumeOrder, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.hasOrder || len(b.lastOrder.Chunks) == 0 {
		return ordersource.ConsumeOrder{}, false
	}
	return b.lastOrder, true
}

// orderContext 解析打开事件的订单上下文(D48/collector provider):
//   - ref 非空:按已知 dataset 的 Catalog 查块归属该 dataset,再取该 dataset 当前订单;
//     索引未命中时回退扫描各 dataset 当前订单的 chunks(订单刚装、分片未加载的窗口);
//   - ref 为空(inotify):按指纹反查各 dataset 当前订单的候选块引用。
//
// 返回 dataset + 该 dataset 的 StageID/订单;有 dataset 但无订单时 ok=false,
// 完全无归属时 dataset 为空。只走 existingBundle,不触发 bundle 构造(避免采集侧副作用)。
func (m *PrefetchManager) orderContext(ref ordersource.ChunkRef, fp cas.Fingerprint) (dataset, stage string, order ordersource.ConsumeOrder, ok bool) {
	if ref.Path != "" {
		// 同一 path+chunk 可能同时命中多个 dataset(两份同形状数据),这里在
		// 解析候选里收集命中者,取最近安装订单的那个;候选已由活跃集合过滤,
		// 旧数据集在切换后不再参与。
		var (
			pickDS    string
			pickAt    time.Time
			pickOrder ordersource.ConsumeOrder
			pickHas   bool
		)
		for _, ds := range m.resolutionNames() {
			b, exists := m.existingBundle(ds)
			if !exists {
				continue
			}
			if _, found, err := b.catalog.Lookup(context.Background(), ref.Path, ref.Chunk); err != nil || !found {
				continue
			}
			at := b.orderAt()
			if o, has := b.orderSnapshot(); has {
				if !pickHas || at.After(pickAt) {
					pickDS, pickAt, pickOrder, pickHas = ds, at, o, true
				}
			} else if pickDS == "" {
				pickDS, pickAt = ds, at
			}
		}
		if pickDS != "" {
			if pickHas {
				return pickDS, pickOrder.StageID, pickOrder, true
			}
			return pickDS, "", ordersource.ConsumeOrder{}, false
		}
		for _, ds := range m.resolutionNames() {
			b, exists := m.existingBundle(ds)
			if !exists {
				continue
			}
			if o, has := b.orderSnapshot(); has {
				for _, c := range o.Chunks {
					if c == ref {
						return ds, o.StageID, o, true
					}
				}
			}
		}
		return "", "", ordersource.ConsumeOrder{}, false
	}
	if fp == (cas.Fingerprint{}) {
		return "", "", ordersource.ConsumeOrder{}, false
	}
	for _, ds := range m.resolutionNames() {
		b, exists := m.existingBundle(ds)
		if !exists {
			continue
		}
		if refs := b.lookupFingerprint(context.Background(), fp); len(refs) > 0 {
			if o, has := b.orderSnapshot(); has {
				return ds, o.StageID, o, true
			}
			return ds, "", ordersource.ConsumeOrder{}, false
		}
	}
	return "", "", ordersource.ConsumeOrder{}, false
}

// lastInstalled 返回最近一次成功安装的订单及其 pod-uid(无 → false)。
func (m *PrefetchManager) lastInstalled() (podUID string, o ordersource.ConsumeOrder, ok bool) {
	m.orderMu.Lock()
	defer m.orderMu.Unlock()
	if !m.hasLast {
		return "", ordersource.ConsumeOrder{}, false
	}
	return m.lastPodUID, m.lastOrder, true
}

// lookupRef 在指定 dataset 的 Catalog 中查块(内存查询;映射未加载 → ErrNoCurrent / false)。
func (m *PrefetchManager) lookupRef(dataset string, ref ordersource.ChunkRef) (index.Entry, bool, error) {
	return m.bundleFor(dataset, nil).catalog.Lookup(context.Background(), ref.Path, ref.Chunk)
}

// lookupFingerprint 按指纹反查当前订单中的候选块引用(D36;inotify OPEN 兜底用)。
// Catalog 无按指纹反查接口,故惰性遍历 lastOrder.Chunks 逐个 Lookup 建整张反向索引,
// 同一订单代际内查询 O(1);无订单返回 nil。索引构建在 bundle 锁外进行(先快照订单、
// 锁外 Catalog 查询、再校验代际安装),并发下允许重复构建但无数据竞争。
func (b *datasetBundle) lookupFingerprint(ctx context.Context, fp cas.Fingerprint) []ordersource.ChunkRef {
	b.mu.Lock()
	if !b.hasOrder || len(b.lastOrder.Chunks) == 0 {
		b.mu.Unlock()
		return nil
	}
	order := b.lastOrder
	gen := orderGeneration(order)
	if b.fpIndex != nil && b.fpGen == gen {
		out := b.fpIndex[fp]
		b.mu.Unlock()
		return out
	}
	b.mu.Unlock()

	idx := make(map[cas.Fingerprint][]ordersource.ChunkRef, len(order.Chunks))
	for _, ref := range order.Chunks {
		e, ok, err := b.catalog.Lookup(ctx, ref.Path, ref.Chunk)
		if err != nil || !ok {
			continue
		}
		idx[e.Fingerprint] = append(idx[e.Fingerprint], ref)
	}

	b.mu.Lock()
	if b.hasOrder && orderGeneration(b.lastOrder) == gen {
		b.fpGen, b.fpIndex = gen, idx
	}
	b.mu.Unlock()
	return idx[fp]
}

// OnConsumeSideAdvance 把消费侧推进(钩子 advance 帧 / collector 校准重对齐回调 /
// inotify 兜底反查)转给对应 dataset 的预取器(设计《预取主循环》),直接透传底层"是否真正推进"
// (重复/落后事件返回 false 且无副作用;ref 不在当前订单内或尚无阶段同样 false)。
func (m *PrefetchManager) OnConsumeSideAdvance(ctx context.Context, dataset string, ref prefetch.ChunkRef) bool {
	return m.bundleFor(dataset, nil).prefetcher.OnConsumeSideAdvance(ctx, ref)
}

// ProtectedFPs 返回硬保护集合快照(设计《回收与磁盘淘汰》;evictor.ProtectedSource,任何情况不淘汰):
//   - 各 dataset:当前订单 cursor 起 lookahead 16 个块(经索引解析指纹);
//   - 各 dataset:P0 在途块(ForPreheat 入队成功、完成回调移出)。
//
// 索引未命中/未加载映射的块跳过(无法解析指纹即不在淘汰候选表内)。纯读、不做 IO,
// 可被淘汰循环高频调用。
func (m *PrefetchManager) ProtectedFPs() []cas.Fingerprint {
	m.mu.Lock()
	bundles := make([]*datasetBundle, 0, len(m.bundles))
	for _, b := range m.bundles {
		bundles = append(bundles, b)
	}
	m.mu.Unlock()

	out := make([]cas.Fingerprint, 0, len(bundles)*(lookahead+1))
	byName := make(map[string]*datasetBundle, len(bundles))
	for _, b := range bundles {
		byName[b.dataset] = b
		out = append(out, b.protectedFPs()...)
	}
	for _, ref := range m.p0Refs() {
		b, ok := byName[ref.dataset]
		if !ok {
			continue
		}
		if e, found, err := b.catalog.Lookup(context.Background(), ref.path, ref.chunk); err == nil && found {
			out = append(out, e.Fingerprint)
		}
	}
	return out
}

// refWindowState 判断 ref 是否属于该 dataset 最近订单的当前消费窗口(命中 source
// 判据):known=false 表示无订单可归属;inWindow=true 表示位点落在 cursor 起 lookahead
// 范围内。bundle 锁下读;Status() 内部锁与 bundle 锁同序(b.mu → p.mu),无反向持有。
func (b *datasetBundle) refWindowState(ref ordersource.ChunkRef) (known, inWindow bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.hasOrder || len(b.lastOrder.Chunks) == 0 {
		return false, false
	}
	chunks := b.lastOrder.Chunks
	cursor := -1
	cur := b.prefetcher.Status().Cursor
	for i := range chunks {
		if chunks[i] == cur {
			cursor = i
			break
		}
	}
	if cursor < 0 {
		cursor = 0 // 尚无游标:从订单头起算(与 protectedFPs 同口径)
	}
	for i := range chunks {
		if chunks[i] == ref {
			return true, i >= cursor && i < cursor+lookahead
		}
	}
	return true, false
}

// protectedFPs 返回该 dataset 的保护窗口指纹(设计《回收与磁盘淘汰》硬保护;bundle 锁下读预取器状态与
// 最近订单,索引查询为内存操作)。窗口基准 = max(消费游标 Cursor, 预取前沿
// PrefetchFrontier)在订单中的位置:保证已预取块不因消费尚未推进而提前解锁;任一字段
// 找不到时回退到能找到的那个,都找不到则从订单头起算。
func (b *datasetBundle) protectedFPs() []cas.Fingerprint {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.hasOrder || len(b.lastOrder.Chunks) == 0 {
		return nil
	}
	chunks := b.lastOrder.Chunks
	st := b.prefetcher.Status()
	ci, fi := -1, -1
	for i := range chunks {
		if ci < 0 && chunks[i] == st.Cursor {
			ci = i
		}
		if fi < 0 && chunks[i] == st.PrefetchFrontier {
			fi = i
		}
	}
	start := 0
	switch {
	case ci >= 0 && fi >= 0:
		start = ci
		if fi > start {
			start = fi
		}
	case ci >= 0:
		start = ci
	case fi >= 0:
		start = fi
	}
	end := start + lookahead
	if end > len(chunks) {
		end = len(chunks)
	}
	out := make([]cas.Fingerprint, 0, end-start)
	for _, ref := range chunks[start:end] {
		if e, ok, err := b.catalog.Lookup(context.Background(), ref.Path, ref.Chunk); err == nil && ok {
			out = append(out, e.Fingerprint)
		}
	}
	return out
}

// ForOrder 是订单入口(发现转发 goroutine 内串行调用;ctx = 发现循环 ctx):取/建 bundle
// (订单前缀 hint 随构造装入,先于 Follow 首轮检查,D45)→ 只加载订单 chunks 涉及的前缀
// 分片(LoadPrefixes,不整包下载;经 measureLoadPrefixes 打索引线指标)→ 缓存压力判据
// (容量 > 0 且邻域窗口字节超容量一半时降级为按需预取)→ 首个订单启动调度(Start;之后订单只走
// OnStageSwitch)→ OnStageSwitch 安装新阶段(旧阶段降级/在途/ETA 均在预取器内部处理,svc 只记
// 日志)→ 新订单 t_touch 刷新(设计《回收与磁盘淘汰》任务 4;仅订单成功安装后)。返回索引加载或
// 阶段切换错误(调用方记日志、不中断发现循环)。
func (m *PrefetchManager) ForOrder(ctx context.Context, podUID string, o ordersource.ConsumeOrder) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// 订单前缀 hint 必须在首次索引加载前写入:Follow 启动即执行首轮检查,读到空前缀
	// 就会走 RefreshManifest 清空映射(D45;bundle 内 hint 装入先于 Follow 启动)。
	// 空订单写非 nil 空切片,显式清除上一单前缀且不回退。
	prefixes := orderPaths(o.Chunks)
	b := m.bundleFor(o.Dataset, prefixes)
	// 订单入口先把自己并入活跃集合:否则聚合拍还没到前,本 dataset 可能被
	// 上一拍的活跃快照判成"不在集合里"而退出解析。
	m.MarkActiveDataset(o.Dataset)
	if err := m.measureLoadPrefixes(ctx, o.Dataset, b.catalog, prefixes); err != nil {
		return err
	}

	// 缓存压力判据:容量 > 0 且邻域预取窗口(lookahead 块)的字节超过容量的一半时,该订单
	// 预取降级为按需——首批 K 置 0,预取器同时关闭邻域窗口;read_miss 钩子触发的按需回源
	// 不受影响。容量为 0 表示字节维度未启用,维持现状。比的是窗口而非数据集总字节:窗口 ≤
	// 半缓存时预取块与在用块各占一半,预取块不会在消费前被自己挤出;数据集大于缓存而窗口
	// 远小于缓存的中间档因此照常预取,不再被整单否决。
	m.mu.Lock()
	capacity := m.cacheCapacityBytes
	m.mu.Unlock()
	demandOnly := false
	if capacity > 0 {
		k := b.prefetcher.Lookahead()
		if window := orderWindowBytes(ctx, b.catalog, o.Chunks, k); window > capacity/2 {
			demandOnly = true
			o.PrefetchChunks = 0
			slog.Info("orders: 邻域预取窗口超过缓存容量一半,预取降级为按需回源",
				"dataset", o.Dataset,
				"stage_id", o.StageID,
				"window_bytes", window,
				"capacity_bytes", capacity,
			)
		}
	}
	b.prefetcher.SetDemandOnly(demandOnly)

	// M9:启动/切换窗口 K 取本订单的 ConsumeOrder.PrefetchChunks(与预取器同口径
	// 截断到订单块数),按 dataset 记录;未注入 K 的 dataset 回退缺省 lookahead。
	// 必须在 OnStageSwitch 前写入:预取器的 OnStageSwitch 回调会同步迁移 phase 状态。
	if m.phase != nil {
		k := o.PrefetchChunks
		if k < 0 {
			k = 0
		}
		if k > len(o.Chunks) {
			k = len(o.Chunks)
		}
		m.phase.OnOrderForDataset(o.Dataset, k)
	}

	b.mu.Lock()
	if !b.started {
		b.started = true
		b.prefetcher.Start(ctx)
	}
	eta, err := b.prefetcher.OnStageSwitch(ctx, o)
	if err == nil {
		b.stageSeen = true
		b.lastOrder, b.hasOrder = o, len(o.Chunks) > 0
		b.lastOrderAt = time.Now()
	}
	b.mu.Unlock()
	if err != nil {
		return err
	}
	// D48:记住最近一次成功安装的非空订单,供钩子 stage_switch 帧做基底(帧不带 dataset)。
	if len(o.Chunks) > 0 {
		m.orderMu.Lock()
		m.lastPodUID, m.lastOrder, m.hasLast = podUID, o, true
		m.orderMu.Unlock()
	}
	// ④ 新 ConsumeOrder 到达:刷新订单内块 t_touch(设计《回收与磁盘淘汰》任务 4;消费窗口保护——订单
	// 安装成功后刷新,空 chunks 跳过;Lookup 未命中/collector 未绑定由钩子内跳过)。
	if len(o.Chunks) > 0 {
		m.dispatchOrderTouch(o.Dataset, b.catalog, o.Chunks)
	}
	slog.Info("orders: 预取阶段已切换",
		"pod_uid", podUID,
		"dataset", o.Dataset,
		"stage_id", o.StageID,
		"chunks", len(o.Chunks),
		"eta_seconds", eta.Seconds(),
	)
	return nil
}

// orderWindowBytes 累加订单前 k 个去重块的字节量,作为邻域预取窗口的字节足迹。k ≤ 0 返回
// 0;订单去重块不足 k 时按实有块计。块大小取索引真实值,缺项(查不到/出错)跳过,与
// 旧的整单累加同口径,只是求和范围收窄到窗口头 k 块。
func orderWindowBytes(ctx context.Context, cat *index.Catalog, chunks []ordersource.ChunkRef, k int) int64 {
	if k <= 0 {
		return 0
	}
	seen := make(map[ordersource.ChunkRef]bool, k)
	var total int64
	for _, ref := range chunks {
		if seen[ref] {
			continue
		}
		seen[ref] = true
		e, ok, err := cat.Lookup(ctx, ref.Path, ref.Chunk)
		if err != nil || !ok {
			continue
		}
		total += e.Size
		if len(seen) >= k {
			break
		}
	}
	return total
}

// PreheatScope 结一个显式预热的下载作用域(D47):派生自预取管理器自身的 ctx,所以 Agent
// 关停连带取消,而任务自己能在 CancelPreheat 时提前把尚未完成的块从 core fetch 的准入
// 排队里叫醒。调用方须在任务出表时调用返回的 cancel,否则 ctx 泄漏。
func (m *PrefetchManager) PreheatScope() (context.Context, context.CancelFunc) {
	return context.WithCancel(m.baseCtx)
}

// ForPreheat 是预热入队入口(SubmitPreheat 的 P0 入队):取/建 bundle → 未绑定 dataset 时
// 以最小订单(dataset-only)播种——P0 抓取键(D31)的 dataset 取最近一次 ConsumeOrder 的
// 绑定,预热先于订单到达时由播种补齐(真实首个订单随后覆盖;播种订单无 chunks,不影响
// 阶段语义;副作用:产生一次 0 值字段的 stage_switch_eta 样本)→ 按需启动调度(生命周期 =
// 管理器 ctx,先于订单到达也能推进)→ EnqueueP0(先于 Start 入队的块在 Start 后出队)。
// refs 为空时无操作。
//
// ctx 是本次请求的生存期(取消则拒绝入队);work 是这批块的下载作用域,取消 work 即撤回
// 尚未完成的块(D47),须来自 PreheatScope。阶段绑定与在途保护按 work 走。
func (m *PrefetchManager) ForPreheat(ctx, work context.Context, dataset string, refs []prefetch.ChunkRef) error {
	return m.ForPreheatTask(ctx, work, "", dataset, refs)
}

// ForPreheatTask 与 ForPreheat 同语义,额外携带预热任务 ID(进 60s 下载汇总的
// task_id 分组,任务结束可提前输出);空 taskID 与 ForPreheat 完全等价。
func (m *PrefetchManager) ForPreheatTask(ctx, work context.Context, taskID, dataset string, refs []prefetch.ChunkRef) error {
	if len(refs) == 0 {
		return nil
	}
	b := m.bundleFor(dataset, nil)
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.stageSeen {
		if _, err := b.prefetcher.OnStageSwitch(work, ordersource.ConsumeOrder{Dataset: dataset}); err != nil {
			return err
		}
		b.stageSeen = true
	}
	if !b.started {
		b.started = true
		b.prefetcher.Start(m.baseCtx)
	}
	if err := b.prefetcher.EnqueueP0ScopedTask(ctx, work, taskID, refs); err != nil {
		return err
	}
	// 入队成功即登记 P0 在途硬保护(设计《回收与磁盘淘汰》;完成回调移出)。
	m.addP0Refs(dataset, refs)
	return nil
}

// ForListSnapshot 返回 dataset 当前快照的条目(ListSnapshot 查询入口):取/建 bundle
// (不加载前缀映射、不启动预取);Catalog.List 自身只下载相关分片。
func (m *PrefetchManager) ForListSnapshot(ctx context.Context, dataset, prefix string) ([]index.Entry, error) {
	return m.bundleFor(dataset, nil).catalog.List(ctx, prefix)
}

// orderPaths 取订单 chunks 的 path 去重列表(首次出现序;LoadPrefixes 的输入)。
func orderPaths(chunks []ordersource.ChunkRef) []string {
	seen := make(map[string]struct{}, len(chunks))
	paths := make([]string, 0, len(chunks))
	for _, c := range chunks {
		if _, ok := seen[c.Path]; ok {
			continue
		}
		seen[c.Path] = struct{}{}
		paths = append(paths, c.Path)
	}
	return paths
}
