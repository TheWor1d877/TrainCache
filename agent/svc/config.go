// Package svc 是服务化装配层:读配置、起 gRPC 服务、持有子模块实例、接探针
// (设计《架构与依赖方向》:cmd → svc → 子模块 → core 单向无环)。
package svc

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"traincache/agent/nodeid"
)

// 校验等级取值(设计《部署与配置》:TRAINCACHE_VERIFY 透传 core verify_level)。
const (
	VerifyXXH3       = "xxh3"        // 默认:只验 xxh3
	VerifyXXH3SHA256 = "xxh3+sha256" // 新写块时同时算 sha256,读时双重校验
)

// 默认值(设计《部署与配置》:gRPC 9410 / metrics 9411 非特权端口)。
const (
	defaultGRPCAddr    = ":9410"
	defaultMetricsAddr = ":9411"
	// defaultCacheRoot 是 CAS 根目录默认值。DaemonSet 部署仍用默认值(设计《部署与配置》部署要点:
	// hostPath /var/cache/traincache 固定);TRAINCACHE_CACHE_ROOT env(6.2)仅覆盖本机
	// 进程级演练与非标准缓存根场景,未设置时回退此默认。
	defaultCacheRoot = "/var/cache/traincache"
	// defaultOrdersDir 是 ordersource ring 发现目录默认值(设计《数据格式》路径;
	// 两侧 Pod 同路径挂载 hostPath /run/traincache,decisions D29)。
	defaultOrdersDir = "/run/traincache/orders"
	// defaultObjstoreEndpoint 是对象存储端点默认值(开发演练默认连本地 MinIO 边车,
	// 真实环境通过 TRAINCACHE_OBJSTORE_ENDPOINT 环境变量覆盖为 COS/OSS/S3 endpoint)。
	defaultObjstoreEndpoint = "127.0.0.1:9000"
	// defaultObjstoreBucket 是对象存储桶默认值(v1 单桶)。
	defaultObjstoreBucket = "traincache"

	// envReadStallMinWaitMS 是 read_stall 入直方图最小等待的配置项(D35/Q15;毫秒)。
	envReadStallMinWaitMS = "TRAINCACHE_READ_STALL_MIN_WAIT_MS"
	// defaultReadStallWindowMS 是 read_stall 归因关联窗口默认值(C3;毫秒)。
	defaultReadStallWindowMS = int64(5000)
	// envReadStallWindowMS 是 read_stall 归因关联窗口的配置项(C3;毫秒,
	// 以帧 ts 为中心前后各半个窗口)。
	envReadStallWindowMS = "TRAINCACHE_READ_STALL_WINDOW_MS"

	// defaultIndexRefreshInterval 是前缀感知快照跟随的默认刷新周期(设计《快照与回收》)。
	defaultIndexRefreshInterval = 5 * time.Second
	// envIndexRefreshInterval 覆盖快照跟随刷新周期(time.ParseDuration)。
	envIndexRefreshInterval = "TRAINCACHE_INDEX_REFRESH_INTERVAL"
	// defaultLocalGCInterval 是节点级本地孤儿副本清扫的默认周期(docs/5.1-design.md《回收》)。
	// 周期取 10m:回收只损失一次回源、无需紧实时,但数据集删除后的残留窗口要有界。
	defaultLocalGCInterval = 10 * time.Minute
	// envLocalGCInterval 覆盖本地副本清扫周期(time.ParseDuration)。
	envLocalGCInterval = "TRAINCACHE_LOCAL_GC_INTERVAL"
	// envObjstoreProbeConditionalWrite 控制装配期条件写探测(默认关闭;设计《快照与回收》)。
	envObjstoreProbeConditionalWrite = "TRAINCACHE_OBJSTORE_PROBE_CONDITIONAL_WRITE"
	// envObjstoreCompression 控制 S3 客户端是否声明 gzip(默认关闭;9.0「其他决策」)。
	envObjstoreCompression = "TRAINCACHE_OBJSTORE_COMPRESSION"
	// envFetchRangeParallel 控制每个块是否拆成 4 条 Range GET 并行下载(默认开)。
	envFetchRangeParallel = "TRAINCACHE_FETCH_RANGE_PARALLEL"
	// defaultFetchRangeParallel 是并行下载开关的默认值:默认打开。
	defaultFetchRangeParallel = true

	// envDebugAddr 是 /debug/loglevel 的监听地址(只允许回环;空字符串关闭端点)。
	envDebugAddr = "TRAINCACHE_DEBUG_ADDR"
	// defaultDebugAddr 与三个控制平面进程一致,便于同一套 port-forward 操作。
	defaultDebugAddr = "127.0.0.1:6060"

	// envCacheCapacityBytes 是字节维度缓存上限(M-debug-1/设计《回收与磁盘淘汰》;默认 0=关闭字节淘汰,
	// 只走磁盘水位)。
	envCacheCapacityBytes = "TRAINCACHE_CACHE_CAPACITY_BYTES"
	// defaultEvictInterval 是淘汰循环检查周期默认值(D30;与 evictor 包默认一致)。
	defaultEvictInterval = 30 * time.Second
	// envEvictInterval 覆盖淘汰循环检查周期(time.ParseDuration)。bench 短窗口
	// 测量(跑程 35–48s)用 5s,否则超配额窗口短于周期,淘汰轮是否被观测到看相位。
	envEvictInterval = "TRAINCACHE_EVICT_INTERVAL"
)

// HeatConfig 是热度与磁盘触发线参数(N=24h、M=30min、T=24h(因子 0.5)、k=80%、Δ=5%、M=90%;
// 增 β=0.15、T_R=6h、校准窗口 100/阈值 0.8,并冻结 11 个 TRAINCACHE_HEAT_* env)。
type HeatConfig struct {
	DecayAge            time.Duration // N:超过该年龄的记录直接衰减热度,默认 24h
	DumpInterval        time.Duration // M:每该间隔 dump 一次 heatmap.json,默认 30min
	DecayInterval       time.Duration // T:每隔该间隔全体乘衰减因子,默认 24h
	DecayFactor         float64       // 衰减因子,默认 0.5((0,1])
	HeatOpenBeta        float64       // β:单次打开热度增量系数(§5.5),默认 0.15((0,1])
	HeatTouchHalfLife   time.Duration // T_R:新鲜度 R 半衰期(§5.5),默认 6h
	CalibrateWindow     int           // 交叉校准滑动窗口(次打开),默认 100(>0)
	CalibrateThreshold  float64       // 匹配率低于该值触发重对齐,默认 0.8((0,1])
	DiskTriggerPercent  float64       // k:磁盘利用率触发线(%),默认 80(0..100)
	DiskDeltaPercent    float64       // Δ:触发后回落幅度(%):Sweep 至 k-Δ,默认 5(0..100)
	DiskCriticalPercent float64       // M:激进 Sweep + 告警触发线(%),默认 90(0..100)
}

// TRAINCACHE_HEAT_* env 名(冻结 11 个;duration 走 time.ParseDuration,百分比 0..100)。
const (
	envHeatDecayAge            = "TRAINCACHE_HEAT_DECAY_AGE"
	envHeatDumpInterval        = "TRAINCACHE_HEAT_DUMP_INTERVAL"
	envHeatDecayInterval       = "TRAINCACHE_HEAT_DECAY_INTERVAL"
	envHeatDecayFactor         = "TRAINCACHE_HEAT_DECAY_FACTOR"
	envHeatOpenBeta            = "TRAINCACHE_HEAT_OPEN_BETA"
	envHeatTouchHalfLife       = "TRAINCACHE_HEAT_TOUCH_HALF_LIFE"
	envHeatCalibrateWindow     = "TRAINCACHE_HEAT_CALIBRATE_WINDOW"
	envHeatCalibrateThreshold  = "TRAINCACHE_HEAT_CALIBRATE_THRESHOLD"
	envHeatDiskTriggerPercent  = "TRAINCACHE_HEAT_DISK_TRIGGER_PERCENT"
	envHeatDiskDeltaPercent    = "TRAINCACHE_HEAT_DISK_DELTA_PERCENT"
	envHeatDiskCriticalPercent = "TRAINCACHE_HEAT_DISK_CRITICAL_PERCENT"
)

// Config 是 Agent 运行配置(设计《部署与配置》)。
type Config struct {
	NodeName         nodeid.ID // NODE_NAME(D61:必填、权威节点标识)
	GRPCAddr         string    // TRAINCACHE_GRPC_ADDR,默认 :9410(D61)
	MetricsAddr      string    // TRAINCACHE_METRICS_ADDR,默认 :9411(D61;M1 未起服务,M6 落地)
	Verify           string    // TRAINCACHE_VERIFY:xxh3 | xxh3+sha256,默认 xxh3
	DatasetWhitelist []string  // TRAINCACHE_DATASET_WHITELIST,逗号分隔(§5.8 基数控制)
	CacheRoot        string    // TRAINCACHE_CACHE_ROOT,默认 /var/cache/traincache(本机演练与非标准根场景用)
	OrdersDir        string    // TRAINCACHE_ORDERS_DIR,默认 /run/traincache/orders(§6.2 ring 发现目录)
	// 对象存储接入(经 core objectstore.NewS3Store 构造,通吃 COS/OSS/S3/本地 MinIO)。
	ObjstoreEndpoint  string // TRAINCACHE_OBJSTORE_ENDPOINT,默认 127.0.0.1:9000
	ObjstoreAccessKey string // TRAINCACHE_OBJSTORE_ACCESS_KEY,默认空(匿名/无鉴权)
	ObjstoreSecretKey string // TRAINCACHE_OBJSTORE_SECRET_KEY,默认空
	ObjstoreBucket    string // TRAINCACHE_OBJSTORE_BUCKET,默认 traincache(v1 单桶)
	ObjstoreSecure    bool   // TRAINCACHE_OBJSTORE_SECURE,默认 false("1"/"true"/"yes" 为真)
	// ObjstoreCompression 允许 S3 客户端向源站声明 gzip(默认 false,
	// TRAINCACHE_OBJSTORE_COMPRESSION 覆盖,"1"/"true"/"yes" 为真)。
	// 网关路径同样使用该开关;带 Range 的请求不参与协商。
	ObjstoreCompression bool
	// FetchRangeParallel 控制每个块是否拆成 4 条 Range GET 并行下载(默认 true,
	// TRAINCACHE_FETCH_RANGE_PARALLEL 覆盖,非法值拒绝启动)。
	FetchRangeParallel bool
	Heat               HeatConfig
	// ReadStallMinWaitMS 是 read_stall 入直方图的最小等待毫秒(D35/Q15;默认 100,
	// TRAINCACHE_READ_STALL_MIN_WAIT_MS 覆盖,需 >0)。
	ReadStallMinWaitMS int64
	// ReadStallWindowMS 是 read_stall 归因关联窗口毫秒(C3;默认 5000,
	// TRAINCACHE_READ_STALL_WINDOW_MS 覆盖,非法取值回退默认且不阻断启动)。
	ReadStallWindowMS int64
	// IndexRefreshInterval 是快照跟随刷新周期(设计《快照与回收》;默认 5s,
	// TRAINCACHE_INDEX_REFRESH_INTERVAL 覆盖)。
	IndexRefreshInterval time.Duration
	// LocalGCInterval 是节点级本地孤儿副本清扫周期(docs/5.1-design.md《回收》;默认 10m,
	// TRAINCACHE_LOCAL_GC_INTERVAL 覆盖)。
	LocalGCInterval time.Duration
	// ObjstoreProbeConditionalWrite 开启装配期条件写探测(设计《快照与回收》;默认 false,
	// TRAINCACHE_OBJSTORE_PROBE_CONDITIONAL_WRITE 覆盖,口径同 envBool)。
	ObjstoreProbeConditionalWrite bool
	// GatewayEndpoint 是 Agent 到 S3 合并回源网关的地址(8.1 §5.3;默认空=全部直连,
	// TRAINCACHE_GATEWAY_ENDPOINT 覆盖)。非空即启用,不做 scheme 校验(8.2)。
	GatewayEndpoint string
	// GatewaySecure 控制 Agent 到网关是否 TLS(8.1 §5.3;默认 false,
	// TRAINCACHE_GATEWAY_SECURE 覆盖,口径同 envBool;与 ObjstoreSecure 无关)。
	GatewaySecure bool
	// DebugAddr 是 /debug/loglevel 的监听地址(默认 127.0.0.1:6060,空字符串关闭)。
	DebugAddr string
	// CacheCapacityBytes 是字节维度缓存上限(设计《回收与磁盘淘汰》;默认 0=关闭,只走磁盘水位)。
	// TRAINCACHE_CACHE_CAPACITY_BYTES 覆盖;>0 时 evictor 启用双维度淘汰判定。
	CacheCapacityBytes int64
	// EvictInterval 是淘汰循环检查周期(设计《回收与磁盘淘汰》;默认 30s,
	// TRAINCACHE_EVICT_INTERVAL 覆盖,非法取值拒绝启动)。
	EvictInterval time.Duration
}

// indexRefreshInterval 返回生效的快照跟随刷新周期(未配置/非正 → 默认 5s;
// Config 直接构造的测试与零值场景同样适用)。
func (c Config) indexRefreshInterval() time.Duration {
	if c.IndexRefreshInterval > 0 {
		return c.IndexRefreshInterval
	}
	return defaultIndexRefreshInterval
}

// localGCInterval 返回生效的本地副本清扫周期(未配置/非正 → 默认 10m;
// Config 直接构造的测试与零值场景同样适用)。
func (c Config) localGCInterval() time.Duration {
	if c.LocalGCInterval > 0 {
		return c.LocalGCInterval
	}
	return defaultLocalGCInterval
}

// Load 从环境变量加载配置并校验(设计《部署与配置》):
// NODE_NAME 必填非空;TRAINCACHE_VERIFY 仅接受 xxh3 / xxh3+sha256;
// TRAINCACHE_HEAT_* 非法取值报错(duration 走 time.ParseDuration,百分比 0..100);
// TRAINCACHE_FETCH_RANGE_PARALLEL 只接受 1/true/yes 与 0/false/no,其余取值报错。
func Load() (*Config, error) {
	node, err := nodeid.FromEnv()
	if err != nil {
		return nil, err
	}

	verify := strings.TrimSpace(os.Getenv("TRAINCACHE_VERIFY"))
	if verify == "" {
		verify = VerifyXXH3
	}
	if verify != VerifyXXH3 && verify != VerifyXXH3SHA256 {
		return nil, fmt.Errorf("svc: TRAINCACHE_VERIFY=%q 非法(仅支持 %q / %q)", verify, VerifyXXH3, VerifyXXH3SHA256)
	}

	heat, err := loadHeatConfig()
	if err != nil {
		return nil, err
	}
	readStallMinWaitMS, err := envPositiveInt64(envReadStallMinWaitMS, stallMinWaitMS)
	if err != nil {
		return nil, err
	}
	readStallWindowMS := envPositiveInt64Lenient(envReadStallWindowMS, defaultReadStallWindowMS)
	indexRefreshInterval, err := envDuration(envIndexRefreshInterval, defaultIndexRefreshInterval)
	if err != nil {
		return nil, err
	}
	// 清扫周期与刷新周期同口径:配错即拒绝启动,不静默回退默认值。
	localGCInterval, err := envDuration(envLocalGCInterval, defaultLocalGCInterval)
	if err != nil {
		return nil, err
	}
	cacheCapacityBytes, err := envNonNegInt64(envCacheCapacityBytes, 0)
	if err != nil {
		return nil, err
	}
	evictInterval, err := envDuration(envEvictInterval, defaultEvictInterval)
	if err != nil {
		return nil, err
	}
	fetchRangeParallel, err := envBoolStrict(envFetchRangeParallel, defaultFetchRangeParallel)
	if err != nil {
		return nil, err
	}
	debugAddr, err := loadDebugAddr()
	if err != nil {
		return nil, err
	}

	return &Config{
		NodeName:                      node,
		GRPCAddr:                      envOr("TRAINCACHE_GRPC_ADDR", defaultGRPCAddr),
		MetricsAddr:                   envOr("TRAINCACHE_METRICS_ADDR", defaultMetricsAddr),
		Verify:                        verify,
		DatasetWhitelist:              splitList(os.Getenv("TRAINCACHE_DATASET_WHITELIST")),
		CacheRoot:                     envOr("TRAINCACHE_CACHE_ROOT", defaultCacheRoot),
		OrdersDir:                     envOr("TRAINCACHE_ORDERS_DIR", defaultOrdersDir),
		ObjstoreEndpoint:              envOr("TRAINCACHE_OBJSTORE_ENDPOINT", defaultObjstoreEndpoint),
		ObjstoreAccessKey:             envOr("TRAINCACHE_OBJSTORE_ACCESS_KEY", ""),
		ObjstoreSecretKey:             envOr("TRAINCACHE_OBJSTORE_SECRET_KEY", ""),
		ObjstoreBucket:                envOr("TRAINCACHE_OBJSTORE_BUCKET", defaultObjstoreBucket),
		ObjstoreSecure:                envBool("TRAINCACHE_OBJSTORE_SECURE"),
		ObjstoreCompression:           envBool(envObjstoreCompression),
		FetchRangeParallel:            fetchRangeParallel,
		Heat:                          heat,
		ReadStallMinWaitMS:            readStallMinWaitMS,
		ReadStallWindowMS:             readStallWindowMS,
		IndexRefreshInterval:          indexRefreshInterval,
		LocalGCInterval:               localGCInterval,
		ObjstoreProbeConditionalWrite: envBool(envObjstoreProbeConditionalWrite),
		GatewayEndpoint:               envOr("TRAINCACHE_GATEWAY_ENDPOINT", ""),
		GatewaySecure:                 envBool("TRAINCACHE_GATEWAY_SECURE"),
		DebugAddr:                     debugAddr,
		CacheCapacityBytes:            cacheCapacityBytes,
		EvictInterval:                 evictInterval,
	}, nil
}

// loadDebugAddr 读取 TRAINCACHE_DEBUG_ADDR:未设置 → 默认回环地址;显式设为空
// (或全空白)→ 关闭端点;其余取值必须是回环 host:port。
func loadDebugAddr() (string, error) {
	v, ok := os.LookupEnv(envDebugAddr)
	if !ok {
		return defaultDebugAddr, nil
	}
	v = strings.TrimSpace(v)
	if v == "" {
		return "", nil
	}
	host, port, err := net.SplitHostPort(v)
	if err != nil {
		return "", fmt.Errorf("svc: %s=%q 非法(需 host:port): %w", envDebugAddr, v, err)
	}
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
		return "", fmt.Errorf("svc: %s=%q 非法(端口需 1..65535)", envDebugAddr, v)
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		return "", fmt.Errorf("svc: %s=%q 非法(需绑回环地址)", envDebugAddr, v)
	}
	return v, nil
}

// defaultHeatConfig 返回 默认十一值。
func defaultHeatConfig() HeatConfig {
	return HeatConfig{
		DecayAge:            24 * time.Hour,
		DumpInterval:        30 * time.Minute,
		DecayInterval:       24 * time.Hour,
		DecayFactor:         0.5,
		HeatOpenBeta:        0.15,
		HeatTouchHalfLife:   6 * time.Hour,
		CalibrateWindow:     100,
		CalibrateThreshold:  0.8,
		DiskTriggerPercent:  80,
		DiskDeltaPercent:    5,
		DiskCriticalPercent: 90,
	}
}

// loadHeatConfig 以默认十一值为基底逐项读取 TRAINCACHE_HEAT_* env:
// 未设置/全空白 → 默认;非法取值 → 错误(与 TRAINCACHE_VERIFY 同风格,启动即拦)。
func loadHeatConfig() (HeatConfig, error) {
	cfg := defaultHeatConfig()
	var err error
	setD := func(dst *time.Duration, key string) bool {
		*dst, err = envDuration(key, *dst)
		return err == nil
	}
	setR := func(dst *float64, key string) bool {
		*dst, err = envRatio(key, *dst)
		return err == nil
	}
	setP := func(dst *float64, key string) bool {
		*dst, err = envPercent(key, *dst)
		return err == nil
	}

	if !setD(&cfg.DecayAge, envHeatDecayAge) ||
		!setD(&cfg.DumpInterval, envHeatDumpInterval) ||
		!setD(&cfg.DecayInterval, envHeatDecayInterval) ||
		!setR(&cfg.DecayFactor, envHeatDecayFactor) ||
		!setR(&cfg.HeatOpenBeta, envHeatOpenBeta) ||
		!setD(&cfg.HeatTouchHalfLife, envHeatTouchHalfLife) ||
		!setR(&cfg.CalibrateThreshold, envHeatCalibrateThreshold) ||
		!setP(&cfg.DiskTriggerPercent, envHeatDiskTriggerPercent) ||
		!setP(&cfg.DiskDeltaPercent, envHeatDiskDeltaPercent) ||
		!setP(&cfg.DiskCriticalPercent, envHeatDiskCriticalPercent) {
		return cfg, err
	}
	if cfg.CalibrateWindow, err = envPositiveInt(envHeatCalibrateWindow, cfg.CalibrateWindow); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// envOr 返回环境变量值;未设置或全空白时返回默认值。
func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

// envBool 解析布尔 env(口径:TrimSpace 后 "1"/"true"/"yes",大小写不敏感,为真;
// 未设置或其余取值一律为假,不报错——布尔 env 的错误容忍度高于端口/等级类)。
func envBool(key string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(key))) {
	case "1", "true", "yes":
		return true
	}
	return false
}

// envBoolStrict 解析布尔 env,取值口径与 envBool 一致:"1"/"true"/"yes" 为真,
// "0"/"false"/"no" 为假,大小写不敏感。
// 未设置或全空白 → 默认值;其余取值 → 错误(配置错即拒绝启动,不静默回退)。
func envBoolStrict(key string, def bool) (bool, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	switch strings.ToLower(v) {
	case "1", "true", "yes":
		return true, nil
	case "0", "false", "no":
		return false, nil
	}
	return false, fmt.Errorf("svc: %s=%q 非法(需 true/false 开关值,如 1/true/yes)", key, v)
}

// splitList 逗号切分、TrimSpace、丢空项(TRAINCACHE_DATASET_WHITELIST 解析口径)。
func splitList(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// envDuration 解析 duration env(time.ParseDuration;如 24h / 30m / 1m30s)。
// 未设置或全空白 → 默认值;解析失败或 ≤0 → 错误。
func envDuration(key string, def time.Duration) (time.Duration, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("svc: %s=%q 非法(需 time.ParseDuration 格式,如 24h/30m): %w", key, v, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("svc: %s=%q 非法(需 > 0)", key, v)
	}
	return d, nil
}

// envRatio 解析比例 env((0,1] 区间,如衰减因子/β/校准阈值)。
// 未设置或全空白 → 默认值;非法取值(含 NaN / 区间外)→ 错误。
func envRatio(key string, def float64) (float64, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return 0, fmt.Errorf("svc: %s=%q 非法(需数值): %w", key, v, err)
	}
	if !(f > 0 && f <= 1) { // NaN 比较恒 false → 同样落入错误分支
		return 0, fmt.Errorf("svc: %s=%v 非法(需 0 < x ≤ 1)", key, f)
	}
	return f, nil
}

// envPercent 解析百分比 env(0..100,含端点:/Δ/M 三个触发线)。
// 未设置或全空白 → 默认值;非法取值(含 NaN / 区间外)→ 错误。
func envPercent(key string, def float64) (float64, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return 0, fmt.Errorf("svc: %s=%q 非法(需数值): %w", key, v, err)
	}
	if !(f >= 0 && f <= 100) { // NaN 比较恒 false → 同样落入错误分支
		return 0, fmt.Errorf("svc: %s=%v 非法(需 0..100)", key, f)
	}
	return f, nil
}

// envPositiveInt64 解析正整数 env(如 read_stall 最小等待毫秒)。
// 未设置或全空白 → 默认值;非法取值或 ≤0 → 错误。
func envPositiveInt64(key string, def int64) (int64, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("svc: %s=%q 非法(需整数): %w", key, v, err)
	}
	if n <= 0 {
		return 0, fmt.Errorf("svc: %s=%d 非法(需 > 0)", key, n)
	}
	return n, nil
}

// envPositiveInt64Lenient 解析正整数 env,非法取值(非整数或 ≤0)回退默认值而不报错
// (C3:TRAINCACHE_READ_STALL_WINDOW_MS 容错口径,配置错误不阻断启动)。
func envPositiveInt64Lenient(key string, def int64) int64 {
	n, err := envPositiveInt64(key, def)
	if err != nil {
		return def
	}
	return n
}

// envPositiveInt 解析正整数 env(如校准滑动窗口)。
// 未设置或全空白 → 默认值;非法取值或 ≤0 → 错误。
func envPositiveInt(key string, def int) (int, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("svc: %s=%q 非法(需整数): %w", key, v, err)
	}
	if n <= 0 {
		return 0, fmt.Errorf("svc: %s=%d 非法(需 > 0)", key, n)
	}
	return n, nil
}

// envNonNegInt64 解析非负整数 env(字节上限等;允许 0)。
// 未设置或全空白 → 默认值;非法取值或 <0 → 错误。
func envNonNegInt64(key string, def int64) (int64, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("svc: %s=%q 非法(需非负整数): %w", key, v, err)
	}
	if n < 0 {
		return 0, fmt.Errorf("svc: %s=%d 非法(需 >= 0)", key, n)
	}
	return n, nil
}
