//! 交易分发器：管理 gRPC 连接并将交易广播给各 subscriber。
//!
//! 核心类型：
//! - [`TxDispatcher`]：线程安全的分发器，支持动态注册/注销 subscriber、主动重连
//! - [`SubscriberHandle`]：注册句柄，drop 时自动取消注册

pub mod account_sub;

use grpc_client::TransactionFormat;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};

use futures::{SinkExt, StreamExt};

use grpc_client::YellowstoneGrpc;
use hashbrown::HashMap;
use log::{error, info, warn};
use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::Signature;
use std::time::Instant;
use yellowstone_grpc_proto::geyser::{
    CommitmentLevel, SubscribeRequest, SubscribeRequestFilterTransactions, SubscribeRequestPing, subscribe_update::UpdateOneof,
};

use crate::tx_subscriber::{SubscriberEntry, TxSubscriber};
use account_sub::AccountSubs;

use arc_swap::ArcSwap;

/// 全局 subscriber ID 自增计数器，保证每个 subscriber 注册 ID 全局唯一。
static SUBSCRIBER_ID_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Subscriber 注册句柄，可用于取消注册
///
/// 当 Handle 被 drop 时，会自动取消注册对应的 subscriber
pub struct SubscriberHandle {
    id: u64,
    subscriber: Arc<dyn TxSubscriber>,
    dispatcher: Weak<TxDispatcherInner>,
}

impl SubscriberHandle {
    /// 获取 subscriber 的唯一 ID
    pub fn id(&self) -> u64 {
        self.id
    }

    /// 获取 subscriber 的引用
    pub fn subscriber(&self) -> &Arc<dyn TxSubscriber> {
        &self.subscriber
    }

    /// 手动取消注册（提前释放）
    ///
    /// 返回 true 表示成功取消注册，false 表示已经被取消或 dispatcher 已释放
    pub fn unregister(self) -> bool {
        if let Some(dispatcher) = self.dispatcher.upgrade() {
            dispatcher.unregister_by_id(self.id)
        } else {
            false
        }
    }
}

#[cfg(test)]
mod arrival_window_tests {
    use super::*;

    fn sig(byte: u8) -> Signature {
        Signature::from([byte; 64])
    }

    #[test]
    fn evicts_records_older_than_window() {
        let mut window = ArrivalWindow::new();
        let at = Instant::now();
        window.record(sig(1), 100, at);
        window.record(sig(2), 200, at);
        assert!(window.get(&sig(1)).is_some(), "slot 100 must survive at slot 200");

        // 下一次清理在 210；cutoff = 110，slot 100 被淘汰。
        window.record(sig(3), 210, at);
        assert!(window.get(&sig(1)).is_none(), "slot 100 must be evicted at slot 210");
        assert!(window.get(&sig(2)).is_some());
        assert!(window.get(&sig(3)).is_some());
    }

    #[test]
    fn late_out_of_order_record_is_pruned_on_next_slot_advance() {
        let mut window = ArrivalWindow::new();
        let at = Instant::now();
        window.record(sig(1), 500, at);
        window.record(sig(2), 100, at);
        assert!(window.get(&sig(2)).is_some());

        // 下一次清理在 510；cutoff = 410，迟到插入的 slot 100 被淘汰。
        window.record(sig(3), 510, at);
        assert!(window.get(&sig(2)).is_none());
        assert!(window.get(&sig(1)).is_some());
    }
}

impl Drop for SubscriberHandle {
    fn drop(&mut self) {
        if let Some(dispatcher) = self.dispatcher.upgrade() {
            dispatcher.unregister_by_id(self.id);
        }
    }
}

impl std::fmt::Debug for SubscriberHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubscriberHandle").field("id", &self.id).finish()
    }
}

/// 交易到达时间保留的 slot 窗口（约 40s）。
///
/// 查询方都在交易后 500ms 内取到达时间，100 slot 已远大于实际需要。
const ARRIVAL_WINDOW_SLOTS: u64 = 100;

/// 每推进这么多 slot 清理一次，避免每个 slot 都扫全表。
/// 因此实际保留窗口是最多 `ARRIVAL_WINDOW_SLOTS + ARRIVAL_PRUNE_INTERVAL_SLOTS`。
const ARRIVAL_PRUNE_INTERVAL_SLOTS: u64 = 10;

/// 交易到达时间记录（按 slot 窗口淘汰旧条目）。
///
/// 之前这里是 `ShardMap`，每笔全链交易都会插入，但清理分支是空的：
/// `ShardMap` 没有批量遍历删除接口，`cutoff` 算完就被丢弃，导致该表随全链
/// 交易量无限增长（实测每个进程约 1 GiB/h）。现在改为单把锁保护的有界窗口，
/// 单条记录约 96B，100 slot × 几千 TPS 约 20~25MB，每 10 slot 才扫描一次。
struct ArrivalWindow {
    entries: HashMap<Signature, (u64, Instant)>,
    max_slot: u64,
    last_prune_slot: u64,
}

impl ArrivalWindow {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            max_slot: 0,
            last_prune_slot: 0,
        }
    }

    fn record(&mut self, sig: Signature, slot: u64, at: Instant) {
        if slot > self.max_slot {
            self.max_slot = slot;
            if slot >= self.last_prune_slot.saturating_add(ARRIVAL_PRUNE_INTERVAL_SLOTS) {
                self.last_prune_slot = slot;
                let cutoff = slot.saturating_sub(ARRIVAL_WINDOW_SLOTS);
                self.entries.retain(|_, (seen_slot, _)| *seen_slot >= cutoff);
            }
        }
        self.entries.insert(sig, (slot, at));
    }

    fn get(&self, sig: &Signature) -> Option<Instant> {
        self.entries.get(sig).map(|(_, at)| *at)
    }
}

static ARRIVAL_TIMES: LazyLock<Mutex<ArrivalWindow>> = LazyLock::new(|| Mutex::new(ArrivalWindow::new()));

/// 查询 sig 的 dispatcher 到达时间。
pub async fn arrival_time(sig: &Signature) -> Option<Instant> {
    ARRIVAL_TIMES.lock().unwrap_or_else(|e| e.into_inner()).get(sig)
}

/// 订阅响应是否请求 gzip（服务端 → 客户端的下行压缩）。
///
/// 默认**开**；环境变量 `YELLOWSTONE_GRPC_COMPRESSION_ENCODING`：
/// - 未设置 / 空 / `gzip` → 开
/// - `none` / `identity` / `off` → 关（排障或服务端不兼容时退回明文）
///
/// 只影响接收方向。Yellowstone 服务端默认 `compression.send = [gzip, zstd]`，
/// 只有客户端在握手时带了 `grpc-accept-encoding` 才会压；不支持的服务端会忽略
/// 这个头、照样发明文，不会报错，所以默认开着是安全的。
fn gzip_enabled() -> bool {
    let Ok(raw) = std::env::var("YELLOWSTONE_GRPC_COMPRESSION_ENCODING") else {
        return true;
    };
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "gzip" => true,
        "none" | "identity" | "off" => false,
        other => {
            warn!("⚠️ 未知 YELLOWSTONE_GRPC_COMPRESSION_ENCODING={other}（仅支持 gzip / none），按 gzip 处理");
            true
        }
    }
}

/// 交易分发器的内部实现，通过 [`Arc`] 共享给 [`SubscriberHandle`]。
struct TxDispatcherInner {
    subscribers: ArcSwap<HashMap<u64, SubscriberEntry>>,
    account_filters: ArcSwap<Option<Vec<String>>>,
    account_subs: AccountSubs,
    /// 账户订阅变更时通知 gRPC 循环重新发送 SubscribeRequest
    account_change_notify: tokio::sync::Notify,
    /// 账户订阅列表的**代际计数**：每次变更 +1。
    ///
    /// 单靠 [`Self::account_change_notify`] 是不可靠的 —— `Notify` 是**边沿触发**，
    /// 在 `select!` 里若其它分支先就绪，`notified()` future 会被 drop 而**丢掉通知**；
    /// 且 `notify_one()` 同时只存 1 个许可。订阅列表一次新增几十个地址时，
    /// 那次通知一旦丢失，这批地址就**永远不会被订上**。
    ///
    /// 所以 gRPC 循环改成**电平触发**：定时比对代际计数，不等就重发。
    account_change_gen: AtomicU64,
    /// gRPC 流是否已经成功订阅并在收包。断流时必须为 false，
    /// 供依赖「全链交易流完整性」的消费者（如资金模板证据）判断来源是否就绪。
    stream_connected: AtomicBool,
    /// 成功建立 gRPC 订阅的次数。变化即表示发生过断流/重连。
    stream_generation: AtomicU64,
    /// 已经主动拉过初值的账户（每个地址只拉一次）。
    primed: std::sync::Mutex<hashbrown::HashSet<Pubkey>>,
    /// 限制初值拉取的并发度，避免一次订阅几百个账户时把 RPC 打爆。
    prime_sem: Arc<tokio::sync::Semaphore>,
}

/// 线程安全的交易分发器。
///
/// 支持多 subscriber 并发处理，并内置带自动重连的 gRPC 订阅循环。
/// 可安全地在多个线程中 clone 和共享。
pub struct TxDispatcher {
    inner: Arc<TxDispatcherInner>,
}

impl Default for TxDispatcher {
    fn default() -> Self {
        Self {
            inner: Arc::new(TxDispatcherInner {
                subscribers: ArcSwap::from_pointee(HashMap::new()),
                account_filters: ArcSwap::from_pointee(None),
                account_subs: AccountSubs::new(),
                account_change_notify: tokio::sync::Notify::new(),
                account_change_gen: AtomicU64::new(0),
                stream_connected: AtomicBool::new(false),
                stream_generation: AtomicU64::new(0),
                primed: std::sync::Mutex::new(hashbrown::HashSet::new()),
                prime_sem: Arc::new(tokio::sync::Semaphore::new(account_sub::PRIME_CONCURRENCY)),
            }),
        }
    }
}

impl Clone for TxDispatcher {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl TxDispatcher {
    /// 创建空的 dispatcher，不含任何 subscriber 和过滤器。
    pub fn new() -> Self {
        Self::default()
    }

    /// 设置账户过滤器，只订阅涉及这些账户的交易
    ///
    /// # 参数
    /// - `accounts`: 要监听的账户列表
    ///
    /// # 示例
    /// ```rust,ignore
    /// let dispatcher = TxDispatcher::new();
    /// dispatcher.with_account_filters(vec![
    ///     Pubkey::from_str("...").unwrap(),
    /// ]);
    /// ```
    pub fn with_account_filters(&self, accounts: Vec<Pubkey>) -> &Self {
        let account_strings: Vec<String> = accounts.iter().map(|pk| pk.to_string()).collect();
        self.inner.account_filters.store(Arc::new(Some(account_strings)));
        info!("✅ TxDispatcher 账户过滤器已设置，共 {} 个账户", accounts.len());
        self
    }

    /// 清除账户过滤器，订阅全链交易（如果节点支持）
    pub fn clear_account_filters(&self) -> &Self {
        self.inner.account_filters.store(Arc::new(None));
        info!("🔄 TxDispatcher 账户过滤器已清除，订阅全链交易");
        self
    }

    /// 注册 subscriber（旧接口，保持向后兼容）
    ///
    /// 注意：使用此方法注册的 subscriber 无法取消注册
    /// 如需取消注册功能，请使用 `register_with_handle` 方法
    pub fn register(&self, sub: Arc<dyn TxSubscriber>) -> &Self {
        let id = SUBSCRIBER_ID_COUNTER.fetch_add(1, Ordering::SeqCst);
        let accept_failed = sub.accept_failed();
        let entry = SubscriberEntry {
            sub: sub.clone(),
            accept_failed,
        };
        let old = self.inner.subscribers.load();
        let mut new = (**old).clone();
        new.insert(id, entry);
        let count = new.len();
        self.inner.subscribers.store(Arc::new(new));

        info!(
            "✅ Subscriber 已注册 [{}] ID: {}，当前共 {} 个 subscriber",
            sub.name(),
            id,
            count
        );

        self
    }

    /// 注册 subscriber，但不打注册日志。
    ///
    /// 给买入/卖出会话这类每笔交易都会注册一次的热路径用：注册本身要 clone
    /// 整个 subscriber 表，再打一行 info 会额外占用截单前的微秒级预算。
    pub fn register_quiet(&self, sub: Arc<dyn TxSubscriber>) -> &Self {
        let id = SUBSCRIBER_ID_COUNTER.fetch_add(1, Ordering::SeqCst);
        let accept_failed = sub.accept_failed();
        let entry = SubscriberEntry { sub, accept_failed };
        let old = self.inner.subscribers.load();
        let mut new = (**old).clone();
        new.insert(id, entry);
        self.inner.subscribers.store(Arc::new(new));
        self
    }

    /// 注册 subscriber 并返回句柄（推荐使用）
    ///
    /// 返回的 `SubscriberHandle` 会在 drop 时自动取消注册
    /// 也可以手动调用 `handle.unregister()` 提前释放
    ///
    /// # 示例
    /// ```rust,ignore
    /// // 自动管理生命周期
    /// {
    ///     let handle = dispatcher.register_with_handle(Arc::new(my_subscriber));
    ///     // ... 使用
    /// } // handle drop 时自动取消注册
    ///
    /// // 或手动控制
    /// let handle = dispatcher.register_with_handle(Arc::new(my_subscriber));
    /// handle.unregister(); // 提前手动取消
    /// ```
    pub fn register_with_handle(&self, sub: Arc<dyn TxSubscriber>) -> SubscriberHandle {
        let id = SUBSCRIBER_ID_COUNTER.fetch_add(1, Ordering::SeqCst);
        let accept_failed = sub.accept_failed();
        let entry = SubscriberEntry {
            sub: sub.clone(),
            accept_failed,
        };
        let old = self.inner.subscribers.load();
        let mut new = (**old).clone();
        new.insert(id, entry);
        let count = new.len();
        self.inner.subscribers.store(Arc::new(new));

        info!(
            "✅ Subscriber 已注册 [{}] ID: {}，当前共 {} 个 subscriber",
            sub.name(),
            id,
            count
        );

        SubscriberHandle {
            id,
            subscriber: sub,
            dispatcher: Arc::downgrade(&self.inner),
        }
    }

    /// 获取当前注册的 subscriber 数量
    pub fn subscriber_count(&self) -> usize {
        self.inner.subscribers.load().len()
    }

    /// 全链 gRPC 交易流当前是否已成功订阅并处于连接状态。
    pub fn stream_connected(&self) -> bool {
        self.inner.stream_connected.load(Ordering::SeqCst)
    }

    /// 成功建立订阅的次数。资金证据消费者用它在断流后 fail-closed。
    pub fn stream_generation(&self) -> u64 {
        self.inner.stream_generation.load(Ordering::SeqCst)
    }
}

impl TxDispatcherInner {
    /// 按 ID 超找并移除 subscriber，成功返回 `true`。
    fn unregister_by_id(&self, id: u64) -> bool {
        let old = self.subscribers.load();
        if let Some(entry) = old.get(&id) {
            let name = entry.sub.name();
            let mut new = (**old).clone();
            new.remove(&id);
            let count = new.len();
            self.subscribers.store(Arc::new(new));

            info!(
                "✅ Subscriber 已取消注册 [{}] ID: {}，当前剩余 {} 个 subscriber",
                name, id, count
            );
            true
        } else {
            false
        }
    }
}

impl TxDispatcher {
    /// 将一笔交易广播给所有已注册的 subscriber。
    ///
    /// 每个 subscriber 在独立的 tokio 任务中并发运行 `interested` 和 `on_tx`。
    /// 返回 `None` 的 subscriber 会被自动移除。
    ///
    /// 交易以一个共享的 [`TxCtx`](utils::tx_ctx::TxCtx) 分发：指令序列由第一个
    /// 需要它的 subscriber 展平一次，其余人复用（改造前每个 subscriber 各展平一遍）。
    /// 指令是**懒展平**的 —— 没有任何 subscriber 命中时，连解析都不会发生。
    pub async fn dispatch(&self, tx: Arc<TransactionFormat>) {
        let slot = tx.slot;
        // solana 4.x：`TransactionFormat` 不再直接暴露 `signature`，
        // 从交易签名列表取第一条（即 fee payer 的签名，也是链上标识这笔交易的 sig）。
        let sig = tx.transaction.signatures.first().copied().unwrap_or_default();
        // 先记到达时间；slot 推进时顺带淘汰 10 slot 前的旧记录，内存有界。
        let arrived_at = Instant::now();
        ARRIVAL_TIMES
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .record(sig, slot, arrived_at);
        let subs = self.inner.subscribers.load();
        let is_failed = tx.meta.as_ref().map(|m| m.status.is_err()).unwrap_or(true);

        // 一笔交易只建一个上下文：指令由第一个需要它的 subscriber 展平一次，
        // 其余人共享同一个 Arc（改造前是每个 subscriber 各展平一遍）。
        let ctx = Arc::new(utils::tx_ctx::TxCtx::new(tx));

        // 为每个 subscriber 独立 spawn 任务
        for (id, entry) in subs.iter() {
            // 失败交易：只有 accept_failed 的 subscriber 才处理
            if is_failed && !entry.accept_failed {
                continue;
            }
            let id = *id;
            let sub = entry.sub.clone();
            let ctx = ctx.clone();
            let dispatcher = self.inner.clone();

            tokio::spawn(async move {
                match sub.interested(&ctx).await {
                    Some(true) => {
                        tokio::spawn(async move {
                            sub.on_tx(ctx).await;
                        });
                    }
                    Some(false) => {}
                    None => {
                        dispatcher.unregister_by_id(id);
                    }
                }
            });
        }
    }

    /// 启动 gRPC 监听循环，自动重连直到进程退出。
    ///
    /// 使用指数退避（最大 60s）应对网络中断。
    /// gRPC URL 从环境变量 `YELLOWSTONE_GRPC_URL` 读取，token 从 `YELLOWSTONE_GRPC_TOKEN` 读取（可选）。
    /// 订阅响应压缩默认 gzip，见 [`gzip_enabled`]。
    pub async fn run(&self) {
        // ── 读取连接配置 ─────────────────────────────────────────────────────
        let url = std::env::var("YELLOWSTONE_GRPC_URL").expect("YELLOWSTONE_GRPC_URL must be set");
        let token = std::env::var("YELLOWSTONE_GRPC_TOKEN").ok();

        if let Some(ref t) = token {
            info!("✅ 使用 Yellowstone token 认证: {}", &t[..8]);
        } else {
            warn!("⚠️ 未设置 YELLOWSTONE_GRPC_TOKEN，请确保您使用的节点无需认证");
        }

        // ── 订阅响应压缩（省下行流量）──────────────────────────────────────
        // 交易/账户推送是大头；上行只有 SubscribeRequest / Ping，不值得压，
        // 所以只开「服务端 → 客户端」方向（tonic 的 accept_compressed）。
        let gzip = gzip_enabled();
        if gzip {
            info!("🗜️ gRPC 订阅响应压缩：gzip（YELLOWSTONE_GRPC_COMPRESSION_ENCODING=none 可关闭）");
        } else {
            info!("🗜️ gRPC 订阅响应压缩：已关闭（identity）");
        }

        // ── 重连退避参数 ─────────────────────────────────────────────────────
        // 首次重连等 1s，之后每次翻倍，最多等 60s。
        // gRPC 流正常结束时重置为 1s（说明节点只是重启，很快能连上）。
        let mut reconnect_delay = tokio::time::Duration::from_secs(1);
        let max_reconnect_delay = tokio::time::Duration::from_secs(60);

        // ── 永久重连循环 ─────────────────────────────────────────────────────
        loop {
            info!("🔗 正在连接到 Yellowstone gRPC: {}", url);

            match self.run_once(&url, token.as_deref(), gzip).await {
                Ok(_) => {
                    // gRPC 流正常结束（极少见，节点可能做了优雅关闭）
                    warn!("⚠️ gRPC 流正常结束，准备重连...");
                    reconnect_delay = tokio::time::Duration::from_secs(1);
                }
                Err(e) => {
                    // gRPC 流异常断开（网络抖动、节点崩溃等）
                    error!("❌ gRPC 连接错误: {}, 等待 {:?} 后重连", e, reconnect_delay);
                    tokio::time::sleep(reconnect_delay).await;
                    // 指数退避，最多到 max_reconnect_delay
                    reconnect_delay = (reconnect_delay * 2).min(max_reconnect_delay);
                }
            }

            self.inner.stream_connected.store(false, Ordering::SeqCst);
            info!("🔄 准备重新连接...");
            tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
        }
    }

    /// 建立一次性 gRPC 订阅并持续处理直到流结束或出错。
    async fn run_once(&self, url: &str, token: Option<&str>, gzip: bool) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // ── ① 连接 gRPC 节点 ──────────────────────────────────────────────────
        // 建立与 Yellowstone gRPC 的长连接，使用 TLS 加密。
        // 如果节点要求 token 认证（通过 YELLOWSTONE_GRPC_TOKEN 环境变量传入），
        // 此处会一并带上。
        //
        // `gzip` 打开后只在握手时声明 `grpc-accept-encoding: gzip`，
        // 是否真的压缩由服务端决定（见 `gzip_enabled`）。
        let mut grpc = YellowstoneGrpc::new(url.to_string(), token.map(|s| s.to_string()));
        if gzip {
            grpc = grpc.gzip();
        }
        let client = grpc
            .build_client()
            .await
            .map_err(|e| format!("Failed to build gRPC client: {:?}", e))?;

        // ── ② 读取账户过滤器（决定交易流要监听哪些程序的交易）─────────────────
        // account_filters 由外部通过 with_account_filters() 设置，
        // 例如 PumpMigrateMonitor 设置为只监听 PUMP_PROGRAM_ID 的交易。
        // 为 None 时 account_include 为空 vec，Yellowstone 视为"不过滤"（全量交易）。
        let account_filters = self.inner.account_filters.load();
        let account_include = match account_filters.as_ref() {
            Some(accounts) => {
                info!("📋 使用账户过滤器，共 {} 个账户", accounts.len());
                accounts.clone()
            }
            None => {
                info!("🌐 订阅全链交易（无账户过滤）");
                vec![]
            }
        };

        // ── ③ 构建交易流过滤器（TxSubscriber 的数据来源）──────────────────────
        // tx_filter 定义了我们从 Yellowstone 收到的交易要满足什么条件：
        //   vote: false    → 排除投票交易
        //   failed: false  → 排除失败交易
        //   account_include → 只收涉及特定程序的交易（空 = 全量）
        // 这个 filter 在整个连接生命周期内不变，但 account_change 重发订阅时
        // 必须原样带上，否则交易订阅会被清空。
        let tx_filter = SubscribeRequestFilterTransactions {
            vote: Some(false),
            failed: None, // 接收全部交易（成功+失败），由 subscriber.accept_failed() 过滤
            signature: None,
            account_include,
            account_exclude: vec![],
            account_required: vec![],
            // yellowstone-grpc-proto 12.x 新增字段，不使用。
            cuckoo_account_include: None,
            token_accounts: None,
        };

        // ── ④ 构建账户订阅过滤器（AccountSubs / WatchCreator 的数据来源）─────
        // 闭包：从 account_subs 实时读取当前所有活跃的账户地址，
        // 构建 SubscribeRequestFilterAccounts。空则返回空 HashMap（不订阅任何账户）。
        // 每次 account_change_notify 触发时调用，确保只订阅当前需要的账户。
        // 注意：SubscribeRequest 来自 yellowstone_grpc_proto，字段是 std HashMap，
        // 这里必须用 std 版本，不能用 foldhash 的 hashbrown::HashMap。
        let build_account_subs = |inner: &TxDispatcherInner| -> std::collections::HashMap<
            String,
            yellowstone_grpc_proto::geyser::SubscribeRequestFilterAccounts,
        > {
            let subs = &inner.account_subs;
            let addrs: Vec<String> = subs.active_addresses().iter().map(|a| a.to_string()).collect();
            if addrs.is_empty() {
                std::collections::HashMap::new()
            } else {
                std::collections::HashMap::from([(
                    "acc".to_string(),
                    yellowstone_grpc_proto::geyser::SubscribeRequestFilterAccounts {
                        account: addrs,
                        owner: vec![],
                        filters: vec![],
                        nonempty_txn_signature: None,
                        // yellowstone-grpc-proto 12.x 新增字段，不使用。
                        cuckoo_accounts_filter: None,
                    },
                )])
            }
        };

        // ── ⑤ 发送初始订阅请求 ───────────────────────────────────────────────
        // 同时订阅交易流 (transactions) 和账户更新流 (accounts)。
        // commitment = Processed：交易/账户一旦被节点处理就推送，延迟最低。
        let subscribe_request = SubscribeRequest {
            transactions: std::collections::HashMap::from([("trade-monitor".to_string(), tx_filter.clone())]),
            accounts: build_account_subs(&self.inner),
            commitment: Some(CommitmentLevel::Processed.into()),
            ..Default::default()
        };

        // subscribe_tx：用于后续发送心跳 (pong) 和更新订阅。
        // stream：接收节点推送的交易、账户更新、心跳请求。
        let (mut subscribe_tx, mut stream) = client.lock().await.subscribe_with_request(Some(subscribe_request)).await?;
        self.inner.stream_connected.store(true, Ordering::SeqCst);
        self.inner.stream_generation.fetch_add(1, Ordering::SeqCst);

        info!("✅ gRPC 订阅成功，开始监听交易+账户");

        // ── ⑥ 事件循环：同时监听 gRPC 消息流 和 账户订阅变更 ─────────────
        //
        // 账户订阅用「代际计数 + 定时电平检查」而**不是**纯 Notify：
        // `Notify` 是边沿触发，`select!` 里若交易流分支先就绪，`notified()` future
        // 会被 drop 而**丢掉通知**；`notify_one()` 又只存 1 个许可 —— 一次新增
        // 几十个账户时那次通知一旦丢失，这批账户就**永远订不上**。
        let mut sub_tick = tokio::time::interval(tokio::time::Duration::from_millis(500));
        let mut sent_gen = self.inner.account_change_gen.load(Ordering::Relaxed);
        loop {
            tokio::select! {
                // ─── 分支 A：gRPC 流有消息到达 ───────────────────────────────
                message = stream.next() => {
                    match message {
                        Some(Ok(msg)) => match msg.update_oneof {
                            // A1. 交易事件：转换成 TransactionFormat，分发给所有 TxSubscriber
                            Some(UpdateOneof::Transaction(sut)) => {
                                let tx: TransactionFormat = sut.into();
                                self.dispatch(Arc::new(tx)).await;
                            }
                            // A2. 心跳请求 (Ping)：回复 Pong 保持连接活跃
                            Some(UpdateOneof::Ping(_)) => {
                                let _ = subscribe_tx
                                    .send(SubscribeRequest {
                                        ping: Some(SubscribeRequestPing { id: 1 }),
                                        ..Default::default()
                                    })
                                    .await;
                            }
                            // A3. 账户更新：交给 AccountSubs 触发回调 (WatchCreator 等)
                            //     `info.lamports` 一并存进缓存（`get_lamports()` 的读口，
                            //     给 dash `CheckBalanceDrop` 哨兵当链下缓存用）；
                            //     `acct.slot` + `info.txn_signature` 一起带上 ——
                            //     缓存里两路数据源（账户流 / 交易流）靠 slot 单调合并，
                            //     签名只进诊断元数据（查询时才打日志，见 LamportsMeta）。
                            Some(UpdateOneof::Account(acct)) => {
                                let slot = acct.slot;
                                if let Some(info) = acct.account {
                                    let txn_signature = info
                                        .txn_signature
                                        .as_deref()
                                        .and_then(|b| <[u8; 64]>::try_from(b).ok())
                                        .map(Signature::from);
                                    if let Ok(addr) = Pubkey::try_from(info.pubkey) {
                                        self.inner.account_subs.update_and_fire(
                                            &addr,
                                            info.data,
                                            info.lamports,
                                            slot,
                                            txn_signature,
                                        );
                                    }
                                }
                            }
                            // A4. 其他消息类型（slot、entry 等）：忽略
                            _ => {}
                        },
                        // gRPC 流错误：抛给外层 run() 触发重连
                        Some(Err(error)) => {
                            return Err(format!("gRPC stream error: {:?}", error).into());
                        }
                        // gRPC 流正常结束（极少发生）：返回 Ok，外层 run() 也会重连
                        None => {
                            warn!("gRPC stream ended");
                            return Ok(());
                        }
                    }
                }
                // ─── 分支 B：账户订阅列表可能变了 ─────────────────────
                // 电平触发：每 500ms 比一次代际计数，不等才重发。
                // 重发失败时**不**更新 `sent_gen`，下个 tick 会自动重试。
                // 注意必须带上 transactions，否则交易订阅会被清空。
                _ = sub_tick.tick() => {
                    let cur_gen = self.inner.account_change_gen.load(Ordering::Relaxed);
                    if cur_gen == sent_gen {
                        continue;
                    }
                    let updated_accounts = build_account_subs(&self.inner);
                    let n: usize = updated_accounts.values().map(|f| f.account.len()).sum();
                    match subscribe_tx
                        .send(SubscribeRequest {
                            transactions: std::collections::HashMap::from([(
                                "trade-monitor".to_string(),
                                tx_filter.clone(),
                            )]),
                            accounts: updated_accounts,
                            commitment: Some(CommitmentLevel::Processed.into()),
                            ..Default::default()
                        })
                        .await
                    {
                        Ok(()) => {
                            sent_gen = cur_gen;
                            info!("🔁 重发订阅成功：transactions + {n} 个账户 (gen={cur_gen})");
                        }
                        Err(e) => error!("❌ 重发订阅失败（账户数 {n}, gen={cur_gen}）：{e} —— 下个 tick 重试"),
                    }
                }
            }
        }
    }
}
