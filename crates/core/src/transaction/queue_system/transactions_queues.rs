use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
};

use alloy::{
    consensus::TypedTransaction,
    transports::{RpcError, TransportErrorKind},
};
use chrono::{DateTime, Utc};
use thiserror::Error;
use tokio::sync::Mutex;
use tracing::{error, info, warn};

// 教程导读序号对照（建议从【05】开始顺着读）：
// 【01】状态机总览（TransactionStatus：PENDING → INMEMPOOL → MINED → CONFIRMED / FAILED / EXPIRED 等）
// 【02】启动与队列重建（start.rs 会构造 `TransactionsQueues` 并启动 worker 循环）
// 【03】多实例/租约（当前实现是单进程内存队列；多实例需要额外 lease/claim，见 `重构设计.md`）
// 【04】Nonce 管理（这里负责：读链上 nonce → sync NonceManager → 分配 nonce；以及 nonce 自愈）
// 【05】入口入队（API 最终会调用 `add_transaction()`，把请求落库并放入 PENDING）
// 【06】构造/签名/广播（真正广播发生在 `process_single_pending()` → `TransactionsQueue::send_transaction()`）
// 【07】同 nonce 竞争（cancel/replace 在本文件处理，inmempool 阶段 winner/loser 结算在 `TransactionsQueue::move_inmempool_to_mining()`）
// 【08】回执/确认/幂等落库（process_single_inmempool / process_single_mined + db/write.rs）

/// Error types for transaction queues operations.
#[derive(Error, Debug)]
pub enum TransactionsQueuesError {
    #[error("Wallet or provider error: {0}")]
    WalletOrProvider(#[from] WalletOrProviderError),
    #[error("Database connection error: {0}")]
    DatabaseConnection(#[from] PostgresConnectionError),
}

use super::{
    start::spawn_processing_tasks_for_relayer,
    transactions_queue::TransactionsQueue,
    types::{
        AddTransactionError, CancelTransactionError, CancelTransactionResult, CompetitionType,
        EditableTransactionType, ProcessInmempoolStatus, ProcessInmempoolTransactionError,
        ProcessMinedStatus, ProcessMinedTransactionError, ProcessPendingStatus,
        ProcessPendingTransactionError, ProcessResult, ReplaceTransactionError,
        ReplaceTransactionResult, TransactionRelayerSetup, TransactionToSend,
        TransactionsQueueSetup,
    },
};
use crate::transaction::api::RelayTransactionRequest;
use crate::transaction::queue_system::types::SendTransactionGasPriceError;
use crate::transaction::types::{TransactionBlob, TransactionConversionError, TransactionSpeed};
use crate::{
    gas::{BlobGasOracleCache, BlobGasPriceResult, GasLimit, GasOracleCache, GasPriceResult},
    postgres::{PostgresClient, PostgresConnectionError},
    relayer::RelayerId,
    safe_proxy::SafeProxyManager,
    shared::{cache::Cache, common_types::WalletOrProviderError},
    shutdown::enter_critical_operation,
    transaction::{
        cache::invalidate_transaction_no_state_cache,
        nonce_manager::NonceManager,
        queue_system::types::TransactionQueueSendTransactionError,
        types::{Transaction, TransactionData, TransactionId, TransactionStatus, TransactionValue},
    },
    webhooks::WebhookManager,
};

/// Container for managing multiple transaction queues across different relayers.
///
/// This struct coordinates transaction processing for all active relayers,
/// providing centralized access to individual queue operations and shared resources.
pub struct TransactionsQueues {
    pub queues: HashMap<RelayerId, Arc<Mutex<TransactionsQueue>>>,
    pub relayer_block_times_ms: HashMap<RelayerId, u64>,
    gas_oracle_cache: Arc<Mutex<GasOracleCache>>,
    blob_gas_oracle_cache: Arc<Mutex<BlobGasOracleCache>>,
    db: PostgresClient,
    cache: Arc<Cache>,
    webhook_manager: Option<Arc<Mutex<WebhookManager>>>,
    safe_proxy_manager: Arc<SafeProxyManager>,
}

impl TransactionsQueues {
    pub async fn new(
        setups: Vec<TransactionRelayerSetup>,
        gas_oracle_cache: Arc<Mutex<GasOracleCache>>,
        blob_gas_oracle_cache: Arc<Mutex<BlobGasOracleCache>>,
        cache: Arc<Cache>,
        webhook_manager: Option<Arc<Mutex<WebhookManager>>>,
        safe_proxy_manager: Arc<SafeProxyManager>,
    ) -> Result<Self, TransactionsQueuesError> {
        let mut queues = HashMap::new();
        let mut relayer_block_times_ms = HashMap::new();

        for setup in setups {
            let current_nonce = setup.evm_provider.get_nonce(&setup.relayer).await?;

            info!(
                "Startup nonce synchronization for relayer {} ({}): synchronizing nonce manager with on-chain nonce {}",
                setup.relayer.name, setup.relayer.id, current_nonce.into_inner()
            );

            relayer_block_times_ms.insert(setup.relayer.id, setup.evm_provider.blocks_every);

            queues.insert(
                setup.relayer.id,
                Arc::new(Mutex::new(TransactionsQueue::new(
                    TransactionsQueueSetup::new(
                        setup.relayer,
                        setup.evm_provider,
                        NonceManager::new(current_nonce),
                        setup.pending_transactions,
                        setup.inmempool_transactions,
                        setup.mined_transactions,
                        safe_proxy_manager.clone(),
                        setup.gas_bump_config,
                        setup.max_gas_price_multiplier,
                    ),
                    gas_oracle_cache.clone(),
                    blob_gas_oracle_cache.clone(),
                ))),
            );
        }

        Ok(Self {
            queues,
            relayer_block_times_ms,
            gas_oracle_cache,
            blob_gas_oracle_cache,
            db: PostgresClient::new().await?,
            cache,
            webhook_manager,
            safe_proxy_manager,
        })
    }

    /// Retrieves a transaction queue for the specified relayer.
    pub fn get_transactions_queue(
        &self,
        relayer_id: &RelayerId,
    ) -> Option<Arc<Mutex<TransactionsQueue>>> {
        self.queues.get(relayer_id).cloned()
    }

    /// Retrieves a transaction queue for the specified relayer.
    pub fn get_transactions_queue_unsafe(
        &self,
        relayer_id: &RelayerId,
    ) -> Result<Arc<Mutex<TransactionsQueue>>, String> {
        self.queues
            .get(relayer_id)
            .cloned()
            .ok_or_else(|| format!("transactions queue does not exist for relayer: {}", relayer_id))
    }

    /// Removes a transaction queue for the specified relayer.
    pub async fn delete_queue(&mut self, relayer_id: &RelayerId) {
        self.queues.remove(relayer_id);
    }

    /// Invalidates the cache entry for a specific transaction.
    async fn invalidate_transaction_cache(&self, id: &TransactionId) {
        invalidate_transaction_no_state_cache(&self.cache, id).await;
    }

    /// Returns the count of pending transactions for a specific relayer.
    pub async fn pending_transactions_count(&self, relayer_id: &RelayerId) -> usize {
        if let Some(queue_arc) = self.get_transactions_queue(relayer_id) {
            let queue = queue_arc.lock().await;
            queue.get_pending_transaction_count().await
        } else {
            0
        }
    }

    /// Returns the count of in-mempool transactions for a specific relayer.
    pub async fn inmempool_transactions_count(&self, relayer_id: &RelayerId) -> usize {
        if let Some(queue_arc) = self.get_transactions_queue(relayer_id) {
            let queue = queue_arc.lock().await;
            queue.get_inmempool_transaction_count().await
        } else {
            0
        }
    }

    /// Adds a new relayer and its transaction queue to the system.
    pub async fn add_new_relayer(
        &mut self,
        setup: TransactionsQueueSetup,
        queues_arc: Arc<Mutex<TransactionsQueues>>,
    ) -> Result<(), WalletOrProviderError> {
        let current_nonce = setup.evm_provider.get_nonce(&setup.relayer).await?;
        let relayer_id = setup.relayer.id;

        self.queues.insert(
            relayer_id,
            Arc::new(Mutex::new(TransactionsQueue::new(
                TransactionsQueueSetup::new(
                    setup.relayer,
                    setup.evm_provider,
                    NonceManager::new(current_nonce),
                    VecDeque::new(),
                    VecDeque::new(),
                    HashMap::new(),
                    self.safe_proxy_manager.clone(),
                    setup.gas_bump_config,
                    setup.max_gas_price_multiplier,
                ),
                self.gas_oracle_cache.clone(),
                self.blob_gas_oracle_cache.clone(),
            ))),
        );

        spawn_processing_tasks_for_relayer(queues_arc, &relayer_id).await;

        Ok(())
    }

    fn expires_at(&self) -> DateTime<Utc> {
        Utc::now() + chrono::Duration::hours(12)
    }

    /// Checks if a transaction has expired.
    fn has_expired(&self, transaction: &Transaction) -> bool {
        transaction.expires_at < Utc::now()
    }

    /// Converts a transaction to a no-op transaction.
    fn transaction_to_noop(
        &self,
        transactions_queue: &mut TransactionsQueue, // 入参：该 relayer 的队列（用于取 relayer 自己的地址）
        transaction: &mut Transaction, // 入参：要被“改写成 noop”的交易（就地修改）
    ) {
        // 【08.2】noop 的定义：一笔“对业务无副作用”的交易（通常给自己转 0 / data 为空）
        // 目的：当一笔交易已经过期、但它又卡在队列头（nonce 顺序）时，用 noop 让 nonce 往前推进，避免整个队列阻塞。
        transaction.to = transactions_queue.relay_address(); // 写入：to=自己（不会触发外部合约调用）
        transaction.value = TransactionValue::zero(); // 写入：value=0（不发生转账）
        transaction.data = TransactionData::empty(); // 写入：data=空（不调用函数）
        transaction.gas_limit = Some(GasLimit::new(21000_u128)); // 写入：基础转账 gas_limit（noop 走最小化）
        transaction.is_noop = true; // 写入：标记该交易为 noop（后续 DB 更新与日志会用到）
        transaction.speed = TransactionSpeed::FAST; // 写入：选择一个相对保守的速度（目标是“能上链推进 nonce”，而非追求极快）
    }

    /// Replaces the content of an existing transaction with new parameters.
    fn transaction_replace(
        &self,
        current_transaction: &mut Transaction, // 入参：要被替换内容的“原交易”（就地修改：to/data/value/blobs 等）
        replace_with: &RelayTransactionRequest, // 入参：新的交易请求体（来自 API replace endpoint）
    ) {
        // 【07】replace 的语义：只替换“业务意图字段”，nonce 不变（同 nonce 竞争/或 pending 直接修改）
        current_transaction.to = replace_with.to; // 写入：新的 to
        current_transaction.data = replace_with.data.clone(); // 写入：新的 calldata（clone 以避免借用生命周期问题）
        current_transaction.value = replace_with.value; // 写入：新的 value
        current_transaction.is_noop = current_transaction.from == current_transaction.to; // 写入：如果变成给自己转账/调用，标记为 noop（这里是一个粗略判断）

        if let Some(ref blob_strings) = replace_with.blobs {
            // 分支：replace 请求带了 blobs → 把 hex 字符串数组转换成 TransactionBlob 数组
            current_transaction.blobs = Some(
                blob_strings
                    .iter()
                    .map(|blob_hex| TransactionBlob::from_hex(blob_hex)) // 逐个把 hex → TransactionBlob（二进制）
                    .collect::<Result<Vec<_>, _>>()
                    .expect("Failed to convert blob hex strings to TransactionBlob"),
            );
        } else {
            current_transaction.blobs = None; // 分支：replace 请求没带 blobs → 清空 blobs（从 blob tx 退回普通 tx）
        }
        current_transaction.gas_limit = None; // 写入：清空 gas_limit，让后续 send_transaction 重新估算（因为 data/value 变了）
        current_transaction.external_id = replace_with.external_id.clone(); // 写入：同步 external_id（用于业务侧追踪）
    }

    /// Computes gas prices for a transaction based on its type.
    async fn compute_transaction_gas_prices(
        transactions_queue: &TransactionsQueue,
        transaction: &Transaction,
        speed: &TransactionSpeed,
    ) -> Result<(GasPriceResult, Option<BlobGasPriceResult>), SendTransactionGasPriceError> {
        let blob_gas_price = if transaction.is_blob_transaction() {
            Some(transactions_queue.compute_blob_gas_price_for_transaction(speed, &None).await?)
        } else {
            None
        };

        let gas_price = transactions_queue.compute_gas_price_for_transaction(speed, None).await?;

        Ok((gas_price, blob_gas_price))
    }

    /// Creates a typed transaction request for gas estimation or sending.
    fn create_typed_transaction(
        transactions_queue: &TransactionsQueue,
        transaction: &Transaction,
        gas_price: &GasPriceResult,
        blob_gas_price: Option<&BlobGasPriceResult>,
        gas_limit: GasLimit,
    ) -> Result<TypedTransaction, TransactionConversionError> {
        if transaction.is_blob_transaction() {
            Ok(transaction.to_blob_typed_transaction_with_gas_limit(
                Some(gas_price),
                blob_gas_price,
                Some(gas_limit),
            )?)
        } else if transactions_queue.is_legacy_transactions() {
            Ok(transaction
                .to_legacy_typed_transaction_with_gas_limit(Some(gas_price), Some(gas_limit))?)
        } else {
            Ok(transaction
                .to_eip1559_typed_transaction_with_gas_limit(Some(gas_price), Some(gas_limit))?)
        }
    }

    /// Estimates gas limit for a transaction and validates it via simulation.
    async fn estimate_and_validate_gas(
        transactions_queue: &mut TransactionsQueue,
        transaction: &Transaction,
        gas_price: &GasPriceResult,
        blob_gas_price: Option<&BlobGasPriceResult>,
    ) -> Result<GasLimit, AddTransactionError> {
        // Use a reasonable temporary limit for gas estimation
        const TEMP_GAS_LIMIT: u128 = 1_000_000;
        let temp_gas_limit = GasLimit::new(TEMP_GAS_LIMIT);

        let current_onchain_nonce = transactions_queue.get_nonce().await.map_err(|e| {
            AddTransactionError::CouldNotGetCurrentOnChainNonce(transaction.relayer_id, e)
        })?;

        let mut estimation_transaction = transaction.clone();
        estimation_transaction.nonce = current_onchain_nonce;

        let temp_transaction_request = Self::create_typed_transaction(
            transactions_queue,
            &estimation_transaction,
            gas_price,
            blob_gas_price,
            temp_gas_limit,
        )?;

        let estimated_gas_limit = transactions_queue
            .estimate_gas(&temp_transaction_request, transaction.is_noop)
            .await
            .map_err(|e| {
                AddTransactionError::TransactionEstimateGasError(transaction.relayer_id, e)
            })?;

        let relayer_balance = transactions_queue.get_balance().await.map_err(|e| {
            AddTransactionError::TransactionEstimateGasError(transaction.relayer_id, e)
        })?;

        let gas_cost = estimated_gas_limit.into_inner() * gas_price.legacy_gas_price().into_u128();
        let total_required =
            transaction.value.into_inner() + alloy::primitives::U256::from(gas_cost);

        if relayer_balance < total_required {
            error!(
                "Insufficient balance for relayer {}: has {}, needs {}",
                transaction.relayer_id, relayer_balance, total_required
            );
            return Err(AddTransactionError::TransactionEstimateGasError(
                transaction.relayer_id,
                RpcError::Transport(TransportErrorKind::Custom(
                    "Insufficient funds for gas * price + value".to_string().into(),
                )),
            ));
        }

        Ok(estimated_gas_limit)
    }

    /// Adds a new transaction to the specified relayer's queue.
    pub async fn add_transaction(
        &mut self,
        relayer_id: &RelayerId, // 入参：要使用哪个 relayer 的队列（也决定 from 地址、chain_id、签名后端等）
        transaction_to_send: &TransactionToSend, // 入参：API 层标准化后的“用户意图”（to/value/data/speed/blobs/external_id + id）
    ) -> Result<Transaction, AddTransactionError> {
        // 【05.5】入队（这是 API 请求进入“交易系统”的关键拐点）：
        // - 这一步会做“nonce 分配 + gas 估算校验 + 预计算 tx_hash + 写 DB + 塞 PENDING 队列”
        // - 注意：真正的广播不在这里发生，而是在后台 pending worker（见【06】）
        let expires_at = self.expires_at(); // 局部变量：本笔交易的过期时间点（用于超时转 noop，避免队列永久阻塞）

        let queue_arc = self
            .get_transactions_queue(relayer_id)
            .ok_or(AddTransactionError::RelayerNotFound(*relayer_id))?;

        let mut transactions_queue = queue_arc.lock().await; // 局部变量：具体某个 relayer 的 TransactionsQueue（持锁后可读写其内存队列）

        if transactions_queue.is_paused() {
            return Err(AddTransactionError::RelayerIsPaused(*relayer_id));
        }

        // Check if this is a blob transaction and if the wallet manager supports blobs
        if transaction_to_send.blobs.is_some() && !transactions_queue.supports_blobs() {
            return Err(AddTransactionError::UnsupportedTransactionType {
                message: "EIP-4844 blob transactions are not supported by this wallet manager"
                    .to_string(),
            });
        }

        // 【04.5】nonce 对齐 + 分配：
        // - 先读链上 pending nonce（RPC 视角）
        // - 再把本地 NonceManager 向前对齐（只增不减）
        // - 最后从本地取号并自增（进程内原子）
        //
        // ⚠️【03】多实例提醒：这里的 NonceManager 只保证“同进程”并发安全；
        // 如果多实例同时为同一 relayer 分配 nonce，需要分布式租约/锁来保证“单写者”。
        let current_onchain_nonce = transactions_queue // 局部变量：链上 pending nonce（RPC 视角），用于校准本地 nonce
            .get_nonce()
            .await
            .map_err(|e| AddTransactionError::CouldNotGetCurrentOnChainNonce(*relayer_id, e))?;

        transactions_queue // 对齐本地 nonce（只向前不回退）
            .nonce_manager
            .sync_with_onchain_nonce(current_onchain_nonce)
            .await;
        let assigned_nonce = transactions_queue.nonce_manager.get_and_increment().await; // 局部变量：分配给本笔交易使用的 nonce（入队后固定，除非触发 nonce 自愈）

        let mut transaction = Transaction {
            id: transaction_to_send.id, // 字段：交易 id（服务端生成，用于查询/替换/取消/幂等）
            relayer_id: *relayer_id, // 字段：归属哪个 relayer（用于路由到正确的队列与签名器）
            to: transaction_to_send.to, // 字段：目标地址（用户意图）
            from: transactions_queue.relay_address(), // 字段：发送地址（由 relayer 决定）
            value: transaction_to_send.value, // 字段：原生币转账金额（0 表示纯调用）
            data: transaction_to_send.data.clone(), // 字段：调用数据 calldata
            nonce: assigned_nonce, // 字段：链上交易 nonce（同 from 唯一递增序列号）
            gas_limit: None, // 字段：gas limit（后续会估算并填入）
            status: TransactionStatus::PENDING, // 字段：状态机初始状态（已入队待发送）
            blobs: transaction_to_send.blobs.clone(), // 字段：EIP-4844 blob 数据（若为 None 则是普通交易）
            chain_id: transactions_queue.chain_id(), // 字段：链 id（决定签名域与 RPC 路由）
            known_transaction_hash: None, // 字段：交易 hash（入队后会预计算；真正广播后会用 RPC 返回值落库）
            queued_at: Utc::now(), // 字段：入队时间（用于审计/超时策略）
            expires_at, // 字段：过期时间（超过则可能转 noop）
            sent_at: None, // 字段：广播时间（广播成功后写入）
            mined_at: None, // 字段：出块时间（receipt 出现后写入）
            mined_at_block_number: None, // 字段：出块高度（来自 receipt）
            confirmed_at: None, // 字段：确认时间（进入 CONFIRMED 后写入）
            speed: transaction_to_send.speed.clone(), // 字段：速度档位（影响 gas 估算与 bump 策略）
            sent_with_max_priority_fee_per_gas: None, // 字段：上次发送用的 maxPriorityFeePerGas（EIP-1559）
            sent_with_max_fee_per_gas: None, // 字段：上次发送用的 maxFeePerGas（EIP-1559）
            is_noop: false, // 字段：是否 noop（cancel/过期转 noop 时为 true）
            sent_with_gas: None, // 字段：上次发送使用的 gas 参数快照（用于 bump）
            sent_with_blob_gas: None, // 字段：blob gas 参数（EIP-4844）
            external_id: transaction_to_send.external_id.clone(), // 字段：外部业务 id（用于 webhook 关联/幂等）
            cancelled_by_transaction_id: None, // 字段：竞争关系指针 original -> competitor（cancel/replace 用）
        };

        // 【06.1】计算初始 gas（不发送，只为估算/预检查）：
        // - EIP-1559：max_fee/max_priority_fee
        // - Blob tx：额外计算 blob_gas_price
        // 这些值会被用于后续 gas estimation 与“预计算 tx_hash”。
        let (gas_price, blob_gas_price) = Self::compute_transaction_gas_prices(
            &transactions_queue,
            &transaction,
            &transaction_to_send.speed,
        )
        .await?;

        // 【06.2】估 gas + 余额校验（fail-fast）：
        // - 先用“临时高 gas_limit + 链上 nonce”模拟估算
        // - 再检查 relayer 余额能否覆盖 value + gas_cost
        // 失败的话会把交易记录为 FAILED（并落库），避免反复重试。
        let estimated_gas_limit = Self::estimate_and_validate_gas(
            &mut transactions_queue,
            &transaction,
            &gas_price,
            blob_gas_price.as_ref(),
        )
        .await;

        let estimated_gas_limit = match estimated_gas_limit {
            Ok(limit) => limit,
            Err(err) => {
                self.db
                    .transaction_failed_on_send(
                        relayer_id,
                        &transaction,
                        "Failed to send transaction as always failing on gas estimation",
                    )
                    .await
                    .map_err(AddTransactionError::CouldNotSaveTransactionDb)?;

                self.invalidate_transaction_cache(&transaction.id).await;
                return Err(err);
            }
        };

        transaction.gas_limit = Some(estimated_gas_limit);

        // 【06.3】构造 typed transaction（用于“计算 tx_hash”与后续广播）：
        // 这里会根据网络/钱包能力选择 legacy / eip1559 / blob。
        let transaction_request = Self::create_typed_transaction(
            &transactions_queue,
            &transaction,
            &gas_price,
            blob_gas_price.as_ref(),
            estimated_gas_limit,
        )?;

        // 【06.4】预计算 tx_hash（注意：这是“签名后的 hash”，但不代表已广播成功）：
        // - 目的是让 API 在入队后立刻返回一个“将来广播出来应该一致的 hash”
        // - 如果后续发生 gas bump / cancel / replace，这个 hash 可能会变（因为交易内容变了）
        transaction.known_transaction_hash =
            Some(transactions_queue.compute_tx_hash(&transaction_request).await?);

        // 【08.1】持久化（主表 + audit_log 快照）：
        // 这一步完成后，即使服务重启也能从 DB 重建队列（见【02】）。
        self.db
            .save_transaction(relayer_id, &transaction)
            .await
            .map_err(AddTransactionError::CouldNotSaveTransactionDb)?;

        transactions_queue.add_pending_transaction(transaction.clone()).await;
        // Nonce already incremented atomically above - no need for separate increase call
        self.invalidate_transaction_cache(&transaction.id).await;

        if let Some(webhook_manager) = &self.webhook_manager {
            let webhook_manager = webhook_manager.clone(); // 局部变量：把 Arc clone 进异步任务，避免借用 `self`
            let transaction_clone = transaction.clone(); // 局部变量：把 transaction 复制一份进 task（避免生命周期/并发修改问题）
            tokio::spawn(async move {
                let webhook_manager = webhook_manager.lock().await; // 局部变量：获取 webhook manager 的互斥锁（串行化回调）
                webhook_manager.on_transaction_queued(&transaction_clone).await; // 回调：通知“已入队”
            });
        }

        Ok(transaction)
    }

    /// Cancels an existing transaction.
    pub async fn cancel_transaction(
        &mut self,
        transaction: &Transaction, // 入参：要取消的“原交易”（来自 DB/缓存；可能处于 PENDING 或 INMEMPOOL 等状态）
    ) -> Result<CancelTransactionResult, CancelTransactionError> {
        // 【07】Cancel 的本质：发一笔“同 nonce + 更高 gas + noop(给自己转0)”的交易，让矿工打包它，从而把 original 挤掉。
        // - 对 PENDING：还没广播，直接从队列移除并标记 CANCELLED（无需链上竞争）
        // - 对 INMEMPOOL：已经广播，必须走“同 nonce 竞争”，不能提前把 original 标记 CANCELLED（winner 未知）
        if let Some(queue_arc) = self.get_transactions_queue(&transaction.relayer_id) {
            // 局部变量：该 relayer 的队列句柄（Arc 允许被多个 task/线程共享；Mutex 保证同一时刻只有一个逻辑在改队列）
            let mut transactions_queue = queue_arc.lock().await; // 局部变量：持有队列锁后的可变引用（本函数期间对队列的读写都在锁内）
            if transactions_queue.is_paused() {
                return Err(CancelTransactionError::RelayerIsPaused(transaction.relayer_id));
            }

            if let Some(mut result) =
                transactions_queue.get_editable_transaction_by_id(&transaction.id).await
            {
                // 局部变量：result = (transaction + 它在哪个可编辑区域：Pending/Inmempool)
                // - Pending：队列里还没广播的实体
                // - Inmempool：队列里已广播、在 mempool 里等待出块的实体（可能有 competitor）
                let _guard = enter_critical_operation().ok_or_else(|| {
                    info!(
                        "cancel_transaction: refusing to start during shutdown for transaction {}",
                        transaction.id
                    );
                    CancelTransactionError::RelayerIsPaused(transaction.relayer_id)
                })?;

                match result.type_name {
                    EditableTransactionType::Pending => {
                        info!("cancel_transaction: removing pending transaction from queue and marking as cancelled");

                        result.transaction.status = TransactionStatus::CANCELLED;
                        transactions_queue.remove_pending_transaction_by_id(&transaction.id).await;

                        self.db
                            .transaction_update(&result.transaction)
                            .await
                            .map_err(CancelTransactionError::CouldNotUpdateTransactionDb)?;

                        self.invalidate_transaction_cache(&transaction.id).await;

                        if let Some(webhook_manager) = &self.webhook_manager {
                            let webhook_manager = webhook_manager.clone();
                            let original_transaction = result.transaction.clone();
                            tokio::spawn(async move {
                                let webhook_manager = webhook_manager.lock().await;
                                webhook_manager
                                    .on_transaction_cancelled(&original_transaction)
                                    .await;
                            });
                        }

                        Ok(CancelTransactionResult { success: true, cancel_transaction_id: None })
                    }
                    EditableTransactionType::Inmempool => {
                        // 【07.3】INMEMPOOL cancel：生成 competitor 并立刻广播（因为要尽快参与 mempool 竞争）
                        let cancel_transaction_id = TransactionId::new(); // 局部变量：新 cancel competitor 的交易 id
                        let expires_at = self.expires_at(); // 局部变量：competitor 的 expires_at（避免长期占用队列）

                        let original_gas_limit = result.transaction.gas_limit.ok_or_else(|| {
                            // 局部变量：original 的 gas_limit（cancel 交易直接用它做基准，否则无法估算 cancel 需要的 gas）
                            CancelTransactionError::SendTransactionError(
                                TransactionQueueSendTransactionError::GasCalculationError,
                            )
                        })?;
                        let bumped_gas_limit = GasLimit::new(
                            // 局部变量：cancel 交易的 gas_limit（= original + 20% buffer）
                            original_gas_limit.into_inner() + (original_gas_limit.into_inner() / 5),
                        );

                        let mut cancel_transaction = Transaction {
                            id: cancel_transaction_id, // 字段：新 competitor 的 transaction id（服务端生成，用于 DB 主键/查询）
                            relayer_id: transaction.relayer_id, // 字段：归属 relayer（与 original 相同）

                            // 字段：cancel 的“noop”语义 —— 给自己转 0、data 为空，确保即使上链也不产生业务副作用
                            to: transactions_queue.relay_address(), // 字段：to=自己（noop）
                            from: transactions_queue.relay_address(), // 字段：from=自己（relayer 地址）
                            value: TransactionValue::zero(), // 字段：value=0（noop）
                            data: TransactionData::empty(), // 字段：data=空（noop）

                            // 字段：关键点 —— cancel 必须与 original 使用相同 nonce，才能在 mempool 里形成“替换同 nonce”的竞争
                            nonce: result.transaction.nonce,

                            // 字段：cancel 直接复用 original 的 gas_limit（并 +20% buffer），避免估 gas 时因为 nonce 竞争导致不稳定
                            gas_limit: Some(bumped_gas_limit),

                            status: TransactionStatus::PENDING, // 字段：内存状态先当作 PENDING（即将调用 send_transaction 广播）
                            blobs: None, // 字段：cancel 不发送 blob（简单 noop 交易）
                            chain_id: transactions_queue.chain_id(), // 字段：链 id（与 relayer 所在链一致）
                            known_transaction_hash: None, // 字段：广播前未知 tx_hash（广播成功后会填）

                            queued_at: Utc::now(), // 字段：入队时间（用于审计/统计）
                            expires_at, // 字段：过期时间（避免 cancel competitor 长期阻塞队列）
                            sent_at: None, // 字段：广播时间（成功后填）
                            mined_at: None, // 字段：receipt 出现时间（move_inmempool_to_mining 时填）
                            mined_at_block_number: None, // 字段：出块高度（从 receipt 提取后填）
                            confirmed_at: None, // 字段：进入 CONFIRMED 时填

                            speed: TransactionSpeed::SUPER, // 字段：cancel 需要更快更贵，默认 SUPER
                            sent_with_max_priority_fee_per_gas: None, // 字段：冗余快照（发送成功后由 db.transaction_sent 写入）
                            sent_with_max_fee_per_gas: None, // 字段：冗余快照（发送成功后由 db.transaction_sent 写入）

                            is_noop: true, // 字段：标识这是一笔 noop（便于下游逻辑做 buffer/估 gas 策略）
                            sent_with_gas: None, // 字段：本次发送使用的 gas 参数快照（发送前为空，发送后填）
                            sent_with_blob_gas: None, // 字段：blob gas 快照（cancel 不需要）

                            external_id: Some(format!("cancel_{}", transaction.id)), // 字段：外部幂等/追踪 id（以 original id 作为关联）
                            cancelled_by_transaction_id: None, // 字段：cancel competitor 自己不会再被“另一个交易取消”
                        };

                        info!("cancel_transaction: creating higher gas cancel transaction for inmempool tx with same nonce {:?}", cancel_transaction.nonce);

                        // For cancel transactions, we need to bump the original transaction's gas prices
                        // rather than using a fixed speed, since we're competing with the same nonce
                        let original_gas =
                            result.transaction.sent_with_gas.as_ref().ok_or_else(|| {
                                // 局部变量：original 上次发送的 gas（cancel 必须在其基础上 bump 才能被矿工接受为替换）
                                CancelTransactionError::SendTransactionError(
                                    TransactionQueueSendTransactionError::GasCalculationError,
                                )
                            })?;

                        // Bump original gas prices by 20% to ensure replacement
                        let bumped_max_fee = original_gas.max_fee + (original_gas.max_fee / 5); // 局部变量：max_fee + 20%
                        let bumped_max_priority_fee =
                            original_gas.max_priority_fee + (original_gas.max_priority_fee / 5);

                        let gas_price = GasPriceResult {
                            max_fee: bumped_max_fee,
                            max_priority_fee: bumped_max_priority_fee,
                            min_wait_time_estimate: None,
                            max_wait_time_estimate: None,
                        };

                        // Blob gas price is not needed for cancel transactions (they're simple transfers)
                        let blob_gas_price = None;
                        // Apply gas prices to cancel transaction
                        cancel_transaction.sent_with_gas = Some(gas_price); // 本次 cancel competitor 发送使用的 gas 参数快照
                        cancel_transaction.sent_with_blob_gas = blob_gas_price;

                        let transaction_sent = match transactions_queue
                            .send_transaction(&mut self.db, &mut cancel_transaction)
                            .await
                        {
                            Ok(tx_sent) => tx_sent,
                            Err(TransactionQueueSendTransactionError::TransactionSendError(
                                error,
                            )) => {
                                let error_msg = error.to_string().to_lowercase(); // 局部变量：把 RPC/Provider 错误转成便于 contains 判断的文本
                                if error_msg.contains("nonce too low")
                                    || error_msg.contains("nonce is too low")
                                    || error_msg.contains("invalid nonce")
                                    || error_msg.contains("nonce has already been used")
                                    || error_msg.contains("already known")
                                {
                                    warn!("cancel_transaction: nonce synchronization issue detected for relayer {}: {}", transaction.relayer_id, error);

                                    if let Err(sync_error) = self
                                        .recover_nonce_synchronization(
                                            &transaction.relayer_id,
                                            &mut transactions_queue,
                                        )
                                        .await
                                    {
                                        error!("Failed to recover nonce synchronization for relayer {}: {}", transaction.relayer_id, sync_error);
                                        return Err(CancelTransactionError::SendTransactionError(
                                            TransactionQueueSendTransactionError::TransactionSendError(error)
                                        ));
                                    }

                                    info!("Nonce synchronization recovered for relayer {}, cancel transaction will be retried", transaction.relayer_id);
                                    return Err(
                                        CancelTransactionError::NonceSynchronizationRecovered,
                                    );
                                }
                                return Err(CancelTransactionError::SendTransactionError(
                                    TransactionQueueSendTransactionError::TransactionSendError(
                                        error,
                                    ),
                                ));
                            }
                            Err(e) => return Err(CancelTransactionError::SendTransactionError(e)),
                        };

                        // 【07.4】关键：不要提前把 original 标记 CANCELLED。
                        // 因为 original 和 competitor 会在链上竞争，同 nonce 最终只有一笔会出 receipt。
                        // winner/loser 的最终结算发生在 `TransactionsQueue::move_inmempool_to_mining()`。
                        // We have a race condition: both transactions will compete with same nonce
                        // The monitoring logic will determine which one wins and update statuses accordingly

                        cancel_transaction.status = TransactionStatus::INMEMPOOL; // 广播成功后 competitor 进入 INMEMPOOL
                        cancel_transaction.known_transaction_hash = Some(transaction_sent.hash);
                        cancel_transaction.sent_at = Some(Utc::now());

                        self.db
                            .save_transaction(&transaction.relayer_id, &cancel_transaction)
                            .await
                            .map_err(CancelTransactionError::CouldNotUpdateTransactionDb)?;

                        transactions_queue
                            .add_competitor_to_inmempool_transaction(
                                &transaction.id,
                                cancel_transaction.clone(),
                                CompetitionType::Cancel,
                            )
                            .await
                            .map_err(CancelTransactionError::SendTransactionError)?;

                        // Now we can safely set the foreign key reference and update the original transaction
                        // For now, we track that a cancellation is pending by setting the cancelled_by_transaction_id
                        // but keep the original status as INMEMPOOL since it's still competing
                        result.transaction.cancelled_by_transaction_id =
                            Some(cancel_transaction_id);

                        self.db
                            .transaction_update(&result.transaction)
                            .await
                            .map_err(CancelTransactionError::CouldNotUpdateTransactionDb)?;

                        self.invalidate_transaction_cache(&transaction.id).await;

                        info!("cancel_transaction: sent cancel tx {} with hash {} and nonce {:?} to replace original tx {}", 
                              cancel_transaction_id, transaction_sent.hash, cancel_transaction.nonce, transaction.id);

                        if let Some(webhook_manager) = &self.webhook_manager {
                            let webhook_manager = webhook_manager.clone();
                            let original_transaction = result.transaction.clone();
                            let cancel_transaction_clone = cancel_transaction.clone();
                            tokio::spawn(async move {
                                let webhook_manager = webhook_manager.lock().await;
                                webhook_manager
                                    .on_transaction_cancelled(&original_transaction)
                                    .await;
                                webhook_manager
                                    .on_transaction_sent(&cancel_transaction_clone)
                                    .await;
                            });
                        }

                        Ok(CancelTransactionResult::success(cancel_transaction_id))
                    }
                }
            } else if transactions_queue.is_transaction_mined(&transaction.id).await {
                info!(
                    "cancel_transaction: transaction {} is already mined, cannot cancel",
                    transaction.id
                );
                Ok(CancelTransactionResult::failed())
            } else {
                info!("cancel_transaction: transaction {} not found in any queue", transaction.id);
                Ok(CancelTransactionResult::failed())
            }
        } else {
            Err(CancelTransactionError::RelayerNotFound(transaction.relayer_id))
        }
    }

    /// Replaces an existing transaction with new parameters.
    pub async fn replace_transaction(
        &mut self,
        transaction: &Transaction, // 入参：要替换的原交易（来自 DB/缓存）
        replace_with: &RelayTransactionRequest, // 入参：新的交易请求体（to/value/data/speed/blobs/external_id）
    ) -> Result<ReplaceTransactionResult, ReplaceTransactionError> {
        // 【07】Replace 的本质：发一笔“同 nonce + 更高 gas + 新 calldata/value”的交易，替换 original。
        // - 对 PENDING：还没广播，直接改队列里的交易内容（并更新 DB）
        // - 对 INMEMPOOL：必须生成 competitor 并广播，进入链上竞争（winner 未知）
        if let Some(queue_arc) = self.get_transactions_queue(&transaction.relayer_id) {
            let mut transactions_queue = queue_arc.lock().await;

            if transactions_queue.is_paused() {
                return Err(ReplaceTransactionError::RelayerIsPaused(transaction.relayer_id));
            }

            if let Some(mut result) =
                transactions_queue.get_editable_transaction_by_id(&transaction.id).await
            {
                let _guard = enter_critical_operation().ok_or_else(|| {
                    info!(
                        "replace_transaction: refusing to start during shutdown for transaction {}",
                        transaction.id
                    );
                    ReplaceTransactionError::RelayerIsPaused(transaction.relayer_id)
                })?;

                match result.type_name {
                    EditableTransactionType::Pending => {
                        let original_transaction = result.transaction.clone(); // 局部变量：替换前快照（用于 webhook 对比 old vs new）
                        self.transaction_replace(&mut result.transaction, replace_with);
                        self.invalidate_transaction_cache(&transaction.id).await;

                        if let Some(webhook_manager) = &self.webhook_manager {
                            let webhook_manager = webhook_manager.clone();
                            let new_transaction = result.transaction.clone();
                            let original_transaction_clone = original_transaction.clone();
                            tokio::spawn(async move {
                                let webhook_manager = webhook_manager.lock().await;
                                webhook_manager
                                    .on_transaction_replaced(
                                        &new_transaction,
                                        &original_transaction_clone,
                                    )
                                    .await;
                            });
                        }

                        Ok(ReplaceTransactionResult {
                            success: true,
                            replace_transaction_id: Some(result.transaction.id),
                            replace_transaction_hash: result.transaction.known_transaction_hash,
                        })
                    }
                    EditableTransactionType::Inmempool => {
                        let replace_transaction_id = TransactionId::new(); // 局部变量：新 replace competitor 的交易 id
                        let expires_at = self.expires_at(); // 局部变量：competitor 的 expires_at

                        let mut replace_transaction = Transaction {
                            id: replace_transaction_id, // 字段：新 competitor 的 transaction id（服务端生成）
                            relayer_id: transaction.relayer_id, // 字段：归属 relayer（与 original 相同）

                            // 字段：replace 的业务语义 —— 使用“新请求体”的 to/value/data
                            to: replace_with.to, // 字段：替换后的目标地址
                            from: transactions_queue.relay_address(), // 字段：from=relayer 地址（真实签名者）
                            value: replace_with.value, // 字段：替换后的 value
                            data: replace_with.data.clone(), // 字段：替换后的 calldata

                            // 字段：关键点 —— replace 必须与 original 使用相同 nonce，才能在 mempool 里替换同 nonce
                            nonce: result.transaction.nonce,

                            // 字段：gas_limit 稍后会被设置成 original_gas_limit + buffer（见下方），避免估 gas 受 nonce 竞争影响
                            gas_limit: None,

                            status: TransactionStatus::PENDING, // 字段：内存状态先当作 PENDING（即将广播）

                            // 字段：blob 数据（可选）：
                            // - 如果 replace_with.blobs 有值，说明要发 EIP-4844 blob tx
                            // - 这里把 hex 字符串解析成内部 `TransactionBlob`
                            blobs: replace_with
                                .blobs
                                .as_ref()
                                .map(|blobs| {
                                    blobs
                                        .iter()
                                        .map(|blob_hex| TransactionBlob::from_hex(blob_hex))
                                        .collect::<Result<Vec<_>, _>>()
                                })
                                .transpose()
                                .map_err(|e| {
                                    ReplaceTransactionError::SendTransactionError(
                                        TransactionQueueSendTransactionError::TransactionConversionError(
                                            format!("Failed to convert blob hex to TransactionBlob: {}", e),
                                        ),
                                    )
                                })?,

                            chain_id: transactions_queue.chain_id(), // 字段：链 id（与 relayer 所在链一致）
                            known_transaction_hash: None, // 字段：广播前未知 tx_hash（广播成功后填）
                            queued_at: Utc::now(), // 字段：入队时间
                            expires_at, // 字段：过期时间（避免 replace competitor 长期阻塞队列）
                            sent_at: None, // 字段：广播时间（成功后填）
                            mined_at: None, // 字段：receipt 出现时间（成功出块后填）
                            mined_at_block_number: None, // 字段：出块高度（从 receipt 提取后填）
                            confirmed_at: None, // 字段：进入 CONFIRMED 时填

                            speed: TransactionSpeed::SUPER, // 字段：replace 默认 SUPER（需要更快更贵以替换 original）
                            sent_with_max_priority_fee_per_gas: None, // 字段：冗余快照（发送成功后写入）
                            sent_with_max_fee_per_gas: None, // 字段：冗余快照（发送成功后写入）

                            is_noop: false, // 字段：replace 通常不是 noop（有真实业务调用）
                            sent_with_gas: None, // 字段：本次发送使用的 gas 参数快照（发送后填）
                            sent_with_blob_gas: None, // 字段：blob gas 快照（仅 blob tx 发送后填）

                            external_id: replace_with // 字段：外部幂等/追踪 id（若请求没给，则生成 replace_{original_id}）
                                .external_id
                                .clone()
                                .or_else(|| Some(format!("replace_{}", transaction.id))),
                            cancelled_by_transaction_id: None, // 字段：replace competitor 自己不会再被“另一个交易取消”
                        };

                        info!("replace_transaction: creating competitive replace transaction for inmempool tx with same nonce {:?}", replace_transaction.nonce);

                        // For replace transactions, we need to bump the original transaction's gas prices and gas limit
                        // rather than using a fixed speed or estimating, since we're competing with the same nonce
                        let original_gas =
                            result.transaction.sent_with_gas.as_ref().ok_or_else(|| {
                                // 局部变量：original 上次发送 gas（replace 必须在其基础上 bump 才能形成替换）
                                ReplaceTransactionError::SendTransactionError(
                                    TransactionQueueSendTransactionError::GasCalculationError,
                                )
                            })?;

                        // Use original gas limit + 20% to avoid "nonce too low" errors during gas estimation
                        let original_gas_limit = result.transaction.gas_limit.ok_or_else(|| {
                            // 局部变量：original 的 gas_limit（用它作为 competitor gas_limit 的基准，避免估算时被 nonce 同步影响）
                            ReplaceTransactionError::SendTransactionError(
                                TransactionQueueSendTransactionError::GasCalculationError,
                            )
                        })?;
                        let bumped_gas_limit = GasLimit::new(
                            // 局部变量：replace competitor 的 gas_limit（= original + 20% buffer）
                            original_gas_limit.into_inner() + (original_gas_limit.into_inner() / 5),
                        );
                        replace_transaction.gas_limit = Some(bumped_gas_limit);

                        // Bump original gas prices by 20% to ensure replacement
                        let bumped_max_fee = original_gas.max_fee + (original_gas.max_fee / 5); // 局部变量：max_fee + 20%
                        let bumped_max_priority_fee =
                            original_gas.max_priority_fee + (original_gas.max_priority_fee / 5);

                        let gas_price = GasPriceResult {
                            max_fee: bumped_max_fee,
                            max_priority_fee: bumped_max_priority_fee,
                            min_wait_time_estimate: None,
                            max_wait_time_estimate: None,
                        };

                        let blob_gas_price = if replace_transaction.is_blob_transaction() {
                            Some(
                                transactions_queue
                                    .compute_blob_gas_price_for_transaction(
                                        &TransactionSpeed::SUPER,
                                        &None,
                                    )
                                    .await
                                    .map_err(|e| {
                                        ReplaceTransactionError::SendTransactionError(e.into())
                                    })?,
                            )
                        } else {
                            None
                        };

                        // Apply gas prices to replace transaction
                        replace_transaction.sent_with_gas = Some(gas_price); // 本次 replace competitor 发送使用的 gas 参数快照
                        replace_transaction.sent_with_blob_gas = blob_gas_price;

                        let transaction_sent = match transactions_queue
                            .send_transaction(&mut self.db, &mut replace_transaction)
                            .await
                        {
                            Ok(tx_sent) => tx_sent,
                            Err(TransactionQueueSendTransactionError::TransactionSendError(
                                error,
                            )) => {
                                let error_msg = error.to_string().to_lowercase(); // 局部变量：把 RPC/Provider 错误转成便于 contains 判断的文本
                                if error_msg.contains("nonce too low")
                                    || error_msg.contains("nonce is too low")
                                    || error_msg.contains("invalid nonce")
                                    || error_msg.contains("nonce has already been used")
                                    || error_msg.contains("already known")
                                {
                                    warn!("replace_transaction: nonce synchronization issue detected for relayer {}: {}", transaction.relayer_id, error);

                                    if let Err(sync_error) = self
                                        .recover_nonce_synchronization(
                                            &transaction.relayer_id,
                                            &mut transactions_queue,
                                        )
                                        .await
                                    {
                                        error!("Failed to recover nonce synchronization for relayer {}: {}", transaction.relayer_id, sync_error);
                                        return Err(ReplaceTransactionError::SendTransactionError(
                                            TransactionQueueSendTransactionError::TransactionSendError(error)
                                        ));
                                    }

                                    info!("Nonce synchronization recovered for relayer {}, replacement transaction will be retried", transaction.relayer_id);
                                    return Err(
                                        ReplaceTransactionError::NonceSynchronizationRecovered,
                                    );
                                }
                                return Err(ReplaceTransactionError::SendTransactionError(
                                    TransactionQueueSendTransactionError::TransactionSendError(
                                        error,
                                    ),
                                ));
                            }
                            Err(e) => return Err(ReplaceTransactionError::SendTransactionError(e)),
                        };

                        replace_transaction.status = TransactionStatus::INMEMPOOL; // 广播成功后 competitor 进入 INMEMPOOL
                        replace_transaction.known_transaction_hash = Some(transaction_sent.hash);
                        replace_transaction.sent_at = Some(Utc::now());

                        // 【07.4】先落库再入队：
                        // - 如果 save_transaction 失败，我们宁可“不把 competitor 放进内存队列”，避免出现“内存里在竞争，但 DB 里找不到 competitor”的断裂。
                        self.db
                            .save_transaction(&transaction.relayer_id, &replace_transaction)
                            .await
                            .map_err(ReplaceTransactionError::CouldNotUpdateTransactionInDb)?;

                        transactions_queue
                            .add_competitor_to_inmempool_transaction(
                                &transaction.id,
                                replace_transaction.clone(),
                                CompetitionType::Replace,
                            )
                            .await
                            .map_err(ReplaceTransactionError::SendTransactionError)?;

                        result.transaction.cancelled_by_transaction_id =
                            Some(replace_transaction_id);
                        self.db
                            .transaction_update(&result.transaction)
                            .await
                            .map_err(ReplaceTransactionError::CouldNotUpdateTransactionInDb)?;

                        self.invalidate_transaction_cache(&transaction.id).await;

                        info!("replace_transaction: added competitive replace tx {} with hash {} and nonce {:?} to replace original tx {}", 
                              replace_transaction_id, transaction_sent.hash, replace_transaction.nonce, transaction.id);

                        if let Some(webhook_manager) = &self.webhook_manager {
                            let webhook_manager = webhook_manager.clone();
                            let original_transaction = result.transaction.clone();
                            let replace_transaction_clone = replace_transaction.clone();
                            tokio::spawn(async move {
                                let webhook_manager = webhook_manager.lock().await;
                                webhook_manager
                                    .on_transaction_replaced(
                                        &replace_transaction_clone,
                                        &original_transaction,
                                    )
                                    .await;
                                webhook_manager
                                    .on_transaction_sent(&replace_transaction_clone)
                                    .await;
                            });
                        }

                        Ok(ReplaceTransactionResult::success(
                            replace_transaction_id,
                            transaction_sent.hash,
                        ))
                    }
                }
            } else {
                Ok(ReplaceTransactionResult::failed())
            }
        } else {
            Err(ReplaceTransactionError::TransactionNotFound(transaction.id))
        }
    }

    async fn recover_nonce_synchronization(
        &mut self,
        relayer_id: &RelayerId, // 入参：发生 nonce 错误的 relayer id（用于日志与定位具体队列）
        transactions_queue: &mut TransactionsQueue, // 入参：该 relayer 的队列（提供 get_nonce + nonce_manager 同步能力）
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // 【04.6】nonce 自愈（发生在“发送/替换/取消”遇到 nonce 相关 RPC 错误时）：
        // - 典型错误文本：nonce too low / invalid nonce / nonce has already been used / already known
        // - 可能原因：
        //   - 服务重启导致本地 nonce 落后
        //   - RPC 视角变化（pending nonce 变动）
        //   - 多实例/外部系统也在用同一个 relayer 地址发交易（【03】）
        // - 恢复策略：读链上 pending nonce → 如果链上更大就把本地 NonceManager 向前对齐
        info!("Attempting nonce recovery for relayer {}", relayer_id);

        let current_onchain_nonce = transactions_queue
            .get_nonce()
            .await
            .map_err(|e| format!("Failed to get on-chain nonce: {}", e))?;

        let current_internal_nonce = transactions_queue.nonce_manager.get_current_nonce().await;

        warn!(
            "Nonce synchronization issue detected for relayer {}: on-chain nonce is {}, internal nonce is {}",
            relayer_id, current_onchain_nonce.into_inner(), current_internal_nonce.into_inner()
        );

        // 只“向前对齐”，绝不回退（回退会造成 nonce 重复，引发更大混乱）
        transactions_queue.nonce_manager.sync_with_onchain_nonce(current_onchain_nonce).await;

        let updated_nonce = transactions_queue.nonce_manager.get_current_nonce().await;
        info!(
            "Nonce recovery completed for relayer {}: updated internal nonce to {}",
            relayer_id,
            updated_nonce.into_inner()
        );

        Ok(())
    }

    pub async fn process_single_pending(
        &mut self,
        relayer_id: &RelayerId, // 入参：要推进哪个 relayer 的 pending 队列（每个 relayer 独立顺序与 nonce）
    ) -> Result<ProcessResult<ProcessPendingStatus>, ProcessPendingTransactionError> {
        // 【06】PENDING worker：真正“广播”的地方
        // - 从 pending 队列取队头
        // -（可选）超时则转成 noop（【08】expire 策略）
        // - 调用 `TransactionsQueue::send_transaction()`：构造/估gas/签名/广播
        // - 成功后把交易移动到 INMEMPOOL，并写 DB
        //
        // ⚠️ 单实例下，pending 队列天然按 nonce 顺序；多实例下需要 claim/lease 保证同一笔任务不会被重复处理（【03】）
        if let Some(queue_arc) = self.get_transactions_queue(relayer_id) { // 局部变量：该 relayer 的队列句柄（Arc<Mutex<...>>）
            let mut transactions_queue = queue_arc.lock().await; // 局部变量：拿到队列锁后才能安全读写队头/状态

            if transactions_queue.is_paused() {
                return Ok(ProcessResult::<ProcessPendingStatus>::other(
                    ProcessPendingStatus::RelayerPaused,
                    Some(&30000), // relayer paused we will wait 30 seconds to get new stuff
                ));
            }

            let relayer_address = transactions_queue.relay_address(); // 局部变量：from 地址（用于日志/错误上下文）

            if let Some(mut transaction) = transactions_queue.get_next_pending_transaction().await {
                // 局部变量：pending 队列队头交易（按 nonce 顺序），本次 worker 只处理这一笔
                let _guard = enter_critical_operation().ok_or_else(|| {
                    info!(
                        "process_single_pending: refusing to start during shutdown for relayer {}",
                        relayer_id
                    );
                    ProcessPendingTransactionError::RelayerTransactionsQueueNotFound(*relayer_id)
                })?;
                if self.has_expired(&transaction) {
                    // 【08.2】过期策略：把交易转成 noop（给自己转 0），避免“无限等待”造成队列阻塞。
                    self.transaction_to_noop(&mut transactions_queue, &mut transaction);
                }

                match transactions_queue.send_transaction(&mut self.db, &mut transaction).await {
                    Ok(transaction_sent) => {
                        // 【06.6】【08】广播成功：推进状态机 PENDING → INMEMPOOL
                        // - 更新内存队列（move_pending_to_inmempool）
                        // - 更新 DB（在 `TransactionsQueue::send_transaction` 内部会写 `transaction_sent`）
                        transactions_queue.move_pending_to_inmempool(&transaction_sent).await
                            .map_err(|e| ProcessPendingTransactionError::MovePendingTransactionToInmempoolError(*relayer_id, relayer_address, e))?;

                        self.invalidate_transaction_cache(&transaction.id).await;

                        if let Some(webhook_manager) = &self.webhook_manager {
                            let webhook_manager = webhook_manager.clone(); // 局部变量：Arc clone 进 task
                            let sent_transaction = Transaction {
                                // 局部变量：构造一个“已发送视图”的 transaction（用于 webhook payload）
                                status: TransactionStatus::INMEMPOOL,
                                known_transaction_hash: Some(transaction_sent.hash),
                                sent_at: Some(Utc::now()),
                                ..transaction
                            };
                            tokio::spawn(async move {
                                let webhook_manager = webhook_manager.lock().await; // 串行化 webhook 调用
                                webhook_manager.on_transaction_sent(&sent_transaction).await; // 回调：通知“已广播（进入 mempool）”
                            });
                        }
                    }
                    Err(e) => {
                        return match e {
                            TransactionQueueSendTransactionError::GasPriceTooHigh => {
                                // 【06】gas 过高：不发送，按 block 间隔稍后再试（避免高峰期把成本打爆）
                                Ok(ProcessResult::<ProcessPendingStatus>::other(
                                    ProcessPendingStatus::GasPriceTooHigh,
                                    self.relayer_block_times_ms.get(relayer_id), // gas to high check back on the next block - do not do the / 10 part
                                ))
                            }
                            TransactionQueueSendTransactionError::GasCalculationError => {
                                Err(ProcessPendingTransactionError::GasCalculationError(
                                    *relayer_id,
                                    relayer_address,
                                    transaction.clone(),
                                ))
                            }
                            TransactionQueueSendTransactionError::TransactionEstimateGasError(
                                error,
                            ) => {
                                self.db
                                    .update_transaction_failed(&transaction.id, &error.to_string())
                                    .await
                                    .map_err(|e| {
                                        ProcessPendingTransactionError::DbError(
                                            *relayer_id,
                                            relayer_address,
                                            e,
                                        )
                                    })?;

                                transactions_queue.move_next_pending_to_failed().await;

                                self.invalidate_transaction_cache(&transaction.id).await;

                                Err(ProcessPendingTransactionError::TransactionEstimateGasError(
                                    *relayer_id,
                                    relayer_address,
                                    error,
                                ))
                            }
                            TransactionQueueSendTransactionError::TransactionSendError(error) => {
                                // Check if this is an insufficient funds error - auto-fail these
                                let error_msg = error.to_string().to_lowercase();
                                if error_msg.contains("insufficient funds")
                                    || error_msg.contains("balance")
                                    || error_msg.contains("overshot")
                                {
                                    // 【08】余额不足：属于不可恢复错误，直接标记 FAILED，避免无限重试
                                    info!("process_single_pending: transaction {} failed due to insufficient funds moved to failed", transaction.id);
                                    self.db
                                        .update_transaction_failed(
                                            &transaction.id,
                                            &error.to_string(),
                                        )
                                        .await
                                        .map_err(|e| {
                                            ProcessPendingTransactionError::DbError(
                                                *relayer_id,
                                                relayer_address,
                                                e,
                                            )
                                        })?;

                                    transactions_queue.move_next_pending_to_failed().await;

                                    self.invalidate_transaction_cache(&transaction.id).await;

                                    Err(ProcessPendingTransactionError::SendTransactionError(
                                        *relayer_id,
                                        relayer_address,
                                        TransactionQueueSendTransactionError::TransactionSendError(
                                            error,
                                        ),
                                    ))
                                } else if error_msg.contains("nonce too low")
                                    || error_msg.contains("nonce is too low")
                                    || error_msg.contains("invalid nonce")
                                    || error_msg.contains("nonce has already been used")
                                    || error_msg.contains("already known")
                                {
                                    // 【04】nonce 同步问题：尝试自愈，并把队头交易的 nonce 改成新的值后重试
                                    warn!("process_single_pending: nonce synchronization issue detected for relayer {}: {}", relayer_id, error);

                                    if let Err(sync_error) = self
                                        .recover_nonce_synchronization(
                                            relayer_id,
                                            &mut transactions_queue,
                                        )
                                        .await
                                    {
                                        error!("Failed to recover nonce synchronization for relayer {}: {}", relayer_id, sync_error);
                                        return Err(ProcessPendingTransactionError::SendTransactionError(
                                            *relayer_id,
                                            relayer_address,
                                            TransactionQueueSendTransactionError::TransactionSendError(error),
                                        ));
                                    }

                                    // 【04.7】重新分配 nonce：注意这里是“就地修改队头交易的 nonce”
                                    // - 内存：`update_pending_transaction_nonce`
                                    // - DB：`transaction_update_nonce`
                                    let new_nonce =
                                        transactions_queue.nonce_manager.get_and_increment().await;
                                    transaction.nonce = new_nonce;

                                    transactions_queue
                                        .update_pending_transaction_nonce(
                                            &transaction.id,
                                            new_nonce,
                                        )
                                        .await;

                                    if let Err(db_error) = self
                                        .db
                                        .transaction_update_nonce(&transaction.id, &new_nonce)
                                        .await
                                    {
                                        error!("Failed to persist nonce update to database for transaction {}: {}", transaction.id, db_error);
                                    }

                                    info!("Nonce synchronization recovered for relayer {}, updated pending transaction nonce to {} in queue and database", relayer_id, new_nonce.into_inner());

                                    Ok(ProcessResult::<ProcessPendingStatus>::other(
                                        ProcessPendingStatus::NonceSynchronized,
                                        Some(&100),
                                    ))
                                } else {
                                    // For other send errors (RPC down, etc), keep as temp issue
                                    Err(ProcessPendingTransactionError::SendTransactionError(
                                        *relayer_id,
                                        relayer_address,
                                        TransactionQueueSendTransactionError::TransactionSendError(
                                            error,
                                        ),
                                    ))
                                }
                            }
                            TransactionQueueSendTransactionError::CouldNotUpdateTransactionDb(
                                error,
                            ) => {
                                // just keep the transaction in pending state as could be a bad
                                // db connection or temp
                                // outage
                                Err(ProcessPendingTransactionError::SendTransactionError(
                                    *relayer_id,
                                    relayer_address,
                                    TransactionQueueSendTransactionError::CouldNotUpdateTransactionDb(error),
                                ))
                            }
                            TransactionQueueSendTransactionError::SendTransactionGasPriceError(
                                error,
                            ) => {
                                // should never happen if it does something internal is wrong,
                                // and we don't want to
                                // continue processing the queue
                                // it can stay in a loop forever, so we don't fail pending
                                // transactions
                                Err(ProcessPendingTransactionError::SendTransactionError(
                                    *relayer_id,
                                    relayer_address,
                                    TransactionQueueSendTransactionError::SendTransactionGasPriceError(error),
                                ))
                            }
                            TransactionQueueSendTransactionError::TransactionConversionError(
                                error,
                            ) => {
                                self.db
                                    .update_transaction_failed(&transaction.id, &error)
                                    .await
                                    .map_err(|e| {
                                        ProcessPendingTransactionError::DbError(
                                            *relayer_id,
                                            relayer_address,
                                            e,
                                        )
                                    })?;

                                transactions_queue.move_next_pending_to_failed().await;

                                self.invalidate_transaction_cache(&transaction.id).await;

                                Err(ProcessPendingTransactionError::TransactionEstimateGasError(
                                    *relayer_id,
                                    relayer_address,
                                    RpcError::Transport(TransportErrorKind::Custom(error.into())),
                                ))
                            }
                            TransactionQueueSendTransactionError::SafeProxyError(error) => {
                                self.db
                                    .update_transaction_failed(&transaction.id, &error.to_string())
                                    .await
                                    .map_err(|e| {
                                        ProcessPendingTransactionError::DbError(
                                            *relayer_id,
                                            relayer_address,
                                            e,
                                        )
                                    })?;

                                transactions_queue.move_next_pending_to_failed().await;

                                self.invalidate_transaction_cache(&transaction.id).await;

                                Err(ProcessPendingTransactionError::TransactionEstimateGasError(
                                    *relayer_id,
                                    relayer_address,
                                    RpcError::Transport(TransportErrorKind::Custom(error.into())),
                                ))
                            }
                            TransactionQueueSendTransactionError::NoTransactionInQueue => {
                                // This shouldn't happen in normal flow, but if it does, keep the transaction pending
                                Err(ProcessPendingTransactionError::SendTransactionError(
                                    *relayer_id,
                                    relayer_address,
                                    TransactionQueueSendTransactionError::NoTransactionInQueue,
                                ))
                            }
                        };
                    }
                }

                Ok(ProcessResult::<ProcessPendingStatus>::success())
            } else {
                Ok(ProcessResult::<ProcessPendingStatus>::other(
                    ProcessPendingStatus::NoPendingTransactions,
                    Default::default(),
                ))
            }
        } else {
            Err(ProcessPendingTransactionError::RelayerTransactionsQueueNotFound(*relayer_id))
        }
    }

    /// Processes a single in-mempool transaction for the specified relayer.
    pub async fn process_single_inmempool(
        &mut self,
        relayer_id: &RelayerId, // 入参：要推进哪个 relayer 的 inmempool 队列（含竞争对）
    ) -> Result<ProcessResult<ProcessInmempoolStatus>, ProcessInmempoolTransactionError> {
        // 【08】INMEMPOOL worker：receipt 轮询 + gas bump +（如有）同 nonce 竞争结算（【07】）
        // - 取队头（如果存在 competitor，会优先追踪 competitor，因为目标是让它胜出）
        // - 查 receipt：有 receipt → 进入 MINED/FAILED/EXPIRED 分支并落库
        // - 没 receipt → 根据 elapsed/速度/上限决定是否 bump gas 重发（替换同 nonce 的 tx）
        if let Some(queue_arc) = self.get_transactions_queue(relayer_id) { // 局部变量：该 relayer 的队列句柄
            let mut transactions_queue = queue_arc.lock().await; // 局部变量：拿到锁后推进队头（active transaction）

            let relayer_address = transactions_queue.relay_address(); // 局部变量：from 地址（用于错误上下文）

            if let Some(mut transaction) = transactions_queue.get_next_inmempool_transaction().await
            {
                // 局部变量：inmempool 队头的 active transaction（有竞争者时为 competitor，否则为 original）
                let _guard = enter_critical_operation().ok_or_else(|| {
                    info!(
                        "process_single_inmempool: refusing to start during shutdown for relayer {}",
                        relayer_id
                    );
                    ProcessInmempoolTransactionError::RelayerTransactionsQueueNotFound(*relayer_id)
                })?;
                if let Some(known_transaction_hash) = transaction.known_transaction_hash {
                    // 局部变量：要查询 receipt 的 tx_hash；None 表示该交易缺少 hash（属于异常状态）
                    match transactions_queue.get_receipt(&known_transaction_hash).await {
                        Ok(Some(receipt)) => {
                            // 【07.5】【08.3】receipt 出现：说明至少有一笔“同 nonce 候选交易”已经被打包。
                            // 这里会做 winner/loser 结算，并把输家标记为 CANCELLED/DROPPED/REPLACED 等（取决于竞争类型）。
                            let competition_result = transactions_queue
                                .move_inmempool_to_mining(&transaction.id, &receipt)
                                .await.map_err(|e| ProcessInmempoolTransactionError::MoveInmempoolTransactionToMinedError(*relayer_id, relayer_address, e))?;

                            // Save the winning transaction to database
                            match competition_result.winner_status {
                                TransactionStatus::MINED => {
                                    // 【08.4】winner 成功上链：写入 MINED + block 信息 + audit_log
                                    self.db
                                        .transaction_mined(&competition_result.winner, &receipt)
                                        .await.map_err(|e| ProcessInmempoolTransactionError::CouldNotUpdateTransactionStatusInTheDatabase(*relayer_id, relayer_address, competition_result.winner.clone(), TransactionStatus::MINED, e))?;
                                    self.invalidate_transaction_cache(
                                        &competition_result.winner.id,
                                    )
                                    .await;

                                    // Save the loser transaction to database if there was competition
                                    if let Some(loser) = &competition_result.loser {
                                        // 【07.6】输家落库：把 original/competitor 的最终输赢写进 DB（例如 original 被 CANCELLED、competitor 被 DROPPED）
                                        self.db
                                            .transaction_update(loser)
                                            .await.map_err(|e| ProcessInmempoolTransactionError::CouldNotUpdateTransactionStatusInTheDatabase(*relayer_id, relayer_address, loser.clone(), loser.status, e))?;
                                        self.invalidate_transaction_cache(&loser.id).await;

                                        info!("Updated loser transaction {} with status {:?} in database", loser.id, loser.status);
                                    }

                                    if let Some(webhook_manager) = &self.webhook_manager {
                                        let webhook_manager = webhook_manager.clone();
                                        let mined_transaction = competition_result.winner.clone();
                                        let receipt_clone = receipt.clone();
                                        tokio::spawn(async move {
                                            let webhook_manager = webhook_manager.lock().await;
                                            webhook_manager
                                                .on_transaction_mined(
                                                    &mined_transaction,
                                                    &receipt_clone,
                                                )
                                                .await;
                                        });
                                    }
                                }
                                TransactionStatus::EXPIRED => {
                                    self.db.transaction_expired(&competition_result.winner.id).await.map_err(|e| ProcessInmempoolTransactionError::CouldNotUpdateTransactionStatusInTheDatabase(*relayer_id, relayer_address, competition_result.winner.clone(), TransactionStatus::EXPIRED, e))?;
                                    self.invalidate_transaction_cache(
                                        &competition_result.winner.id,
                                    )
                                    .await;

                                    if let Some(webhook_manager) = &self.webhook_manager {
                                        let webhook_manager = webhook_manager.clone();
                                        let expired_transaction = competition_result.winner.clone();
                                        tokio::spawn(async move {
                                            let webhook_manager = webhook_manager.lock().await;
                                            webhook_manager
                                                .on_transaction_expired(&expired_transaction)
                                                .await;
                                        });
                                    }
                                }
                                TransactionStatus::FAILED => {
                                    self.db
                                        .update_transaction_failed(&competition_result.winner.id, "Failed onchain")
                                        .await.map_err(|e| ProcessInmempoolTransactionError::CouldNotUpdateTransactionStatusInTheDatabase(*relayer_id, relayer_address, competition_result.winner.clone(), TransactionStatus::FAILED, e))?;
                                    self.invalidate_transaction_cache(
                                        &competition_result.winner.id,
                                    )
                                    .await;

                                    if let Some(webhook_manager) = &self.webhook_manager {
                                        let webhook_manager = webhook_manager.clone();
                                        let failed_transaction = competition_result.winner.clone();
                                        tokio::spawn(async move {
                                            let webhook_manager = webhook_manager.lock().await;
                                            webhook_manager
                                                .on_transaction_failed(&failed_transaction)
                                                .await;
                                        });
                                    }
                                }
                                _ => {}
                            }

                            Ok(ProcessResult::<ProcessInmempoolStatus>::success())
                        }
                        Ok(None) => {
                            if let Some(sent_at) = transaction.sent_at {
                                let elapsed = Utc::now() - sent_at; // 局部变量：距离上次发送过去了多久（用于决定是否 bump gas）

                                let at_max_gas_cap =
                                    if let Some(ref sent_gas) = transaction.sent_with_gas {
                                        // 局部变量：是否已达到 gas 上限（避免无限 bump 把成本打爆）
                                        transactions_queue.is_at_max_gas_price_cap(sent_gas).await
                                    } else {
                                        false
                                    };

                                let at_max_blob_gas_cap = if let Some(ref sent_blob_gas) =
                                    transaction.sent_with_blob_gas
                                {
                                    // 局部变量：blob 交易是否达到 blob gas 上限
                                    transactions_queue
                                        .is_at_max_blob_gas_price_cap(sent_blob_gas)
                                        .await
                                } else {
                                    false
                                };

                                if at_max_gas_cap || at_max_blob_gas_cap {
                                    info!(
                                        "Transaction {} has reached maximum gas price cap (gas: {}, blob: {}), skipping gas bump for relayer: {}",
                                        transaction.id, at_max_gas_cap, at_max_blob_gas_cap, transactions_queue.relayer_name()
                                    );
                                    return Ok(ProcessResult::<ProcessInmempoolStatus>::other(
                                        ProcessInmempoolStatus::StillInmempool,
                                        self.relayer_block_times_ms
                                            .get(relayer_id)
                                            .map(|&block_time| block_time / 10)
                                            .as_ref(),
                                    ));
                                }

                                if transactions_queue.should_bump_gas(
                                    elapsed.num_milliseconds() as u64,
                                    &transaction.speed,
                                ) {
                                    // 分支：达到 bump 时机 → 重发同 nonce 的交易（替换 mempool 中旧交易）
                                    let transaction_sent = match transactions_queue
                                        .send_transaction(&mut self.db, &mut transaction)
                                        .await
                                    {
                                        Ok(tx_sent) => tx_sent,
                                        Err(TransactionQueueSendTransactionError::TransactionSendError(error)) => {
                                            let error_msg = error.to_string().to_lowercase();
                                            if error_msg.contains("nonce too low") 
                                                || error_msg.contains("nonce is too low")
                                                || error_msg.contains("invalid nonce")
                                                || error_msg.contains("nonce has already been used")
                                                || error_msg.contains("already known")
                                            {
                                                warn!("process_single_inmempool: nonce synchronization issue detected for relayer {} during gas bump: {}", relayer_id, error);

                                                if let Err(sync_error) = self.recover_nonce_synchronization(relayer_id, &mut transactions_queue).await {
                                                    error!("Failed to recover nonce synchronization for relayer {}: {}", relayer_id, sync_error);
                                                    return Err(ProcessInmempoolTransactionError::SendTransactionError(
                                                        *relayer_id,
                                                        relayer_address,
                                                        TransactionQueueSendTransactionError::TransactionSendError(error)
                                                    ));
                                                }

                                                let new_nonce = transactions_queue.nonce_manager.get_and_increment().await;
                                                transaction.nonce = new_nonce;

                                                transactions_queue.update_inmempool_transaction_nonce(&transaction.id, new_nonce).await;

                                                if let Err(db_error) = self.db.transaction_update_nonce(&transaction.id, &new_nonce).await {
                                                    error!("Failed to persist nonce update to database for transaction {}: {}", transaction.id, db_error);
                                                }

                                                info!("Nonce synchronization recovered for relayer {}, updated gas bump transaction nonce {} in queue and database", relayer_id, new_nonce.into_inner());

                                                return Ok(ProcessResult::<ProcessInmempoolStatus>::other(
                                                    ProcessInmempoolStatus::NonceSynchronized,
                                                    Some(&100),
                                                ));
                                            }
                                            return Err(ProcessInmempoolTransactionError::SendTransactionError(
                                                *relayer_id,
                                                relayer_address,
                                                TransactionQueueSendTransactionError::TransactionSendError(error)
                                            ));
                                        }
                                        Err(e) => return Err(ProcessInmempoolTransactionError::SendTransactionError(*relayer_id, relayer_address, e)),
                                    };

                                    // Update the actual transaction in the inmempool queue
                                    transactions_queue
                                        .update_inmempool_transaction_gas(&transaction_sent)
                                        .await;

                                    // Update the local transaction with the new gas values so subsequent bumps work correctly
                                    // 局部变量：把本次发送结果写回 transaction（便于下一次 bump 以“上次 gas”为基准）
                                    transaction.known_transaction_hash =
                                        Some(transaction_sent.hash);
                                    transaction.sent_with_max_fee_per_gas =
                                        Some(transaction_sent.sent_with_gas.max_fee);
                                    transaction.sent_with_max_priority_fee_per_gas =
                                        Some(transaction_sent.sent_with_gas.max_priority_fee);
                                    transaction.sent_with_gas =
                                        Some(transaction_sent.sent_with_gas.clone());
                                    transaction.sent_at = Some(Utc::now());

                                    self.invalidate_transaction_cache(&transaction.id).await;

                                    return Ok(ProcessResult::<ProcessInmempoolStatus>::other(
                                        ProcessInmempoolStatus::GasIncreased,
                                        Default::default(),
                                    ));
                                }
                            }

                            Ok(ProcessResult::<ProcessInmempoolStatus>::other(
                                ProcessInmempoolStatus::StillInmempool,
                                self.relayer_block_times_ms
                                    .get(relayer_id)
                                    .map(|&block_time| block_time / 10)
                                    .as_ref(),
                            ))
                        }
                        Err(e) => {
                            Err(ProcessInmempoolTransactionError::CouldNotGetTransactionReceipt(
                                *relayer_id,
                                relayer_address,
                                transaction.clone(),
                                e,
                            ))
                        }
                    }
                } else {
                    Err(ProcessInmempoolTransactionError::UnknownTransactionHash(
                        *relayer_id,
                        relayer_address,
                        transaction.clone(),
                    ))
                }
            } else {
                Ok(ProcessResult::<ProcessInmempoolStatus>::other(
                    ProcessInmempoolStatus::NoInmempoolTransactions,
                    Default::default(),
                ))
            }
        } else {
            Err(ProcessInmempoolTransactionError::RelayerTransactionsQueueNotFound(*relayer_id))
        }
    }

    /// Processes a single mined transaction for the specified relayer.
    pub async fn process_single_mined(
        &mut self,
        relayer_id: &RelayerId, // 入参：要推进哪个 relayer 的 mined 队列（等待确认）
    ) -> Result<ProcessResult<ProcessMinedStatus>, ProcessMinedTransactionError> {
        // 【08】MINED worker：等待 confirmations → CONFIRMED
        // - MINED 代表“receipt 已出现”
        // - CONFIRMED 代表“receipt 出现后又等到了配置的确认数（近似）”
        // 重要：当前实现用“时间阈值近似 confirmations”（见 `TransactionsQueue::in_confirmed_range`），
        // 即 elapsed_ms > blocks_every_ms * confirmations 就认为已确认（并不会用区块号做真实确认数计算）。
        // 满足条件后写 DB 并从 mined 队列移出。
        if let Some(queue_arc) = self.get_transactions_queue(relayer_id) { // 局部变量：该 relayer 的队列句柄
            let mut transactions_queue = queue_arc.lock().await; // 局部变量：锁住队列后推进 mined 队头

            let relayer_address = transactions_queue.relay_address(); // 局部变量：from 地址（用于错误上下文）

            if let Some(transaction) = transactions_queue.get_next_mined_transaction().await {
                let _guard = enter_critical_operation().ok_or_else(|| {
                    info!(
                        "process_single_mined: refusing to start during shutdown for relayer {}",
                        relayer_id
                    );
                    ProcessMinedTransactionError::RelayerTransactionsQueueNotFound(*relayer_id)
                })?;

                if let Some(mined_at) = transaction.mined_at {
                    let elapsed = Utc::now() - mined_at; // 局部变量：距离 mined_at 过去多久（用于“时间近似 confirmations”判断）
                    if transactions_queue.in_confirmed_range(elapsed.num_milliseconds() as u64) {
                        let receipt = if let Some(tx_hash) = transaction.known_transaction_hash {
                            // 局部变量：tx_hash 用于再次获取 receipt（用于 webhook payload）
                            transactions_queue
                                .get_receipt(&tx_hash)
                                .await
                                .map_err(|e| {
                                    ProcessMinedTransactionError::CouldNotGetTransactionReceipt(
                                        *relayer_id,
                                        relayer_address,
                                        transaction.clone(),
                                        e,
                                    )
                                })?
                                .ok_or(
                                    ProcessMinedTransactionError::CouldNotGetTransactionReceipt(
                                        *relayer_id,
                                        relayer_address,
                                        transaction.clone(),
                                        RpcError::Transport(TransportErrorKind::Custom(
                                            "No receipt".to_string().into(),
                                        )),
                                    ),
                                )?
                        } else {
                            return Err(
                                ProcessMinedTransactionError::CouldNotGetTransactionReceipt(
                                    *relayer_id,
                                    relayer_address,
                                    transaction.clone(),
                                    RpcError::Transport(TransportErrorKind::Custom(
                                        "Transaction hash not found".to_string().into(),
                                    )),
                                ),
                            );
                        };
                        // 局部变量：receipt 在这里主要用于 webhook 回调（on_transaction_confirmed）携带链上信息

                        self.db.transaction_confirmed(&transaction.id).await.map_err(|e| {
                            ProcessMinedTransactionError::TransactionConfirmedNotSaveToDatabase(
                                *relayer_id,
                                relayer_address,
                                transaction.clone(),
                                e,
                            )
                        })?;

                        transactions_queue.move_mining_to_confirmed(&transaction.id).await;

                        self.invalidate_transaction_cache(&transaction.id).await;

                        if let Some(webhook_manager) = &self.webhook_manager {
                            let webhook_manager = webhook_manager.clone();
                            let confirmed_transaction = Transaction {
                                status: TransactionStatus::CONFIRMED,
                                confirmed_at: Some(Utc::now()),
                                ..transaction
                            };
                            let receipt_clone = receipt.clone();
                            tokio::spawn(async move {
                                let webhook_manager = webhook_manager.lock().await;
                                webhook_manager
                                    .on_transaction_confirmed(
                                        &confirmed_transaction,
                                        &receipt_clone,
                                    )
                                    .await;
                            });
                        }

                        return Ok(ProcessResult::<ProcessMinedStatus>::success());
                    }

                    Ok(ProcessResult::<ProcessMinedStatus>::other(
                        ProcessMinedStatus::NotConfirmedYet,
                        Default::default(),
                    ))
                } else {
                    Err(ProcessMinedTransactionError::NoMinedAt(
                        *relayer_id,
                        relayer_address,
                        transaction.clone(),
                    ))
                }
            } else {
                Ok(ProcessResult::<ProcessMinedStatus>::other(
                    ProcessMinedStatus::NoMinedTransactions,
                    Default::default(),
                ))
            }
        } else {
            Err(ProcessMinedTransactionError::RelayerTransactionsQueueNotFound(*relayer_id))
        }
    }
}
