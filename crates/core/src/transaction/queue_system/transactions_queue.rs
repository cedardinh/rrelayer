use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
};

use super::types::{
    CompetitionResolutionResult, CompetitionType, CompetitiveTransaction, EditableTransaction,
    MoveInmempoolTransactionToMinedError, MovePendingTransactionToInmempoolError,
    SendTransactionGasPriceError, TransactionQueueSendTransactionError, TransactionSentWithRelayer,
    TransactionsQueueSetup,
};
use crate::transaction::types::{TransactionNonce, TransactionValue};
use crate::{
    gas::{
        BlobGasOracleCache, BlobGasPriceResult, GasLimit, GasOracleCache, GasPrice, GasPriceResult,
        MaxFee, MaxPriorityFee, BLOB_GAS_PER_BLOB,
    },
    network::ChainId,
    postgres::PostgresClient,
    provider::EvmProvider,
    relayer::{Relayer, RelayerId},
    safe_proxy::SafeProxyManager,
    shared::common_types::EvmAddress,
    transaction::types::TransactionData,
    transaction::{
        nonce_manager::NonceManager,
        types::{Transaction, TransactionHash, TransactionId, TransactionSpeed, TransactionStatus},
    },
    yaml::GasBumpBlockConfig,
    WalletError,
};
use alloy::network::{AnyTransactionReceipt, ReceiptResponse};
use alloy::{
    consensus::{SignableTransaction, TypedTransaction},
    hex,
    transports::{RpcError, TransportErrorKind},
};
use chrono::Utc;
use tokio::sync::Mutex;
use tracing::error;
use tracing::info;

// 教程导读序号对照：
// 【01】状态机（队列里存的就是 Transaction，status 会在 worker 推进）
// 【04】Nonce（nonce_manager 属于每个 relayer 的本地发号器；链上 nonce 读取在 `get_nonce()`）
// 【06】构造/估gas/签名/广播（`send_transaction()` 是核心）
// 【07】同 nonce 竞争（`CompetitiveTransaction` + `move_inmempool_to_mining()` winner/loser 结算）
// 【08】回执/确认（`get_receipt()` + mined/confirmed 队列推进由 `TransactionsQueues` 调用）

pub struct TransactionsQueue {
    pending_transactions: Mutex<VecDeque<Transaction>>,
    inmempool_transactions: Mutex<VecDeque<CompetitiveTransaction>>,
    mined_transactions: Mutex<HashMap<TransactionId, Transaction>>,
    evm_provider: EvmProvider,
    relayer: Relayer,
    pub nonce_manager: NonceManager,
    gas_oracle_cache: Arc<Mutex<GasOracleCache>>,
    blob_oracle_cache: Arc<Mutex<BlobGasOracleCache>>,
    confirmations: u64,
    safe_proxy_manager: Arc<SafeProxyManager>,
    gas_bump_config: GasBumpBlockConfig,
    max_gas_price_multiplier: u64,
}

impl TransactionsQueue {
    pub fn new(
        setup: TransactionsQueueSetup,
        gas_oracle_cache: Arc<Mutex<GasOracleCache>>,
        blob_oracle_cache: Arc<Mutex<BlobGasOracleCache>>,
    ) -> Self {
        info!(
            "Creating new TransactionsQueue for relayer: {} (name: {}) on chain: {}",
            setup.relayer.id, setup.relayer.name, setup.relayer.chain_id
        );
        let confirmations = setup.evm_provider.confirmations;
        Self {
            pending_transactions: Mutex::new(setup.pending_transactions),
            inmempool_transactions: Mutex::new(setup.inmempool_transactions),
            mined_transactions: Mutex::new(setup.mined_transactions),
            evm_provider: setup.evm_provider,
            relayer: setup.relayer,
            nonce_manager: setup.nonce_manager,
            gas_oracle_cache,
            blob_oracle_cache,
            confirmations,
            safe_proxy_manager: setup.safe_proxy_manager,
            gas_bump_config: setup.gas_bump_config,
            max_gas_price_multiplier: setup.max_gas_price_multiplier,
        }
    }

    fn blocks_to_wait_before_bump(&self, speed: &TransactionSpeed) -> u64 {
        self.gas_bump_config.blocks_to_wait_before_bump(speed)
    }

    pub fn should_bump_gas(&self, ms_between_times: u64, speed: &TransactionSpeed) -> bool {
        let time_threshold_met = ms_between_times
            > (self.evm_provider.blocks_every * self.blocks_to_wait_before_bump(speed));

        if !time_threshold_met {
            return false;
        }

        info!(
            "Gas bump time threshold met for relayer: {} - elapsed: {}ms, threshold: {}ms, speed: {:?}",
            self.relayer.name,
            ms_between_times,
            self.evm_provider.blocks_every * self.blocks_to_wait_before_bump(speed),
            speed
        );

        true
    }

    /// Checks if a transaction has reached the maximum gas price cap and shouldn't be bumped further
    pub async fn is_at_max_gas_price_cap(&self, sent_gas: &GasPriceResult) -> bool {
        // Get SUPER speed gas price for cap calculation
        let super_gas_price = {
            let gas_oracle = self.gas_oracle_cache.lock().await;
            gas_oracle
                .get_gas_price_for_speed(&self.relayer.chain_id, &TransactionSpeed::SUPER)
                .await
        };

        if let Some(super_price) = super_gas_price {
            let max_allowed_max_fee =
                super_price.max_fee.into_u128() * (self.max_gas_price_multiplier as u128);
            let max_allowed_priority_fee =
                super_price.max_priority_fee.into_u128() * (self.max_gas_price_multiplier as u128);

            let at_max_fee_cap = sent_gas.max_fee.into_u128() >= max_allowed_max_fee;
            let at_max_priority_fee_cap =
                sent_gas.max_priority_fee.into_u128() >= max_allowed_priority_fee;

            if at_max_fee_cap || at_max_priority_fee_cap {
                info!(
                    "Transaction at maximum gas price cap for relayer: {} - max_fee: {} (cap: {}), max_priority_fee: {} (cap: {})",
                    self.relayer.name,
                    sent_gas.max_fee.into_u128(),
                    max_allowed_max_fee,
                    sent_gas.max_priority_fee.into_u128(),
                    max_allowed_priority_fee
                );
                return true;
            }
        }

        false
    }

    /// Checks if a transaction has reached the maximum blob gas price cap and shouldn't be bumped further
    pub async fn is_at_max_blob_gas_price_cap(&self, sent_blob_gas: &BlobGasPriceResult) -> bool {
        let super_blob_gas_price = {
            let blob_gas_oracle = self.blob_oracle_cache.lock().await;
            blob_gas_oracle
                .get_blob_gas_price_for_speed(&self.relayer.chain_id, &TransactionSpeed::SUPER)
                .await
        };

        if let Some(super_price) = super_blob_gas_price {
            let max_allowed_blob_gas_price =
                super_price.blob_gas_price * (self.max_gas_price_multiplier as u128);

            if sent_blob_gas.blob_gas_price >= max_allowed_blob_gas_price {
                info!(
                    "Transaction at maximum blob gas price cap for relayer: {} - blob_gas_price: {} (cap: {})",
                    self.relayer.name,
                    sent_blob_gas.blob_gas_price,
                    max_allowed_blob_gas_price
                );
                return true;
            }
        }

        false
    }

    pub async fn add_pending_transaction(&mut self, transaction: Transaction) {
        info!(
            "Adding pending transaction {} to queue for relayer: {}",
            transaction.id, self.relayer.name
        );
        let mut transactions = self.pending_transactions.lock().await;
        transactions.push_back(transaction);
        info!(
            "Pending transactions count for relayer {}: {}",
            self.relayer.name,
            transactions.len()
        );
    }

    pub async fn get_next_pending_transaction(&self) -> Option<Transaction> {
        let transactions = self.pending_transactions.lock().await;

        transactions.front().cloned()
    }

    pub async fn get_pending_transaction_count(&self) -> usize {
        let transactions = self.pending_transactions.lock().await;
        let count = transactions.len();
        info!("Current pending transaction count for relayer {}: {}", self.relayer.name, count);
        count
    }

    pub async fn get_editable_transaction_by_id(
        &self,
        id: &TransactionId,
    ) -> Option<EditableTransaction> {
        info!("Looking for editable transaction {} for relayer: {}", id, self.relayer.name);
        let transactions = self.pending_transactions.lock().await;

        let pending = transactions.iter().find(|t| t.id == *id);

        match pending {
            Some(transaction) => {
                info!(
                    "Found transaction {} in pending queue for relayer: {}",
                    id, self.relayer.name
                );
                Some(EditableTransaction::to_pending(transaction.clone()))
            }
            None => {
                let transactions = self.inmempool_transactions.lock().await;
                let result = transactions
                    .iter()
                    .find(|t| t.original.id == *id)
                    .map(|comp_tx| EditableTransaction::to_inmempool(comp_tx.original.clone()));

                if result.is_some() {
                    info!(
                        "Found transaction {} in inmempool queue for relayer: {}",
                        id, self.relayer.name
                    );
                } else {
                    info!(
                        "Transaction {} not found in any queue for relayer: {}",
                        id, self.relayer.name
                    );
                }
                result
            }
        }
    }

    pub async fn move_pending_to_inmempool(
        &mut self,
        transaction_sent: &TransactionSentWithRelayer,
    ) -> Result<(), MovePendingTransactionToInmempoolError> {
        info!(
            "Moving transaction {} from pending to inmempool for relayer: {} with hash: {}",
            transaction_sent.id, self.relayer.name, transaction_sent.hash
        );

        let mut transactions = self.pending_transactions.lock().await;
        let item = transactions.front().cloned();

        if let Some(transaction) = item {
            if transaction.id == transaction_sent.id {
                let mut inmempool_transactions = self.inmempool_transactions.lock().await;
                let updated_transaction = Transaction {
                    known_transaction_hash: Some(transaction_sent.hash),
                    status: TransactionStatus::INMEMPOOL,
                    sent_with_max_fee_per_gas: Some(transaction_sent.sent_with_gas.max_fee),
                    sent_with_max_priority_fee_per_gas: Some(
                        transaction_sent.sent_with_gas.max_priority_fee,
                    ),
                    sent_with_gas: Some(transaction_sent.sent_with_gas.clone()),
                    sent_with_blob_gas: transaction_sent.sent_with_blob_gas.clone(),
                    sent_at: Some(Utc::now()),
                    ..transaction
                };
                inmempool_transactions.push_back(CompetitiveTransaction::new(updated_transaction));

                transactions.pop_front();
                info!("Successfully moved transaction {} to inmempool for relayer: {}. Pending: {}, Inmempool: {}",
                    transaction_sent.id, self.relayer.name, transactions.len(), inmempool_transactions.len());
                Ok(())
            } else {
                info!("Transaction ID mismatch when moving to inmempool for relayer: {}. Expected: {}, Found: {}",
                    self.relayer.name, transaction_sent.id, transaction.id);
                Err(MovePendingTransactionToInmempoolError::TransactionIdDoesNotMatch(
                    self.relayer.id,
                    self.relayer.address,
                    transaction_sent.clone(),
                    transaction.clone(),
                ))
            }
        } else {
            info!("No pending transaction found to move to inmempool for relayer: {} (transaction: {})",
                self.relayer.name, transaction_sent.id);
            Err(MovePendingTransactionToInmempoolError::TransactionNotFound(
                self.relayer.id,
                self.relayer.address,
                transaction_sent.clone(),
            ))
        }
    }

    pub async fn move_next_pending_to_failed(&mut self) {
        let mut transactions = self.pending_transactions.lock().await;
        if let Some(tx) = transactions.front() {
            info!(
                "Moving pending transaction {} to failed for relayer: {}",
                tx.id, self.relayer.name
            );
        }
        transactions.pop_front();
        info!(
            "Remaining pending transactions for relayer {}: {}",
            self.relayer.name,
            transactions.len()
        );
    }

    pub async fn remove_pending_transaction_by_id(
        &mut self,
        transaction_id: &TransactionId,
    ) -> bool {
        let mut transactions = self.pending_transactions.lock().await;
        if let Some(pos) = transactions.iter().position(|tx| tx.id == *transaction_id) {
            transactions.remove(pos);
            info!(
                "Removed pending transaction {} from relayer {}: {} remaining",
                transaction_id,
                self.relayer.name,
                transactions.len()
            );
            true
        } else {
            false
        }
    }

    /// Updates (replaces) an existing pending transaction in-place, preserving queue order.
    ///
    /// 设计目的（给【07】replace pending 分支用）：
    /// - `get_editable_transaction_by_id()` 返回的是 clone，所以在上层修改后，必须显式写回队列；
    /// - 我们用 “按 id 定位并替换元素” 的方式，保证 nonce 顺序/队列顺序不被破坏。
    pub async fn update_pending_transaction_by_id(&mut self, updated: Transaction) -> bool {
        let mut transactions = self.pending_transactions.lock().await; // 局部变量：pending 队列（可变）
        if let Some(pos) = transactions.iter().position(|tx| tx.id == updated.id) {
            transactions[pos] = updated; // 原地替换，保持队列顺序不变
            true
        } else {
            false // 找不到则不更新（上层可视为“不在 pending 队列”）
        }
    }

    pub async fn add_competitor_to_inmempool_transaction(
        &mut self,
        original_transaction_id: &TransactionId,
        competitor_transaction: Transaction,
        competition_type: CompetitionType,
    ) -> Result<(), TransactionQueueSendTransactionError> {
        let mut transactions = self.inmempool_transactions.lock().await;

        if let Some(comp_tx) = transactions.front_mut() {
            if comp_tx.original.id == *original_transaction_id {
                comp_tx.add_competitor(competitor_transaction, competition_type);
                info!(
                    "Added competitor to inmempool transaction {} for relayer {}",
                    original_transaction_id, self.relayer.name
                );
                return Ok(());
            }
        }

        Err(TransactionQueueSendTransactionError::NoTransactionInQueue)
    }

    pub async fn get_next_inmempool_transaction(&self) -> Option<Transaction> {
        let transactions = self.inmempool_transactions.lock().await;

        transactions.front().map(|comp_tx| comp_tx.get_active_transaction().clone())
    }

    pub async fn get_inmempool_transaction_count(&self) -> usize {
        let transactions = self.inmempool_transactions.lock().await;
        let count = transactions.len();
        info!("Current inmempool transaction count for relayer {}: {}", self.relayer.name, count);
        count
    }

    pub async fn update_inmempool_transaction_gas(
        &mut self,
        transaction_sent: &TransactionSentWithRelayer,
    ) {
        let mut transactions = self.inmempool_transactions.lock().await;
        if let Some(comp_tx) = transactions.front_mut() {
            if comp_tx.original.id == transaction_sent.id {
                info!(
                    "Updating inmempool transaction {} with new gas values for relayer: {}",
                    transaction_sent.id, self.relayer.name
                );
                comp_tx.original.known_transaction_hash = Some(transaction_sent.hash);
                comp_tx.original.sent_with_max_fee_per_gas =
                    Some(transaction_sent.sent_with_gas.max_fee);
                comp_tx.original.sent_with_max_priority_fee_per_gas =
                    Some(transaction_sent.sent_with_gas.max_priority_fee);
                comp_tx.original.sent_with_gas = Some(transaction_sent.sent_with_gas.clone());
                comp_tx.original.sent_with_blob_gas = transaction_sent.sent_with_blob_gas.clone();
                comp_tx.original.sent_at = Some(Utc::now());
            } else if let Some((ref mut competitor, _)) = comp_tx.competitive {
                if competitor.id == transaction_sent.id {
                    info!(
                        "Updating competitive transaction {} with new gas values for relayer: {}",
                        transaction_sent.id, self.relayer.name
                    );
                    competitor.known_transaction_hash = Some(transaction_sent.hash);
                    competitor.sent_with_max_fee_per_gas =
                        Some(transaction_sent.sent_with_gas.max_fee);
                    competitor.sent_with_max_priority_fee_per_gas =
                        Some(transaction_sent.sent_with_gas.max_priority_fee);
                    competitor.sent_with_gas = Some(transaction_sent.sent_with_gas.clone());
                    competitor.sent_with_blob_gas = transaction_sent.sent_with_blob_gas.clone();
                    competitor.sent_at = Some(Utc::now());
                }
            }
        }
    }

    pub async fn update_inmempool_transaction_noop(
        &mut self,
        transaction_id: &TransactionId, // 入参：要改成 noop 的交易 id（通常是 original 被 cancel 胜出后需要“变成 noop”）
        transaction_sent: &TransactionSentWithRelayer, // 入参：本次发送/重发后的发送结果（含 tx_hash + sent_with_gas）
    ) {
        let mut transactions = self.inmempool_transactions.lock().await; // 局部变量：inmempool 竞争对队列（只改队头这组 nonce）
        if let Some(comp_tx) = transactions.front_mut() {
            if let Some(transaction) = comp_tx.get_transaction_by_id_mut(transaction_id) {
                // 局部变量：队头竞争对里，命中的那笔交易（可能是 original 或 competitor）
                info!(
                    "Updating inmempool transaction {} with no-op details for relayer: {}",
                    transaction_id, self.relayer.name
                );
                transaction.known_transaction_hash = Some(transaction_sent.hash); // 字段更新：把本次 tx_hash 记录下来（后续 receipt 轮询要靠它）
                transaction.to = self.relay_address(); // 字段更新：noop 的 to 固定为自己（from == to）
                transaction.value = TransactionValue::zero(); // 字段更新：noop 的 value 固定为 0
                transaction.data = TransactionData::empty(); // 字段更新：noop 的 calldata 为空
                transaction.is_noop = true; // 字段更新：标记这是 noop（上层会用它判断某些 gas buffer/策略）
                transaction.speed = TransactionSpeed::FAST; // 字段更新：noop 通常无须 SUPER（这里固定 FAST，避免无意义的高费率）
                transaction.sent_at = Some(Utc::now()); // 字段更新：记录本次发送时间（用于后续是否 bump gas）
            }
        }
    }

    pub async fn update_inmempool_transaction_replaced(
        &mut self,
        transaction_id: &TransactionId, // 入参：inmempool 队头里要被“替换成 replacement 内容”的那笔交易 id
        transaction_sent_with_relayer: &TransactionSentWithRelayer, // 入参：本次发送结果（主要用于记录 tx_hash 与 sent_with_gas）
        replacement_transaction: &Transaction, // 入参：replacement 的完整交易对象（to/value/data/nonce/speed/gas_limit 等）
    ) {
        let mut transactions = self.inmempool_transactions.lock().await; // 局部变量：inmempool 竞争对队列（只改队头 nonce 组）
        if let Some(comp_tx) = transactions.front_mut() {
            if let Some(transaction) = comp_tx.get_transaction_by_id_mut(transaction_id) {
                // 局部变量：要被替换的那笔交易（实际会被覆盖成 replacement_transaction 的内容）
                info!(
                    "Replacing inmempool transaction {} for relayer: {}",
                    transaction_id, self.relayer.name
                );
                transaction.external_id = replacement_transaction.external_id.clone(); // 字段更新：外部业务 id（用于 webhook/业务侧幂等关联）
                transaction.to = replacement_transaction.to; // 字段更新：替换后的目标地址 to
                transaction.from = replacement_transaction.from; // 字段更新：from（通常还是 relayer 地址，但 safe/noop 场景可能变化）
                transaction.value = replacement_transaction.value; // 字段更新：替换后的 value
                transaction.data = replacement_transaction.data.clone(); // 字段更新：替换后的 calldata
                transaction.nonce = replacement_transaction.nonce; // 字段更新：nonce（replace 必须与 original 相同才能竞争替换）
                transaction.speed = replacement_transaction.speed.clone(); // 字段更新：速度档位（常设 SUPER 以更快替换）
                transaction.gas_limit = replacement_transaction.gas_limit; // 字段更新：gas_limit（可能已估算过）
                transaction.status = replacement_transaction.status; // 字段更新：状态（通常会回到 PENDING→INMEMPOOL 的发送流程后再更新）
                transaction.blobs = replacement_transaction.blobs.clone(); // 字段更新：blob 数据（如果是 4844 交易）
                transaction.known_transaction_hash = Some(transaction_sent_with_relayer.hash); // 字段更新：本次广播得到的新 tx_hash
                transaction.queued_at = replacement_transaction.queued_at; // 字段更新：入队时间（用于超时/统计）
                transaction.expires_at = replacement_transaction.expires_at; // 字段更新：过期时间（用于 EXPIRED 判定）
                transaction.sent_at = replacement_transaction.sent_at; // 字段更新：发送时间（用于是否 bump gas）
                transaction.sent_with_gas = Some(transaction_sent_with_relayer.sent_with_gas.clone()); // 字段更新：本次发送使用的 gas 参数快照
                transaction.sent_with_blob_gas = transaction_sent_with_relayer.sent_with_blob_gas.clone(); // 字段更新：blob gas 参数快照
                transaction.sent_with_max_fee_per_gas = replacement_transaction.sent_with_max_fee_per_gas; // 字段更新：冗余字段（便于快速查询/索引）
                transaction.sent_with_max_priority_fee_per_gas =
                    replacement_transaction.sent_with_max_priority_fee_per_gas; // 字段更新：冗余字段（便于快速查询/索引）
                transaction.is_noop = replacement_transaction.is_noop; // 字段更新：是否 noop（replace 一般为 false）
            }
        }
    }

    pub async fn move_inmempool_to_mining(
        &mut self,
        id: &TransactionId, // 入参：本队列中“出 receipt 的那笔交易 id”（可能是 original 或 competitor）
        receipt: &AnyTransactionReceipt, // 入参：链上回执（包含 status、block_number、block_hash、gas_used 等）
    ) -> Result<CompetitionResolutionResult, MoveInmempoolTransactionToMinedError> {
        // 【07】【08】竞争结算入口（receipt 已出现）：
        // - inmempool 队列元素是 `CompetitiveTransaction { original, competitive? }`
        // - 只要任意一笔（original 或 competitor）出 receipt，就说明“同 nonce 竞争”结束了
        // - 这里会：
        //   1) 判定 winner（receipt 对应的那笔）
        //   2) 按 receipt.status 决定 winner.status = MINED 或 FAILED
        //   3) 计算 loser 的最终状态：
        //      - competitor 赢且类型 Cancel → original=CANCELLED（并设置 cancelled_by_transaction_id）
        //      - competitor 赢且类型 Replace → original=REPLACED
        //      - original 赢 → competitor=DROPPED
        // - winner 会进入 mined 队列等待 confirmations；loser 不进入 mined 队列，因为它“没被打包”
        info!(
            "Moving transaction {} from inmempool to mined for relayer: {} with receipt status: {}",
            id,
            self.relayer.name,
            receipt.status()
        );

        let mut transactions = self.inmempool_transactions.lock().await; // 局部变量：inmempool 竞争对队列（队头是当前 nonce 组）
        let item = transactions.front().cloned(); // 局部变量：复制队头竞争对（避免长时间持有引用导致借用冲突）

        if let Some(comp_tx) = item { // 局部变量：队头竞争对（original + optional competitor）
            if comp_tx.get_transaction_by_id(id).is_some() {
                let transaction_status: TransactionStatus; // 局部变量：winner 的状态（MINED 或 FAILED，取决于 receipt.status）

                if receipt.status() {
                    transaction_status = TransactionStatus::MINED;
                    info!(
                        "Transaction {} successfully mined for relayer: {}",
                        id, self.relayer.name
                    );
                } else {
                    transaction_status = TransactionStatus::FAILED;
                    info!("Transaction {} failed on-chain for relayer: {}", id, self.relayer.name);
                }

                let (winner_transaction, loser_transaction, loser_status) = if comp_tx.original.id
                    == *id
                {
                    // 分支：receipt 命中 original，意味着 original 赢了；competitor（若存在）最终应 DROPPED
                    let loser_status = if let Some((_, comp_type)) = &comp_tx.competitive {
                        match comp_type {
                            CompetitionType::Cancel => TransactionStatus::DROPPED,
                            CompetitionType::Replace => TransactionStatus::DROPPED,
                        }
                    } else {
                        TransactionStatus::DROPPED
                    };

                    let winner = Transaction {
                        status: transaction_status, // 字段更新：winner 的最终链上状态（receipt.status=true → MINED；false → FAILED）
                        mined_at: Some(Utc::now()), // 字段更新：记录“观察到 receipt 的时间”（并非严格等于区块时间）
                        cancelled_by_transaction_id: None, // 字段更新：winner 不再被任何交易取消（竞争已经结束）
                        ..comp_tx.original
                    };

                    (winner, comp_tx.competitive.map(|(tx, _)| tx), loser_status)
                } else if let Some((competitor, comp_type)) = comp_tx.competitive {
                    // 分支：receipt 命中 competitor，意味着 competitor 赢了；original 最终是 CANCELLED 或 REPLACED
                    let (loser_status, loser_transaction) = match comp_type {
                        CompetitionType::Cancel => {
                            // When cancel wins, original transaction becomes a cancelled no-op
                            let cancelled_original = Transaction {
                                status: TransactionStatus::CANCELLED, // 字段更新：original 最终状态为 CANCELLED（被 competitor 取消成功）
                                is_noop: true, // 字段更新：把 original 语义变成 noop（便于解释：它“应该不再执行任何有副作用的调用”）
                                to: self.relay_address(), // 字段更新：noop 的 to 固定为自己
                                value: TransactionValue::zero(), // 字段更新：noop 的 value 固定 0
                                data: TransactionData::empty(), // 字段更新：noop 的 calldata 为空
                                cancelled_by_transaction_id: Some(competitor.id), // 字段更新：指向赢者 competitor（用于 UI/审计/追踪）
                                ..comp_tx.original
                            };
                            (TransactionStatus::CANCELLED, cancelled_original)
                        }
                        CompetitionType::Replace => {
                            let replaced_original = Transaction {
                                status: TransactionStatus::REPLACED, // 字段更新：original 最终状态为 REPLACED（被 competitor 替换成功）
                                ..comp_tx.original
                            };
                            (TransactionStatus::REPLACED, replaced_original)
                        }
                    };

                    let winner = Transaction {
                        status: transaction_status, // 字段更新：competitor 的最终链上状态（MINED/FAILED）
                        mined_at: Some(Utc::now()), // 字段更新：记录“观察到 receipt 的时间”
                        ..competitor
                    };

                    (winner, Some(loser_transaction), loser_status)
                } else {
                    return Err(MoveInmempoolTransactionToMinedError::TransactionIdDoesNotMatch(
                        self.relayer.id,
                        self.relayer.address,
                        *id,
                        comp_tx.original,
                    ));
                };

                let mut mining_transactions = self.mined_transactions.lock().await; // 局部变量：mined 队列 map（等待 confirmations）
                mining_transactions.insert(winner_transaction.id, winner_transaction.clone());

                // Log competition resolution but don't put loser transactions in mined queue
                // since they weren't actually mined - they were cancelled/dropped
                let loser_for_result = loser_transaction.clone();
                if let Some(loser) = loser_transaction {
                    info!(
                        "Competition resolved for relayer {} - Winner: {} ({}), Loser: {} ({})",
                        self.relayer.name,
                        winner_transaction.id,
                        transaction_status,
                        loser.id,
                        loser_status
                    );
                } else {
                    info!(
                        "No competition - transaction {} mined normally for relayer: {}",
                        winner_transaction.id, self.relayer.name
                    );
                }

                transactions.pop_front();
                info!("Successfully moved transaction {} to mined status for relayer: {}. Inmempool: {}, Mined: {}",
                    id, self.relayer.name, transactions.len(), mining_transactions.len());

                Ok(CompetitionResolutionResult {
                    winner: winner_transaction,
                    winner_status: transaction_status,
                    loser: loser_for_result,
                })
            } else {
                info!(
                    "Transaction ID {} not found in competitive transaction for relayer: {}",
                    id, self.relayer.name
                );
                Err(MoveInmempoolTransactionToMinedError::TransactionIdDoesNotMatch(
                    self.relayer.id,
                    self.relayer.address,
                    *id,
                    comp_tx.original,
                ))
            }
        } else {
            info!(
                "No inmempool transaction found to move to mined for relayer: {} (transaction: {})",
                self.relayer.name, id
            );
            Err(MoveInmempoolTransactionToMinedError::TransactionNotFound(
                self.relayer.id,
                self.relayer.address,
                *id,
            ))
        }
    }

    pub async fn get_next_mined_transaction(&self) -> Option<Transaction> {
        let transactions = self.mined_transactions.lock().await;

        if let Some((_, value)) = transactions.iter().next() {
            return Some(value.clone());
        }

        None
    }

    pub async fn is_transaction_mined(&self, id: &TransactionId) -> bool {
        let transactions = self.mined_transactions.lock().await;
        transactions.contains_key(id)
    }

    pub async fn move_mining_to_confirmed(&mut self, id: &TransactionId) {
        info!(
            "Moving transaction {} from mined to confirmed for relayer: {}",
            id, self.relayer.name
        );
        let mut transactions = self.mined_transactions.lock().await;
        transactions.remove(id);
        info!(
            "Successfully confirmed transaction {} for relayer: {}. Remaining mined: {}",
            id,
            self.relayer.name,
            transactions.len()
        );
    }

    pub fn relay_address(&self) -> EvmAddress {
        self.relayer.address
    }

    pub fn relay_id(&self) -> RelayerId {
        self.relayer.id
    }

    pub fn is_legacy_transactions(&self) -> bool {
        !self.relayer.eip_1559_enabled
    }

    pub fn set_is_legacy_transactions(&mut self, is_legacy_transactions: bool) {
        info!(
            "Setting legacy transactions to {} for relayer: {}",
            is_legacy_transactions, self.relayer.name
        );
        self.relayer.eip_1559_enabled = is_legacy_transactions;
    }

    pub fn is_paused(&self) -> bool {
        self.relayer.paused
    }

    pub fn set_is_paused(&mut self, is_paused: bool) {
        info!("Setting paused to {} for relayer: {}", is_paused, self.relayer.name);
        self.relayer.paused = is_paused;
    }

    pub fn set_name(&mut self, name: &str) {
        info!("Changing relayer name from {} to {}", self.relayer.name, name);
        self.relayer.name = name.to_string();
    }

    pub fn max_gas_price(&self) -> Option<GasPrice> {
        self.relayer.max_gas_price
    }

    pub fn set_max_gas_price(&mut self, max_gas_price: Option<GasPrice>) {
        info!("Setting max gas price to {:?} for relayer: {}", max_gas_price, self.relayer.name);
        self.relayer.max_gas_price = max_gas_price;
    }

    pub fn chain_id(&self) -> ChainId {
        self.relayer.chain_id
    }

    pub fn relayer_name(&self) -> &str {
        &self.relayer.name
    }

    /// Returns whether the wallet manager supports EIP-4844 blob transactions
    pub fn supports_blobs(&self) -> bool {
        self.evm_provider.supports_blobs()
    }

    fn within_gas_price_bounds(&self, gas: &GasPriceResult) -> bool {
        if let Some(max) = &self.max_gas_price() {
            let within_bounds = if self.relayer.eip_1559_enabled {
                max.into_u128() >= gas.max_fee.into_u128()
            } else {
                max.into_u128() >= gas.legacy_gas_price().into_u128()
            };

            if !within_bounds {
                info!(
                    "Gas price exceeds bounds for relayer: {}. Max: {}, Proposed: {}",
                    self.relayer.name,
                    max.into_u128(),
                    if self.relayer.eip_1559_enabled {
                        gas.max_fee.into_u128()
                    } else {
                        gas.legacy_gas_price().into_u128()
                    }
                );
            }

            return within_bounds;
        }

        true
    }

    pub fn blocks_every_ms(&self) -> u64 {
        self.evm_provider.blocks_every
    }

    pub fn in_confirmed_range(&self, elapsed: u64) -> bool {
        // 【08】确认数的“时间近似”：
        // - 这里的 confirmations 不是通过“最新区块号 - receipt.block_number”计算的真实确认数
        // - 而是用 `blocks_every_ms(配置的平均出块时间) * confirmations(配置确认数)` 得到一个时间阈值
        // - elapsed(距离 mined_at 的毫秒数) > threshold 即认为“已确认”
        //
        // 这是一种工程折中：不额外打 RPC 去读最新区块号，但代价是 confirmations 判断是近似值。
        let threshold = self.blocks_every_ms() * self.confirmations;
        let in_range = elapsed > threshold;
        if in_range {
            info!(
                "Transaction in confirmed range for relayer: {} - elapsed: {}ms, threshold: {}ms",
                self.relayer.name, elapsed, threshold
            );
        }
        in_range
    }

    pub async fn compute_gas_price_for_transaction(
        &self,
        transaction_speed: &TransactionSpeed,
        sent_last_with: Option<&GasPriceResult>,
    ) -> Result<GasPriceResult, SendTransactionGasPriceError> {
        info!(
            "Computing gas price for transaction with speed {:?} for relayer: {}",
            transaction_speed, self.relayer.name
        );

        let mut gas_price = {
            let gas_oracle = self.gas_oracle_cache.lock().await;
            gas_oracle
                .get_gas_price_for_speed(&self.relayer.chain_id, transaction_speed)
                .await
                .ok_or(SendTransactionGasPriceError::GasCalculationError)?
        };

        if let Some(sent_gas) = sent_last_with {
            info!("Adjusting gas price based on previous attempt for relayer: {}. Previous max_fee: {}, max_priority_fee: {}",
                self.relayer.name, sent_gas.max_fee.into_u128(), sent_gas.max_priority_fee.into_u128());

            // If we haven't escalated to SUPER speed yet, try to get the next speed level
            if transaction_speed != &TransactionSpeed::SUPER {
                if let Some(next_speed) = transaction_speed.next_speed() {
                    info!(
                        "Using speed escalation for relayer: {} from {:?} to {:?}",
                        self.relayer.name, transaction_speed, next_speed
                    );
                    // Get gas price for the next speed level
                    if let Some(escalated_gas_price) = {
                        let gas_oracle = self.gas_oracle_cache.lock().await;
                        gas_oracle
                            .get_gas_price_for_speed(&self.relayer.chain_id, &next_speed)
                            .await
                    } {
                        gas_price = escalated_gas_price;
                        info!(
                            "Escalated gas price for relayer: {} - max_fee: {}, max_priority_fee: {}",
                            self.relayer.name,
                            gas_price.max_fee.into_u128(),
                            gas_price.max_priority_fee.into_u128()
                        );
                    }
                }
            } else {
                // Already at SUPER speed, do small percentage bumps
                if gas_price.max_fee <= sent_gas.max_fee {
                    let old_max_fee = gas_price.max_fee;
                    gas_price.max_fee = sent_gas.max_fee + (sent_gas.max_fee / 20); // 5% bump
                    info!(
                        "Small bump max_fee for relayer: {} from {} to {} (5%)",
                        self.relayer.name,
                        old_max_fee.into_u128(),
                        gas_price.max_fee.into_u128()
                    );
                }

                if gas_price.max_priority_fee <= sent_gas.max_priority_fee {
                    let old_priority_fee = gas_price.max_priority_fee;
                    gas_price.max_priority_fee =
                        sent_gas.max_priority_fee + (sent_gas.max_priority_fee / 20); // 5% bump
                    info!(
                        "Small bump max_priority_fee for relayer: {} from {} to {} (5%)",
                        self.relayer.name,
                        old_priority_fee.into_u128(),
                        gas_price.max_priority_fee.into_u128()
                    );
                }
            }

            // Ensure we never send a transaction with lower or equal gas prices than previously sent
            if gas_price.max_fee <= sent_gas.max_fee {
                info!(
                    "Escalated max_fee {} is not higher than previously sent {}, using previous + small bump for relayer: {}",
                    gas_price.max_fee.into_u128(),
                    sent_gas.max_fee.into_u128(),
                    self.relayer.name
                );
                gas_price.max_fee = sent_gas.max_fee + (sent_gas.max_fee / 20); // 5% bump
            }

            if gas_price.max_priority_fee <= sent_gas.max_priority_fee {
                info!(
                    "Escalated max_priority_fee {} is not higher than previously sent {}, using previous + small bump for relayer: {}",
                    gas_price.max_priority_fee.into_u128(),
                    sent_gas.max_priority_fee.into_u128(),
                    self.relayer.name
                );
                gas_price.max_priority_fee =
                    sent_gas.max_priority_fee + (sent_gas.max_priority_fee / 20);
                // 5% bump
            }

            // Get SUPER speed gas price for cap calculation
            let super_gas_price = {
                let gas_oracle = self.gas_oracle_cache.lock().await;
                gas_oracle
                    .get_gas_price_for_speed(&self.relayer.chain_id, &TransactionSpeed::SUPER)
                    .await
            };

            if let Some(super_price) = super_gas_price {
                let max_allowed_max_fee =
                    super_price.max_fee.into_u128() * (self.max_gas_price_multiplier as u128);
                let max_allowed_priority_fee = super_price.max_priority_fee.into_u128()
                    * (self.max_gas_price_multiplier as u128);

                if gas_price.max_fee.into_u128() > max_allowed_max_fee {
                    info!(
                        "Gas price max_fee {} exceeds cap {} ({}x SUPER speed), capping for relayer: {}",
                        gas_price.max_fee.into_u128(),
                        max_allowed_max_fee,
                        self.max_gas_price_multiplier,
                        self.relayer.name
                    );
                    gas_price.max_fee = MaxFee::from(max_allowed_max_fee);
                }

                if gas_price.max_priority_fee.into_u128() > max_allowed_priority_fee {
                    info!(
                        "Gas price max_priority_fee {} exceeds cap {} ({}x SUPER speed), capping for relayer: {}",
                        gas_price.max_priority_fee.into_u128(),
                        max_allowed_priority_fee,
                        self.max_gas_price_multiplier,
                        self.relayer.name
                    );
                    gas_price.max_priority_fee = MaxPriorityFee::from(max_allowed_priority_fee);
                }
            }
        }

        info!(
            "Final gas price for relayer: {} - max_fee: {}, max_priority_fee: {}",
            self.relayer.name,
            gas_price.max_fee.into_u128(),
            gas_price.max_priority_fee.into_u128()
        );

        Ok(gas_price)
    }

    pub async fn compute_blob_gas_price_for_transaction(
        &self,
        transaction_speed: &TransactionSpeed,
        sent_last_with: &Option<BlobGasPriceResult>,
    ) -> Result<BlobGasPriceResult, SendTransactionGasPriceError> {
        info!(
            "Computing blob gas price for transaction with speed {:?} for relayer: {}",
            transaction_speed, self.relayer.name
        );

        let mut blob_gas_price = {
            let blob_gas_oracle = self.blob_oracle_cache.lock().await;
            blob_gas_oracle
                .get_blob_gas_price_for_speed(&self.relayer.chain_id, transaction_speed)
                .await
                .ok_or(SendTransactionGasPriceError::BlobGasCalculationError)?
        };

        if let Some(sent_blob_gas) = sent_last_with {
            info!("Adjusting blob gas price based on previous attempt for relayer: {}. Previous blob_gas_price: {}",
                self.relayer.name, sent_blob_gas.blob_gas_price);

            // If we haven't escalated to SUPER speed yet, try to get the next speed level
            if transaction_speed != &TransactionSpeed::SUPER {
                if let Some(next_speed) = transaction_speed.next_speed() {
                    info!(
                        "Using speed escalation for blob gas relayer: {} from {:?} to {:?}",
                        self.relayer.name, transaction_speed, next_speed
                    );
                    if let Some(escalated_blob_gas_price) = {
                        let blob_gas_oracle = self.blob_oracle_cache.lock().await;
                        blob_gas_oracle
                            .get_blob_gas_price_for_speed(&self.relayer.chain_id, &next_speed)
                            .await
                    } {
                        blob_gas_price = escalated_blob_gas_price;
                        info!(
                            "Escalated blob gas price for relayer: {} - blob_gas_price: {}, total_fee: {}",
                            self.relayer.name,
                            blob_gas_price.blob_gas_price,
                            blob_gas_price.total_fee_for_blob
                        );
                    }
                }
            } else {
                // Already at SUPER speed, do small percentage bumps
                if blob_gas_price.blob_gas_price < sent_blob_gas.blob_gas_price {
                    let old_blob_gas_price = blob_gas_price.blob_gas_price;
                    blob_gas_price.blob_gas_price =
                        sent_blob_gas.blob_gas_price + (sent_blob_gas.blob_gas_price / 20); // 5% bump
                    blob_gas_price.total_fee_for_blob =
                        blob_gas_price.blob_gas_price * BLOB_GAS_PER_BLOB;

                    info!(
                        "Small bump blob gas price for relayer: {} from {} to {} (5%), total_fee: {}",
                        self.relayer.name,
                        old_blob_gas_price,
                        blob_gas_price.blob_gas_price,
                        blob_gas_price.total_fee_for_blob
                    );
                }
            }

            // Ensure we never send a transaction with lower or equal blob gas price than previously sent
            if blob_gas_price.blob_gas_price <= sent_blob_gas.blob_gas_price {
                info!(
                    "Escalated blob gas price {} is not higher than previously sent {}, using previous + small bump for relayer: {}",
                    blob_gas_price.blob_gas_price,
                    sent_blob_gas.blob_gas_price,
                    self.relayer.name
                );
                blob_gas_price.blob_gas_price =
                    sent_blob_gas.blob_gas_price + (sent_blob_gas.blob_gas_price / 20); // 5% bump
                blob_gas_price.total_fee_for_blob =
                    blob_gas_price.blob_gas_price * BLOB_GAS_PER_BLOB;
            }

            // Get SUPER speed blob gas price for cap calculation
            let super_blob_gas_price = {
                let blob_gas_oracle = self.blob_oracle_cache.lock().await;
                blob_gas_oracle
                    .get_blob_gas_price_for_speed(&self.relayer.chain_id, &TransactionSpeed::SUPER)
                    .await
            };

            if let Some(super_price) = super_blob_gas_price {
                let max_allowed_blob_gas_price =
                    super_price.blob_gas_price * (self.max_gas_price_multiplier as u128);

                if blob_gas_price.blob_gas_price > max_allowed_blob_gas_price {
                    info!(
                        "Blob gas price {} exceeds cap {} ({}x SUPER speed), capping for relayer: {}",
                        blob_gas_price.blob_gas_price,
                        max_allowed_blob_gas_price,
                        self.max_gas_price_multiplier,
                        self.relayer.name
                    );
                    blob_gas_price.blob_gas_price = max_allowed_blob_gas_price;
                    blob_gas_price.total_fee_for_blob =
                        blob_gas_price.blob_gas_price * BLOB_GAS_PER_BLOB;
                }
            }
        }

        info!(
            "Final blob gas price for relayer: {} - blob_gas_price: {}, total_fee: {}",
            self.relayer.name, blob_gas_price.blob_gas_price, blob_gas_price.total_fee_for_blob
        );

        Ok(blob_gas_price)
    }

    pub async fn compute_tx_hash(
        &self,
        transaction: &TypedTransaction, // 入参：未签名的 typed tx（将被签名后计算最终 tx_hash）
    ) -> Result<TransactionHash, WalletError> {
        info!("Computing transaction hash for relayer: {}", self.relayer.name);

        let signature = self // 局部变量：对该 tx 的签名（与真正广播时相同签名域）
            .evm_provider
            .sign_transaction(&self.relayer, transaction)
            .await?;

        let hash = match transaction { // 局部变量：签名后的交易 hash（不同 typed tx 取 hash 的方式一致）
            TypedTransaction::Legacy(tx) => {
                let signed = tx.clone().into_signed(signature);
                *signed.hash()
            }
            TypedTransaction::Eip2930(tx) => {
                let signed = tx.clone().into_signed(signature);
                *signed.hash()
            }
            TypedTransaction::Eip1559(tx) => {
                let signed = tx.clone().into_signed(signature);
                *signed.hash()
            }
            TypedTransaction::Eip4844(tx) => {
                let signed = tx.clone().into_signed(signature);
                *signed.hash()
            }
            TypedTransaction::Eip7702(tx) => {
                let signed = tx.clone().into_signed(signature);
                *signed.hash()
            }
        };

        let tx_hash = TransactionHash::from_alloy_hash(&hash); // 局部变量：项目内部的 TransactionHash 封装
        info!("Computed transaction hash {} for relayer: {}", tx_hash, self.relayer.name);
        Ok(tx_hash)
    }

    pub async fn estimate_gas(
        &self,
        transaction_request: &TypedTransaction, // 入参：用于 estimate 的 typed tx（通常是临时高 gas_limit 版本）
        is_noop: bool, // 入参：是否 noop（noop 不加 20% buffer，避免过度膨胀）
    ) -> Result<GasLimit, RpcError<TransportErrorKind>> {
        info!(
            "Estimating gas for transaction (noop: {}) for relayer: {}",
            is_noop, self.relayer.name
        );

        let estimated_gas_result = self // 局部变量：RPC 返回的 gas 估算值（基础值）
            .evm_provider
            .estimate_gas(transaction_request, &self.relayer.address)
            .await
            .map_err(|e| {
                error!("Gas estimation failed for relayer {}: {:?}", self.relayer.name, e);
                e
            })?;

        if !is_noop {
            let estimated_gas = estimated_gas_result * 12 / 10; // 局部变量：在基础估算上加 20% buffer，减少 out of gas 风险
            info!(
                "Gas estimation for relayer: {} - base: {}, with 20% buffer: {}",
                self.relayer.name,
                estimated_gas_result.into_inner(),
                estimated_gas.into_inner()
            );
            return Ok(estimated_gas);
        }

        info!(
            "Gas estimation for noop transaction for relayer: {} - {}",
            self.relayer.name,
            estimated_gas_result.into_inner()
        );
        Ok(estimated_gas_result)
    }

    pub async fn send_transaction(
        &mut self,
        db: &mut PostgresClient, // 入参：数据库写入接口（用于写 sent/mined/failed/noop 等状态与审计）
        transaction: &mut Transaction, // 入参：要发送的交易对象（会被更新：gas_limit/hash/sent_with_gas/sent_at 等）
    ) -> Result<TransactionSentWithRelayer, TransactionQueueSendTransactionError> {
        // 【06】发送核心：构造 → 估gas → 签名 → 广播 → 落库（sent）
        //
        // 你可以把它当成“把一笔 Transaction 变成链上 tx_hash”的流水线：
        // - (a) 计算本次要用的 gas（可能是第一次发送，也可能是 gas bump 重发）
        // - (b) 可选 safe proxy：把目标调用包装进 Safe 的 execTransaction（此时 to/data/value 会被重写）
        // - (c) 估 gas_limit（必要时加 buffer/overhead）
        // - (d) 构造 TypedTransaction（legacy/eip1559/blob）
        // - (e) 调 `EvmProvider::send_transaction()` 做“签名+send_raw_transaction”，得到 tx_hash
        // - (f) 第一次发送会写 DB: status=INMEMPOOL + hash + sent_at（gas bump 重发通常不更新 DB，避免污染主记录）
        info!(
            "Preparing to send transaction {} for relayer: {} with speed {:?}",
            transaction.id, self.relayer.name, transaction.speed
        );

        info!("Sending transaction {:?} for relayer: {}", transaction, self.relayer.name);

        // 【06.1】计算 gas（并包含“递增策略”）：
        // - 如果 transaction.sent_with_gas 有值，说明之前发过（inmempool 阶段），这里会做 bump 或 speed escalation
        // - 如果没有值，说明第一次发送（pending 阶段）
        let gas_price = self // 局部变量：本次发送要使用的 gas 参数（可能基于上一次 sent_with_gas 做 bump）
            .compute_gas_price_for_transaction(
                &transaction.speed,
                transaction.sent_with_gas.as_ref(),
            )
            .await?;

        if !self.within_gas_price_bounds(&gas_price) {
            info!(
                "Transaction {} rejected - gas price too high for relayer: {}",
                transaction.id, self.relayer.name
            );
            return Err(TransactionQueueSendTransactionError::GasPriceTooHigh);
        }

        // 【06.2】safe proxy 分支：
        // - 如果该 relayer 配了 safe proxy，就把“原始交易”包装成 Safe.execTransaction
        // - 这会改变最终的 to/data，并且通常需要把 value 设为 0（真实 value 在 call data 里）
        let (final_to, final_data) = if let Some(safe_address) = self
            .safe_proxy_manager
            .get_safe_proxy_for_relayer(&self.relayer.address, transaction.chain_id)
        {
            // 局部变量：safe_address 表示该 relayer 对应的 Safe 合约地址（存在则走 Safe.execTransaction）
            info!(
                "Routing transaction {} through safe proxy {} for relayer: {}",
                transaction.id, safe_address, self.relayer.name
            );

            let safe_nonce = self // 局部变量：Safe 自己维护的 nonce（与链上交易 nonce 不同域）
                .safe_proxy_manager
                .get_safe_nonce(&self.evm_provider, &safe_address)
                .await?;

            let (safe_addr, safe_tx) = self
                .safe_proxy_manager
                .wrap_transaction_for_safe(
                    &self.relayer.address,
                    transaction.chain_id,
                    transaction.to,
                    transaction.value,
                    transaction.data.clone(),
                    safe_nonce,
                )
                .map_err(|e| {
                    TransactionQueueSendTransactionError::TransactionConversionError(e.to_string())
                })?;
            // 局部变量：safe_addr 是最终链上 to；safe_tx 是 Safe.execTransaction 的参数结构

            let safe_tx_hash = self
                .safe_proxy_manager
                .get_safe_transaction_hash(&safe_addr, &safe_tx, self.evm_provider.chain_id.u64())
                .map_err(|e| {
                    TransactionQueueSendTransactionError::TransactionConversionError(e.to_string())
                })?;
            // 局部变量：safe_tx_hash 是 Safe 内部交易 hash（需要对它做 personal_sign）

            let hash_hex = format!("0x{}", hex::encode(safe_tx_hash)); // 局部变量：签名用的 hex 字符串（带 0x）

            let signature =
                self.evm_provider.sign_text(&self.relayer, &hash_hex).await.map_err(|e| {
                    TransactionQueueSendTransactionError::TransactionConversionError(format!(
                        "Failed to sign safe transaction hash: {}",
                        e
                    ))
                })?;
            // 局部变量：signature 是对 safe_tx_hash 的 ECDSA 签名（用于 Safe.execTransaction 校验）

            // Encode the signature into bytes according to Safe's requirements
            // Safe signature format: r + s + v where v = recovery_id + 4
            let mut sig_bytes = Vec::with_capacity(65); // 局部变量：Safe 需要的签名字节 r+s+v
            sig_bytes.extend_from_slice(&signature.r().to_be_bytes::<32>());
            sig_bytes.extend_from_slice(&signature.s().to_be_bytes::<32>());
            // Safe requires v = recovery_id + 4 for ECDSA signatures
            let recovery_id = if signature.v() { 1u8 } else { 0u8 };
            sig_bytes.push(recovery_id + 4);
            let signatures = alloy::primitives::Bytes::from(sig_bytes); // 局部变量：最终传给 Safe 的 signatures 参数

            let safe_call_data = self
                .safe_proxy_manager
                .encode_safe_transaction(&safe_tx, signatures)
                .map_err(|e| {
                    TransactionQueueSendTransactionError::TransactionConversionError(e.to_string())
                })?;
            // 局部变量：safe_call_data 是最终链上交易 calldata（调用 Safe.execTransaction）

            (safe_addr, TransactionData::new(safe_call_data))
        } else {
            (transaction.to, transaction.data.clone())
        };

        let mut working_transaction = transaction.clone(); // 局部变量：工作副本（用于重写 to/data/value 等，不直接破坏原对象）
        working_transaction.to = final_to;
        working_transaction.data = final_data;

        // If using safe proxy, the transaction value should be 0 because the ETH transfer
        // amount is encoded in the execTransaction call data, not in the transaction value
        if self
            .safe_proxy_manager
            .get_safe_proxy_for_relayer(&self.relayer.address, transaction.chain_id)
            .is_some()
        {
            working_transaction.value = TransactionValue::zero();
        }

        // 【06.3】估 gas_limit：
        // 先用一个“临时较高 gas_limit”的 typed tx 去做 estimate_gas，避免因为 gas_limit 太低导致估算失败。
        let temp_gas_limit = GasLimit::new(10_000_000); // 局部变量：估算阶段用的临时高 gas_limit，避免 estimate 因 gas_limit 太低而失败

        let temp_transaction_request = if working_transaction.is_blob_transaction() {
            // 局部变量：用于估 gas 的 typed tx（blob 版本）
            info!(
                "Creating blob transaction for gas estimation for relayer: {}",
                self.relayer.name
            );
            let blob_gas_price = self
                .compute_blob_gas_price_for_transaction(
                    &working_transaction.speed,
                    &working_transaction.sent_with_blob_gas,
                )
                .await?;
            working_transaction
                .to_blob_typed_transaction_with_gas_limit(
                    Some(&gas_price),
                    Some(&blob_gas_price),
                    Some(temp_gas_limit),
                )
                .map_err(|e| {
                    TransactionQueueSendTransactionError::TransactionConversionError(e.to_string())
                })?
        } else if self.is_legacy_transactions() {
            // 局部变量：用于估 gas 的 typed tx（legacy 版本）
            info!(
                "Creating legacy transaction for gas estimation for relayer: {}",
                self.relayer.name
            );
            working_transaction
                .to_legacy_typed_transaction_with_gas_limit(Some(&gas_price), Some(temp_gas_limit))
                .map_err(|e| {
                    TransactionQueueSendTransactionError::TransactionConversionError(e.to_string())
                })?
        } else {
            // 局部变量：用于估 gas 的 typed tx（EIP-1559 版本）
            info!(
                "Creating EIP-1559 transaction for gas estimation for relayer: {}",
                self.relayer.name
            );
            working_transaction
                .to_eip1559_typed_transaction_with_gas_limit(Some(&gas_price), Some(temp_gas_limit))
                .map_err(|e| {
                    TransactionQueueSendTransactionError::TransactionConversionError(e.to_string())
                })?
        };

        // 如果入队时（add_transaction）已经估过 gas_limit，就沿用；否则这里再估一次。
        let mut estimated_gas_limit = if let Some(gas_limit) = transaction.gas_limit {
            gas_limit
        } else {
            self.estimate_gas(&temp_transaction_request, working_transaction.is_noop)
                .await
                .map_err(TransactionQueueSendTransactionError::TransactionEstimateGasError)?
        };
        // 局部变量：estimated_gas_limit 是本次发送最终采用的 gas_limit（可能复用入队阶段的估算，也可能现场再估一次）

        if self
            .safe_proxy_manager
            .get_safe_proxy_for_relayer(&self.relayer.address, transaction.chain_id)
            .is_some()
        {
            let original_estimate = estimated_gas_limit; // 局部变量：记录未加 Safe overhead 前的估算值（仅用于日志）

            // Safe proxy gas overhead calculation:
            // Test data shows: Failed at 25k and 37k gas, succeeded at 65k gas
            // Safe execTransaction overhead includes:
            // - Signature verification (~5-15k gas per signature)
            // - Safe contract state checks (~5-10k gas)
            // - Payment/refund logic (~5-10k gas)
            // - Event emission (~5k gas)
            // Total overhead: ~20-40k gas minimum

            // Add 45k gas overhead to base estimate to be safe and cater for the overhead
            let safe_overhead = GasLimit::new(45_000); // 局部变量：Safe 调用的额外 gas 开销预留
            estimated_gas_limit = estimated_gas_limit + safe_overhead;

            info!(
                "Applied Safe proxy gas overhead for relayer: {} - original: {}, overhead: {}, final: {}",
                self.relayer.name,
                original_estimate.into_inner(),
                safe_overhead.into_inner(),
                estimated_gas_limit.into_inner()
            );
        }

        working_transaction.gas_limit = Some(estimated_gas_limit);
        transaction.gas_limit = Some(estimated_gas_limit);

        // 【06.4】构造最终 TypedTransaction：决定用 legacy / eip1559 / blob，并填入 gas 参数与 gas_limit
        let (transaction_request, sent_with_blob_gas): (
            TypedTransaction,
            Option<BlobGasPriceResult>,
        ) = if working_transaction.is_blob_transaction() {
            // 局部变量：transaction_request 为最终要广播的 typed tx（blob）；sent_with_blob_gas 记录本次 blob gas 参数快照
            info!("Creating final blob transaction for relayer: {}", self.relayer.name);
            let blob_gas_price = self
                .compute_blob_gas_price_for_transaction(
                    &working_transaction.speed,
                    &working_transaction.sent_with_blob_gas,
                )
                .await?;
            let tx_request = working_transaction
                .to_blob_typed_transaction_with_gas_limit(
                    Some(&gas_price),
                    Some(&blob_gas_price),
                    Some(estimated_gas_limit),
                )
                .map_err(|e| {
                    TransactionQueueSendTransactionError::TransactionConversionError(e.to_string())
                })?;
            (tx_request, Some(blob_gas_price))
        } else if self.is_legacy_transactions() {
            // 局部变量：transaction_request 为最终要广播的 typed tx（legacy）
            info!("Creating final legacy transaction for relayer: {}", self.relayer.name);
            let tx_request = working_transaction
                .to_legacy_typed_transaction_with_gas_limit(
                    Some(&gas_price),
                    Some(estimated_gas_limit),
                )
                .map_err(|e| {
                    TransactionQueueSendTransactionError::TransactionConversionError(e.to_string())
                })?;
            (tx_request, None)
        } else {
            // 局部变量：transaction_request 为最终要广播的 typed tx（EIP-1559）
            info!("Creating final EIP-1559 transaction for relayer: {}", self.relayer.name);
            let tx_request = working_transaction
                .to_eip1559_typed_transaction_with_gas_limit(
                    Some(&gas_price),
                    Some(estimated_gas_limit),
                )
                .map_err(|e| {
                    TransactionQueueSendTransactionError::TransactionConversionError(e.to_string())
                })?;
            (tx_request, None)
        };
        info!(
            "Set gas limit {} for transaction {} on relayer: {}",
            estimated_gas_limit.into_inner(),
            transaction.id,
            self.relayer.name
        );

        info!(
            "Sending transaction {:?} to network for relayer: {}",
            transaction_request, self.relayer.name
        );

        // 【06.5】签名 + 广播（真正的 eth_sendRawTransaction）：
        // 这一步成功返回 tx_hash，后续 receipt 轮询会靠它推进状态（见【08】）。
        let transaction_hash = self // 局部变量：RPC 返回的 tx_hash（广播成功的凭证，不等于已出块）
            .evm_provider
            .send_transaction(&self.relayer, transaction_request)
            .await
            .map_err(TransactionQueueSendTransactionError::TransactionSendError)?;

        let transaction_sent = TransactionSentWithRelayer { // 局部变量：把发送结果打包（队列推进与日志都用它）
            id: transaction.id,
            hash: transaction_hash,
            sent_with_gas: gas_price,
            sent_with_blob_gas,
        };

        info!(
            "Transaction {} sent successfully with hash {} for relayer: {}",
            transaction_sent.id, transaction_sent.hash, self.relayer.name
        );

        // 【08】落库策略：
        // - 第一次发送（sent_with_gas is None）：写 `transaction_sent()`，把状态推到 INMEMPOOL
        // - noop 更新：写 `update_transaction_noop()`，同步 to/value/data
        // - gas bump 重发：通常不 UPDATE 主表（避免把“最新 hash”来回覆盖），只在内存里继续追踪 active tx
        if transaction.sent_with_gas.is_none() || transaction.is_noop {
            info!(
                "Updating database for sent transaction {} on relayer: {}",
                transaction.id, self.relayer.name
            );
            if transaction.sent_with_gas.is_none() {
                db.transaction_sent(
                    &transaction_sent.id,
                    &transaction_sent.hash,
                    &transaction_sent.sent_with_gas,
                    transaction_sent.sent_with_blob_gas.as_ref(),
                    self.is_legacy_transactions(),
                )
                .await?;
            } else if transaction.is_noop {
                db.update_transaction_noop(&transaction.id, &transaction.to).await?;
            }
        } else {
            info!(
                "Skipping DB update for gas bump transaction {} on relayer: {}",
                transaction.id, self.relayer.name
            );
        }

        info!(
            "Successfully processed transaction {} for relayer: {}",
            transaction.id, self.relayer.name
        );
        Ok(transaction_sent)
    }

    pub async fn get_receipt(
        &mut self,
        transaction_hash: &TransactionHash, // 入参：要查询的链上 tx_hash（通常来自 INMEMPOOL active tx）
    ) -> Result<Option<AnyTransactionReceipt>, RpcError<TransportErrorKind>> {
        // 【08】receipt 查询：
        // - None：说明交易还在 mempool（或被丢弃/未传播到该 RPC 视角）
        // - Some(receipt)：说明交易已出块，receipt.status 决定执行成功/失败（但两者都属于“已出 receipt”阶段）
        info!(
            "Getting receipt for transaction hash {} on relayer: {}",
            transaction_hash, self.relayer.name
        );
        let receipt = self.evm_provider.get_receipt(transaction_hash).await?;

        if receipt.is_some() {
            info!(
                "Receipt found for transaction hash {} on relayer: {}",
                transaction_hash, self.relayer.name
            );
        } else {
            info!(
                "No receipt found for transaction hash {} on relayer: {}",
                transaction_hash, self.relayer.name
            );
        }

        Ok(receipt)
    }

    pub async fn get_nonce(&self) -> Result<TransactionNonce, RpcError<TransportErrorKind>> {
        // 【04】从链上读取当前 relayer 地址的 pending nonce（包含 mempool 未出块交易）
        // - worker 用它来做“nonce 对齐/自愈”
        // - 返回值是下一笔可用 nonce（链视角）
        let nonce = self // 局部变量：链上 pending nonce（from 地址的“下一笔可用 nonce”）
            .evm_provider
            .get_nonce_from_address(&self.relay_address())
            .await?;

        Ok(nonce)
    }

    pub async fn get_balance(
        &self,
    ) -> Result<alloy::primitives::U256, RpcError<TransportErrorKind>> {
        // 【06】发送前的余额校验/估算可能会用到：
        // 这里读取 relayer 地址的 native token 余额（用于支付 gas + value）
        let address = self.relay_address(); // 局部变量：要查询余额的地址（relayer 的 from 地址）
        self.evm_provider.get_balance(&address).await
    }

    pub async fn update_pending_transaction_nonce(
        &self,
        transaction_id: &TransactionId, // 入参：要更新的交易 id（通常是 pending 队头那笔）
        new_nonce: TransactionNonce, // 入参：要写入的新 nonce（nonce 自愈后继续尝试发送）
    ) {
        // 【04】只更新内存队列里的 nonce（DB 也需要同步更新：见 `db/write.rs::transaction_update_nonce`）
        let mut pending = self.pending_transactions.lock().await; // 局部变量：pending 队列的可变锁
        if let Some(transaction) = pending.iter_mut().find(|tx| tx.id == *transaction_id) {
            // 局部变量：命中的 pending transaction（可变引用）
            transaction.nonce = new_nonce; // 写入新 nonce（保持队列与 NonceManager 对齐）
        }
    }

    pub async fn update_inmempool_transaction_nonce(
        &self,
        transaction_id: &TransactionId, // 入参：要更新的交易 id（可能是 original 或 competitor）
        new_nonce: TransactionNonce, // 入参：新 nonce（用于修复“nonce too low/used”等同步问题）
    ) {
        // 【04】【07】inmempool 队列元素是 `CompetitiveTransaction`，所以这里先定位“哪个竞争对包含该 id”，再更新对应那笔的 nonce。
        let mut inmempool = self.inmempool_transactions.lock().await; // 局部变量：inmempool 竞争对队列的可变锁
        if let Some(competitive_tx) =
            inmempool.iter_mut().find(|ctx| ctx.get_transaction_by_id(transaction_id).is_some())
        {
            // 局部变量：命中的竞争对（包含 original/competitor）
            if let Some(transaction) = competitive_tx.get_transaction_by_id_mut(transaction_id) {
                // 局部变量：命中的那笔 transaction（可变引用）
                transaction.nonce = new_nonce; // 写入新 nonce
            }
        }
    }
}
