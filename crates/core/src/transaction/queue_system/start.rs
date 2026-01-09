use std::{collections::VecDeque, sync::Arc};

use thiserror::Error;
use tokio::sync::Mutex;
use tracing::{error, info, warn};

use super::{transactions_queues::TransactionsQueues, types::TransactionRelayerSetup};
use crate::transaction::queue_system::types::{
    CompetitionType, CompetitiveTransaction, ProcessInmempoolTransactionError,
    ProcessMinedTransactionError, ProcessPendingTransactionError,
};
use crate::webhooks::WebhookManager;
use crate::{
    gas::{BlobGasOracleCache, GasOracleCache},
    postgres::{PostgresClient, PostgresConnectionError, PostgresError},
    provider::{find_provider_for_chain_id, EvmProvider},
    relayer::{Relayer, RelayerId},
    safe_proxy::SafeProxyManager,
    shared::{
        cache::Cache,
        common_types::{PagingContext, WalletOrProviderError},
        utils::sleep_ms,
    },
    shutdown::subscribe_to_shutdown,
    transaction::types::{Transaction, TransactionStatus},
};

// 教程导读序号对照：
// 【01】状态机总览（PENDING → INMEMPOOL → MINED → CONFIRMED / FAILED / EXPIRED 等）
// 【02】启动与队列重建（从 DB repopulate 到内存队列 + 启动后台循环）
// 【03】多实例/租约（重要：当前实现是“单进程内存队列”，跨实例需要额外分布式协调）
// 【07】同 nonce 竞争（cancel / replace）
//
// 这一文件的核心价值：回答“worker 怎么跑起来、从哪里读任务、循环节奏是什么？”。
// - 启动时：`startup_transactions_queues()` 会从数据库把历史状态恢复进内存队列（见本文件下半部分）。
// - 运行时：每个 relayer 启 3 个无限循环，分别推进 pending / inmempool / mined 三个队列。
//
// ⚠️【03】多实例特别注意：
// - 这里的循环只对“本进程内”的队列负责；如果你把服务水平扩展成 N 个实例，每个实例都会各自启动循环，
//   并且都可能从 DB 重建出同一批 PENDING/INMEMPOOL/MINED，然后重复发送/重复 bump/重复确认。
// - 本仓库当前代码里没有看到“租约/claim/分布式锁/for update skip locked/advisory lock”等跨实例互斥实现。
//   因此：**严格意义上不具备多实例下对同一 relayer 地址的单写者保证**。
// - 你在导读文件里会看到一段“需要补的租约层应该放哪里、如何与 nonce 发号绑定”的建议。

pub async fn spawn_processing_tasks_for_relayer(
    transaction_queue: Arc<Mutex<TransactionsQueues>>,
    relayer_id: &RelayerId,
) {
    // 【02.2】为“同一个 relayer”启动 3 条后台循环：
    // - pending：负责真正“发交易/广播”，把 PENDING 推到 INMEMPOOL
    // - inmempool：负责 receipt 轮询、gas bump、以及同 nonce 竞争的 winner/loser 结算
    // - mined：负责等待 confirmations，把 MINED 推到 CONFIRMED
    //
    // 这里的 3 条循环都是 `tokio::spawn` 的异步任务：它们共享同一个 `TransactionsQueues`（Arc<Mutex<..>>）。
    // 这意味着：**同一进程内**对队列的访问是互斥串行的（锁住 `TransactionsQueues`），避免数据竞争。
    let queue_clone_pending = transaction_queue.clone(); // 局部变量：给 pending 循环用的队列句柄（Arc clone，指向同一个队列系统）
    let relayer_id_pending = *relayer_id; // 局部变量：把引用解引用成 Copy 值，便于 move 进 tokio task
    tokio::spawn(async move {
        continuously_process_pending_transactions(queue_clone_pending, &relayer_id_pending).await;
    });

    let queue_clone_inmempool = transaction_queue.clone(); // 局部变量：给 inmempool 循环用的队列句柄
    let relayer_id_inmempool = *relayer_id; // 局部变量：inmempool 循环的 relayer_id（Copy）
    tokio::spawn(async move {
        continuously_process_inmempool_transactions(queue_clone_inmempool, &relayer_id_inmempool)
            .await;
    });

    let queue_clone_mined = transaction_queue.clone(); // 局部变量：给 mined 循环用的队列句柄
    let relayer_id_mined = *relayer_id; // 局部变量：mined 循环的 relayer_id（Copy）
    tokio::spawn(async move {
        continuously_process_mined_transactions(queue_clone_mined, &relayer_id_mined).await;
    });
}

/// Spawns background processing tasks for all transaction queues.
async fn spawn_processing_tasks(transaction_queue: Arc<Mutex<TransactionsQueues>>) {
    // 【02.1】启动时为所有 relayer 启动后台循环。
    // relayer 列表来自：`startup_transactions_queues()` 从数据库 load 出来的 relayers。
    let relay_ids: Vec<RelayerId> = {
        // 局部变量：当前队列系统里已加载的全部 relayer_id（keys）
        // - 这里短暂持锁，只为了把 keys clone 出来；避免后续 spawn 时长期占用 mutex
        transaction_queue.lock().await.queues.keys().cloned().collect()
    };

    for relayer_id in relay_ids {
        spawn_processing_tasks_for_relayer(transaction_queue.clone(), &relayer_id).await;
    }
}

/// Pauses processing for the specified duration.
async fn processes_next_break(process_again_after_ms: &u64) {
    // 入参：建议 sleep 的毫秒数（来自 ProcessResult::process_again_after）
    // 作用：控制循环节奏，避免“空转+打爆 DB/RPC”
    sleep_ms(process_again_after_ms).await
}

/// Continuously processes pending transactions for a specific relayer.
///
/// Runs in an infinite loop, processing one pending transaction at a time
/// and waiting for the specified delay between iterations.
async fn continuously_process_pending_transactions(
    queue: Arc<Mutex<TransactionsQueues>>,
    relayer_id: &RelayerId,
) {
    let mut shutdown_rx = subscribe_to_shutdown();

    loop {
        tokio::select! {
            _ = shutdown_rx.recv() => {
                info!("Shutdown signal received, stopping pending queue for relayer {}", relayer_id);
                break;
            }
            result = async {
                let mut tq = queue.lock().await;
                tq.process_single_pending(relayer_id).await
            } => {
                match result {
                    Ok(result) => {
                        // 【02.3】`ProcessResult` 里带了一个“建议多久后再跑一次”的 delay（毫秒）。
                        // - 没有任务时一般是很短的 sleep（默认 10ms）
                        // - 某些状态（例如 GasPriceTooHigh/RelayerPaused）会返回更长的 sleep，避免空转/打爆 RPC
                        // info!("PENDING: {:?}", result);
                        processes_next_break(&result.process_again_after).await;
                    }
                    Err(e) => {
                        match e {
                            ProcessPendingTransactionError::RelayerTransactionsQueueNotFound(_) => {
                                // the queue has been deleted so kill out the loop
                                info!(
                                    "Relayer id {} has been deleted stopping the pending queue for it",
                                    relayer_id
                                );
                                break;
                            }
                            _ => {
                                error!("Relayer id {} - PENDING QUEUE ERROR: {}", relayer_id, e)
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Continuously processes in-mempool transactions for a specific relayer.
///
/// Runs in an infinite loop, processing one in-mempool transaction at a time
/// and waiting for the specified delay between iterations.
async fn continuously_process_inmempool_transactions(
    queue: Arc<Mutex<TransactionsQueues>>,
    relayer_id: &RelayerId,
) {
    let mut shutdown_rx = subscribe_to_shutdown();

    loop {
        tokio::select! {
            _ = shutdown_rx.recv() => {
                info!("Shutdown signal received, stopping inmempool queue for relayer {}", relayer_id);
                break;
            }
            result = async {
                let mut tq = queue.lock().await;
                tq.process_single_inmempool(relayer_id).await
            } => {
                match result {
                    Ok(result) => {
                        // 【02.3】同上：根据 `process_again_after` 控制循环节奏，避免对 receipt 查询过于频繁。
                        // info!("INMEMPOOL: {:?}", result);
                        processes_next_break(&result.process_again_after).await;
                    }
                    Err(e) => {
                        match e {
                            ProcessInmempoolTransactionError::RelayerTransactionsQueueNotFound(_) => {
                                // the queue has been deleted so kill out the loop
                                info!(
                                    "Relayer id {} has been deleted stopping the inmempool queue for it",
                                    relayer_id
                                );
                                break;
                            }
                            _ => {
                                error!("Relayer id {} - INMEMPOOL QUEUE ERROR: {}", relayer_id, e)
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Continuously processes mined transactions for a specific relayer.
///
/// Runs in an infinite loop, processing one mined transaction at a time
/// to check for confirmations and waiting for the specified delay between iterations.
async fn continuously_process_mined_transactions(
    queue: Arc<Mutex<TransactionsQueues>>,
    relayer_id: &RelayerId,
) {
    let mut shutdown_rx = subscribe_to_shutdown();

    loop {
        tokio::select! {
            _ = shutdown_rx.recv() => {
                info!("Shutdown signal received, stopping mined queue for relayer {}", relayer_id);
                break;
            }
            result = async {
                let mut tq = queue.lock().await;
                tq.process_single_mined(relayer_id).await
            } => {
                match result {
                    Ok(result) => {
                        // 【02.3】同上：MINED 队列主要在等待 confirmations，因此循环间隔通常不需要很短。
                        // info!("MINED: {:?}", result);
                        processes_next_break(&result.process_again_after).await;
                    }
                    Err(e) => {
                        match e {
                            ProcessMinedTransactionError::RelayerTransactionsQueueNotFound(_) => {
                                // the queue has been deleted so kill out the loop
                                info!(
                                    "Relayer id {} has been deleted stopping the mined queue for it",
                                    relayer_id
                                );
                                break;
                            }
                            _ => {
                                error!("Relayer id {} - MINED QUEUE ERROR: {}", relayer_id, e)
                            }
                        }
                    }
                }
            }
        }
    }
}

#[derive(Error, Debug)]
pub enum RepopulateTransactionsQueueError {
    #[error("Failed to load transactions with status {0} for relayer {1} from database: {1}")]
    CouldNotGetTransactionsByStatusFromDatabase(TransactionStatus, RelayerId, PostgresError),
}

/// Repopulates a transaction queue from the database for a specific status.
///
/// Loads all transactions with the given status for a relayer from the database,
/// maintaining their nonce order in the queue.
async fn repopulate_transaction_queue(
    db: &PostgresClient, // 入参：数据库客户端（用于分页查询交易记录）
    relayer_id: &RelayerId, // 入参：要重建哪个 relayer 的队列
    status: &TransactionStatus, // 入参：要重建哪一种状态的队列（PENDING / INMEMPOOL / MINED）
) -> Result<VecDeque<Transaction>, RepopulateTransactionsQueueError> {
    // 【02.4】“队列重建”的第一步：按 status 从 DB 全量拉取交易，按 nonce 排序后塞回内存队列。
    //
    // - 这里用分页（limit=1000）把全量数据拉完；
    // - `get_transactions_by_status_for_relayer()` 在 SQL 里 `ORDER BY nonce ASC`，保证按 nonce 顺序入队；
    // - 这一步只解决“单实例重启恢复”，并不解决“多实例互斥处理”（见【03】）。
    let mut transactions_queue: VecDeque<Transaction> = VecDeque::new(); // 局部变量：重建出来的内存队列（按 nonce 顺序 push_back）
    let mut paging_context = PagingContext::new(1000, 0); // 局部变量：分页游标（limit=1000，offset 从 0 开始）
    loop {
        let results = db // 局部变量：一次分页查询结果（items + next/prev）
            .get_transactions_by_status_for_relayer(relayer_id, status, &paging_context)
            .await
            .map_err(|e| {
                RepopulateTransactionsQueueError::CouldNotGetTransactionsByStatusFromDatabase(
                    *status,
                    *relayer_id,
                    e,
                )
            })?;

        let result_count = results.items.len(); // 局部变量：本页返回条数（用于计算下一页 offset）

        for item in results.items {
            // as this will come back as 0,1,2,3,4 we push back each time as ordered by nonce
            transactions_queue.push_back(item) // 逐条塞回队列尾部（SQL 已按 nonce asc 排序）
        }

        let next = paging_context.next(result_count); // 局部变量：如果还有下一页，计算新的 paging_context
        match next {
            Some(next) => paging_context = next,
            None => break,
        }
    }

    Ok(transactions_queue)
}

/// Reconstructs competitive transactions from the database for inmempool status.
///
/// This function handles the complex logic of rebuilding the competitive transaction
/// structure from individual database records by:
/// 1. Loading all INMEMPOOL transactions
/// 2. Identifying competitions via cancelled_by_transaction_id linkage
/// 3. Determining competition type based on transaction content
/// 4. Building proper CompetitiveTransaction objects
async fn repopulate_competitive_transaction_queue(
    db: &PostgresClient, // 入参：数据库客户端（用于加载 INMEMPOOL 状态的交易）
    relayer_id: &RelayerId, // 入参：要重建哪个 relayer 的 INMEMPOOL 队列（含竞争关系）
) -> Result<VecDeque<CompetitiveTransaction>, RepopulateTransactionsQueueError> {
    // 【02.5】【07】INMEMPOOL 队列的重建更复杂，因为存在“同 nonce 竞争”（cancel/replace）：
    // - DB 里会有两条交易记录：original + competitor
    // - 通过 `cancelled_by_transaction_id` 把 original 连接到 competitor
    // - 重建时把两条记录组合成 `CompetitiveTransaction { original, competitive: Some(..) }`
    //
    // 这保证了“重启后仍能继续跟踪竞争结果”（谁被矿工打包），否则会丢失竞争上下文。
    // Load all INMEMPOOL transactions
    let inmempool_transactions = // 局部变量：DB 中所有 INMEMPOOL 交易（包含 original 与 competitor 的两条记录）
        repopulate_transaction_queue(db, relayer_id, &TransactionStatus::INMEMPOOL).await?;

    let mut competitive_queue: VecDeque<CompetitiveTransaction> = VecDeque::new(); // 局部变量：重建后的“竞争对队列”
    let mut processed_transaction_ids = std::collections::HashSet::new(); // 局部变量：避免重复处理同一条记录（original 与 competitor 都会被标记）

    for transaction in &inmempool_transactions {
        // Skip if we already processed this transaction as part of a competition
        if processed_transaction_ids.contains(&transaction.id) {
            continue;
        }

        // Check if this transaction has a competitor
        if let Some(cancel_tx_id) = &transaction.cancelled_by_transaction_id { // original 记录里指向 competitor 的 id
            // This is an original transaction with a competitor
            // Find the competitor transaction
            if let Some(competitor) = // 局部变量：通过 id 在列表里找到 competitor 的那条交易记录
                inmempool_transactions.iter().find(|tx| tx.id == *cancel_tx_id)
            {
                // Determine competition type based on transaction content
                let is_empty_data = competitor.data.clone().into_inner().is_empty(); // 局部变量：competitor 是否为空 calldata（辅助判断 cancel/replace）
                let competition_type = // 局部变量：竞争类型（Cancel 或 Replace）
                    if competitor.is_noop || (competitor.value.is_zero() && is_empty_data) {
                        CompetitionType::Cancel
                    } else {
                        CompetitionType::Replace
                    };

                // Create competitive transaction with original and competitor
                let mut comp_tx = CompetitiveTransaction::new(transaction.clone()); // 局部变量：先以 original 构造竞争对
                comp_tx.add_competitor(competitor.clone(), competition_type.clone());

                competitive_queue.push_back(comp_tx);

                // Mark both transactions as processed
                processed_transaction_ids.insert(transaction.id); // 标记 original 已处理
                processed_transaction_ids.insert(competitor.id); // 标记 competitor 已处理

                info!("Reconstructed competitive transaction: original {} with competitor {} (type: {:?})",
                    transaction.id, competitor.id, competition_type);
            } else {
                warn!("Transaction {} has cancelled_by_transaction_id {} but competitor not found in INMEMPOOL",
                    transaction.id, cancel_tx_id);

                // Add as single transaction since competitor not found
                competitive_queue.push_back(CompetitiveTransaction::new(transaction.clone()));
                processed_transaction_ids.insert(transaction.id);
            }
        } else {
            // Check if this transaction is a competitor for another transaction
            let is_competitor = inmempool_transactions // 局部变量：判断当前记录是否是别人的 competitor（如果是，则不要单独入队）
                .iter()
                .any(|tx| tx.cancelled_by_transaction_id.as_ref() == Some(&transaction.id));

            if !is_competitor {
                // This is a standalone transaction with no competition
                competitive_queue.push_back(CompetitiveTransaction::new(transaction.clone()));
                processed_transaction_ids.insert(transaction.id);
            }
            // If it is a competitor, it will be processed when we encounter the original
        }
    }

    info!(
        "Reconstructed {} competitive transactions for relayer {}",
        competitive_queue.len(),
        relayer_id
    );

    Ok(competitive_queue)
}

/// Loads all relayers from the database.
async fn load_relayers(
    db: &PostgresClient, // 入参：数据库客户端（用于分页读取 relayers）
) -> Result<Vec<Relayer>, PostgresError> {
    // 【02.2】启动时必须“全量 load relayers”：
    // - 因为内存队列以 relayer 为单位构建（每个 relayer 一套 Pending/Inmempool/Mined worker）
    // - 这里同样用分页避免一次性拉太多
    let mut relayers: Vec<Relayer> = Vec::new(); // 局部变量：累计结果（最终返回）
    let mut paging_context = PagingContext::new(1000, 0); // 局部变量：分页游标（limit=1000，offset 从 0 开始）
    loop {
        let results = db.get_relayers(&paging_context).await?; // 局部变量：一页 relayers

        let result_count = results.items.len(); // 局部变量：本页条数（用于计算下一页）

        for item in results.items {
            relayers.push(item) // 逐条加入结果集
        }

        let next = paging_context.next(result_count); // 局部变量：下一页 paging_context（如果还有）
        match next {
            Some(next) => paging_context = next,
            None => break,
        }
    }

    Ok(relayers)
}

/// Imports private keys as relayers during startup
async fn import_private_keys_as_relayers(
    db: &PostgresClient, // 入参：数据库客户端（用于 create_relayer / get_relayer_by_address）
    providers: &Vec<EvmProvider>, // 入参：provider 列表（按 chain_id 找到对应链，并调用 get_address）
    network_configs: &Vec<crate::yaml::NetworkSetupConfig>, // 入参：yaml 网络配置（决定哪些链启用、以及其 signing_provider）
    global_signing_provider: Option<&crate::yaml::SigningProvider>, // 入参：全局 signing_provider（当 network 未配置时兜底）
) -> Result<(), StartTransactionsQueuesError> {
    use crate::relayer::CreateRelayerMode;

    // 【02.0】这是一个“可选的启动辅助能力”：
    // - 如果 yaml 里配置了 `private_keys`，启动时会自动把这些私钥导入 DB，变成 relayers
    // - 导入成功后，后续的 load_relayers/队列重建会自动把它们纳入 worker 管理
    //
    // ⚠️【03】多实例注意：
    // - 这个导入过程只保证“写 DB 的幂等性”（同地址已存在就跳过），
    // - 并不保证多实例下不会重复启动同一 relayer 的队列 worker（那是租约/claim 层要解决的问题）。
    for config in network_configs {
        // 局部变量：当前网络配置（包含 name/chain_id/signing_provider 等）

        // Find provider for this network（必须存在才能查询地址/后续发交易）
        let provider = match find_provider_for_chain_id(providers, &config.chain_id).await {
            Some(p) => p,
            None => {
                warn!("No provider found for chain {} during private key import", config.chain_id);
                continue;
            }
        };

        // Determine which signing provider to use (network-level or global)
        // 局部变量：本网络最终使用的 signing_provider（优先网络级，其次全局兜底）
        let signing_provider = if let Some(ref signing_key) = config.signing_provider {
            signing_key // 网络级配置
        } else if let Some(global_provider) = global_signing_provider {
            global_provider // 全局兜底配置
        } else {
            // No signing provider configured for this network, skip
            continue; // 没配置签名来源，无法导入
        };

        // Check if this signing provider has private keys
        // 局部变量：要导入的私钥列表（如果为空/未配置，则跳过）
        if let Some(ref private_keys) = signing_provider.private_keys {
            info!(
                "Importing {} private keys as relayers for network {} (chain_id: {})",
                private_keys.len(),
                config.name,
                config.chain_id
            );

            let mut imported_relayers = Vec::new(); // 局部变量：记录本轮导入成功的 (relayer_id, address)，用于日志输出

            for (index, _private_key_config) in private_keys.iter().enumerate() {
                // 局部变量：为导入的 relayer 生成一个可读名字（networkName + pkIndex）
                let relayer_name = format!("{}-pk-{}", config.name, index);

                // Use negative wallet indexes for private keys to avoid conflicts with mnemonic wallets
                // Private key index 0 becomes wallet_index -1, index 1 becomes -2, etc.
                let private_key_wallet_index = -((index + 1) as i32); // 局部变量：负数 wallet_index（用来区分 mnemonic 派生的钱包）
                match provider.get_address(index as u32).await {
                    Ok(address) => {
                        // 局部变量：该私钥对应的链上地址（用于查重、以及最终作为 relayer.from）

                        // Check if a relayer with this address already exists on this chain
                        if let Ok(Some(existing_relayer)) =
                            db.get_relayer_by_address(&address, &config.chain_id).await
                        {
                            info!("Relayer for private key {} already exists on chain {} with address {} (relayer_id: {}), skipping import", 
                                  index, config.chain_id, address, existing_relayer.id);
                            continue;
                        }
                    }
                    Err(e) => {
                        warn!("Failed to get address for private key {}: {}", index, e);
                        continue;
                    }
                }

                // Create the relayer using PrivateKeyImport mode with negative wallet index
                match db
                    .create_relayer(
                        &relayer_name,
                        &config.chain_id,
                        provider,
                        CreateRelayerMode::PrivateKeyImport(private_key_wallet_index),
                    )
                    .await
                {
                    Ok(relayer) => {
                        // 局部变量：成功写入 DB 的 relayer（包含 id/address/wallet_index/chain_id 等）
                        info!("Successfully imported private key {} as relayer {} with address {} (relayer_id: {}) on chain {}", 
                              index, relayer.name, relayer.address, relayer.id, config.chain_id);
                        imported_relayers.push((relayer.id, relayer.address));
                    }
                    Err(e) => {
                        warn!("Failed to import private key {} as relayer: {}", index, e);
                    }
                }
            }

            if !imported_relayers.is_empty() {
                info!(
                    "Completed importing {} new relayers for network {} (chain_id: {}): {:?}",
                    imported_relayers.len(),
                    config.name,
                    config.chain_id,
                    imported_relayers
                        .iter()
                        .map(|(id, addr)| format!("{}:{}", id, addr))
                        .collect::<Vec<_>>()
                );
            }
        }
    }

    Ok(())
}

#[derive(Error, Debug)]
pub enum StartTransactionsQueuesError {
    #[error("Failed to connect to the database: {0}")]
    DatabaseConnectionError(PostgresConnectionError),

    #[error("Failed to load relayers from database: {0}")]
    CouldNotLoadRelayersFromDatabase(PostgresError),

    #[error("Failed to repopulate transactions queue: {0}")]
    RepopulateTransactionsQueueError(#[from] RepopulateTransactionsQueueError),

    #[error("Failed to init transactions queues: {0}")]
    CouldNotInitTransactionsQueues(#[from] WalletOrProviderError),

    #[error("Transactions queues error: {0}")]
    TransactionsQueuesError(
        #[from] crate::transaction::queue_system::transactions_queues::TransactionsQueuesError,
    ),

    #[error("Failed to import private keys as relayers: {0}")]
    PrivateKeyImportError(#[from] crate::relayer::CreateRelayerError),
}

#[allow(clippy::too_many_arguments)]
pub async fn startup_transactions_queues(
    gas_oracle_cache: Arc<Mutex<GasOracleCache>>, // 入参：gas oracle 的共享缓存（给所有 relayer 复用）
    blob_gas_oracle_cache: Arc<Mutex<BlobGasOracleCache>>, // 入参：blob gas oracle 的共享缓存（EIP-4844）
    providers: Arc<Vec<EvmProvider>>, // 入参：所有链的 RPC provider 列表（按 chain_id 查找）
    cache: Arc<Cache>, // 入参：应用缓存（用于交易/relayer 查询缓存）
    webhook_manager: Option<Arc<Mutex<WebhookManager>>>, // 入参：可选 webhook 管理器（状态变化后异步回调）
    safe_proxy_manager: Arc<SafeProxyManager>, // 入参：safe proxy 管理器（某些 relayer 需要通过 Safe 发交易）
    network_configs: Arc<Vec<crate::yaml::NetworkSetupConfig>>, // 入参：网络配置（gas bump 策略、max multiplier、blob 开关等）
    global_signing_provider: Option<Arc<crate::yaml::SigningProvider>>, // 入参：全局签名配置（当网络未单独配置时兜底）
) -> Result<Arc<Mutex<TransactionsQueues>>, StartTransactionsQueuesError> {
    // 【02】启动主流程（高层视角）：
    // 1) 连接 DB（PostgresClient）
    // 2)（可选）把配置里的 private keys 导入成 relayers（写入 DB）
    // 3) 从 DB load 出所有 relayers
    // 4) 对每个 relayer：从 DB 重建 PENDING / INMEMPOOL / MINED 队列
    // 5) 创建 `TransactionsQueues`（会做一次“链上 nonce 同步”，见 `transactions_queues.rs::new()`）
    // 6) 启动后台循环（pending / inmempool / mined）
    //
    // ⚠️【03】再次强调：这是一套“单进程队列系统”。如果多实例并行跑，必须引入租约/claim，否则会重复处理。
    let postgres = PostgresClient::new() // 局部变量：数据库客户端（读取 relayers、交易队列、写入状态变更）
        .await
        .map_err(StartTransactionsQueuesError::DatabaseConnectionError)?;

    // Import private keys as relayers if configured
    import_private_keys_as_relayers(
        &postgres,
        &providers,
        &network_configs,
        global_signing_provider.as_deref(),
    )
    .await?;

    // has to load them ALL to populate their queues
    let relays = load_relayers(&postgres) // 局部变量：DB 中的全部 relayer（启动时必须全量加载以重建各自队列）
        .await
        .map_err(StartTransactionsQueuesError::CouldNotLoadRelayersFromDatabase)?;

    let mut transaction_relayer_setups: Vec<TransactionRelayerSetup> = Vec::new(); // 局部变量：每个 relayer 的启动材料（队列+provider+nonce 初始值等）

    for relayer in relays {
        let provider = find_provider_for_chain_id(&providers, &relayer.chain_id).await; // 局部变量：为该 relayer 找到对应链的 provider

        match provider {
            None => {
                warn!("Could not find network provider on chain {} this means relayer name {} - id {} has not been started up make sure the network is enabled in your yaml.. skipping", relayer.chain_id, relayer.name, relayer.id);
                continue;
            }
            Some(provider) => {
                let evm_provider = provider.clone(); // 局部变量：克隆 provider 句柄（供该 relayer 的队列使用）

                let relayer_id = relayer.id; // 局部变量：relayer 的 id（用于 DB 查询与队列 map key）

                let mined_transactions = // 局部变量：启动时从 DB 拉取 MINED 交易，用于后续确认推进
                    repopulate_transaction_queue(&postgres, &relayer_id, &TransactionStatus::MINED)
                        .await?;

                let network_config = // 局部变量：该 chain_id 的网络配置（可能不存在）
                    network_configs.iter().find(|config| config.chain_id == relayer.chain_id);

                let gas_bump_config = network_config // 局部变量：gas bump 策略配置（多久 bump 一次、按 speed 的等待块数）
                    .map(|config| config.gas_bump_blocks_every.clone())
                    .unwrap_or_default();

                let max_gas_price_multiplier = // 局部变量：gas cap 乘数（防止 bump 过高把成本打爆）
                    network_config.map(|config| config.max_gas_price_multiplier).unwrap_or(2);

                transaction_relayer_setups.push(TransactionRelayerSetup::new(
                    relayer,
                    evm_provider,
                    repopulate_transaction_queue(
                        &postgres,
                        &relayer_id,
                        &TransactionStatus::PENDING,
                    )
                    .await?,
                    repopulate_competitive_transaction_queue(&postgres, &relayer_id).await?,
                    mined_transactions
                        .into_iter()
                        .map(|transaction| (transaction.id, transaction))
                        .collect(),
                    gas_bump_config,
                    max_gas_price_multiplier,
                ));
            }
        }
    }

    let transactions_queues = Arc::new(Mutex::new(
        TransactionsQueues::new(
            transaction_relayer_setups,
            gas_oracle_cache,
            blob_gas_oracle_cache,
            cache,
            webhook_manager,
            safe_proxy_manager,
        )
        .await?,
    ));

    spawn_processing_tasks(transactions_queues.clone()).await;

    Ok(transactions_queues)
}
