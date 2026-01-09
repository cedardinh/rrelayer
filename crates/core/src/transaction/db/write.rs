use crate::{
    common_types::EvmAddress,
    gas::{BlobGasPriceResult, GasLimit, GasPriceResult},
    postgres::{PostgresClient, PostgresError},
    relayer::RelayerId,
    shared::{
        common_types::{BlockHash, BlockNumber},
        utils::option_if,
    },
    transaction::types::{
        Transaction, TransactionData, TransactionHash, TransactionId, TransactionNonce,
        TransactionStatus, TransactionValue,
    },
};
use alloy::network::AnyTransactionReceipt;
use serde_json;

const TRANSACTION_TABLES: [&str; 2] = ["relayer.transaction", "relayer.transaction_audit_log"];

impl PostgresClient {
    // 教程导读序号对照：
    // 【08】持久化/幂等（状态机每次推进都要落库；audit_log 用于追溯“每一步发生了什么”）
    //
    // 设计说明（非常重要，读懂这段你就能读懂整个“幂等/审计”策略）：
    // - `relayer.transaction`：当前“最新状态”的单行记录（类似主表）。
    // - `relayer.transaction_audit_log`：历史快照表（每次关键变更都 INSERT 一行，便于审计/排障/回放）。
    //
    // 代码实现上用 `TRANSACTION_TABLES` 做了一个“同时写两张表”的简化：
    // - `save_transaction()` 在入队时会向两张表都 INSERT 一次（主表+第一条审计快照）
    // - 后续像 `transaction_sent()` / `transaction_mined()` 会 UPDATE 主表 + INSERT 新的审计快照
    pub async fn save_transaction(
        &mut self,
        relayer_id: &RelayerId, // 入参：交易归属的 relayer id（用于查询/审计；与 transaction.relayer_id 应一致）
        transaction: &Transaction, // 入参：要持久化的交易快照（入队阶段的完整 Transaction）
    ) -> Result<(), PostgresError> {
        let mut conn = self.pool.get().await?;
        let trans = conn.transaction().await.map_err(PostgresError::PgError)?;

        for table_name in TRANSACTION_TABLES.iter() {
            trans.execute(
                format!("
                INSERT INTO {}(id, relayer_id, \"to\", \"from\", nonce, chain_id, data, value, blobs, gas_limit, speed, status, expires_at, queued_at, hash, external_id, cancelled_by_transaction_id)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17);
            ", table_name).as_str(),
                &[&transaction.id,
                    &relayer_id,
                    &transaction.to,
                    &transaction.from,
                    &transaction.nonce,
                    &transaction.chain_id,
                    &transaction.data,
                    &transaction.value,
                    &transaction.blobs,
                    &transaction.gas_limit,
                    &transaction.speed,
                    &transaction.status,
                    &transaction.expires_at,
                    &transaction.queued_at,
                    &transaction.known_transaction_hash,
                    &transaction.external_id,
                    &transaction.cancelled_by_transaction_id
                ],
            )
                .await?;
        }

        trans.commit().await?;

        Ok(())
    }

    pub async fn transaction_sent(
        &mut self,
        transaction_id: &TransactionId, // 入参：要更新的交易 id（主表主键）
        transaction_hash: &TransactionHash, // 入参：本次广播成功得到的 tx_hash（RPC 返回）
        sent_with_gas: &GasPriceResult, // 入参：本次发送使用的 gas 参数快照（用于后续 bump/审计）
        sent_with_blob_gas: Option<&BlobGasPriceResult>, // 入参：blob gas 参数（仅 blob 交易存在）
        legacy_transaction: bool, // 入参：是否 legacy（决定使用 gas_price 还是 EIP-1559 字段）
    ) -> Result<(), PostgresError> {
        // 【06】【08】PENDING → INMEMPOOL 的“落库证据”：
        // - status=INMEMPOOL
        // - hash=tx_hash（广播成功的返回值）
        // - sent_at=NOW()
        // - 记录当次发送使用的 gas 参数（用于后续 gas bump 与竞争分析）
        let mut conn = self.pool.get().await?;
        let trans = conn.transaction().await.map_err(PostgresError::PgError)?;

        // 局部变量：因为 DB 字段同时支持 legacy 与 EIP-1559，所以这里按 `legacy_transaction` 分流：
        // - legacy：写 gas_price（max_fee/max_priority_fee 置空）
        // - 1559：写 max_fee/max_priority_fee（gas_price 置空）
        let max_priority_fee_option =
            option_if(!legacy_transaction, &sent_with_gas.max_priority_fee); // 仅 1559 存在
        let max_fee_fee_option = option_if(!legacy_transaction, &sent_with_gas.max_fee); // 仅 1559 存在
        let legacy_gas_price = option_if(legacy_transaction, sent_with_gas.legacy_gas_price()); // 仅 legacy 存在

        let sent_with_gas_json = // 局部变量：把完整 gas 参数快照序列化到 jsonb，便于审计/回放
            serde_json::to_value(sent_with_gas).unwrap_or(serde_json::Value::Null);

        let sent_with_blob_gas_json = sent_with_blob_gas // 局部变量：blob gas 快照（若是 blob tx 才有）
            .map(|blob_gas| serde_json::to_value(blob_gas).unwrap_or(serde_json::Value::Null));

        trans
            .execute(
                "
                    UPDATE relayer.transaction
                    SET status = $2,
                        hash = $3,
                        sent_max_priority_fee_per_gas = $4,
                        sent_max_fee_per_gas = $5,
                        gas_price = $6,
                        sent_with_gas = $7,
                        sent_with_blob_gas = $8,
                        sent_at = NOW()
                    WHERE id = $1;
                ",
                &[
                    &transaction_id,
                    &TransactionStatus::INMEMPOOL,
                    &transaction_hash,
                    &max_priority_fee_option,
                    &max_fee_fee_option,
                    &legacy_gas_price,
                    &sent_with_gas_json,
                    &sent_with_blob_gas_json,
                ],
            )
            .await?;

        // 【08】审计快照：把“变更后的关键字段”再 INSERT 一行进 audit_log。
        // 这样你可以在 DB 里完整看到：queued → sent → mined → confirmed 的时间线与参数演进。
        trans
            .execute(
                "
                    INSERT INTO relayer.transaction_audit_log (
                        id, relayer_id, \"to\", \"from\", nonce, chain_id, data, value, blobs, gas_limit, 
                        speed, status, expires_at, queued_at, sent_at, mined_at, confirmed_at, 
                        failed_at, failed_reason, hash, sent_max_priority_fee_per_gas, 
                        sent_max_fee_per_gas, gas_price, sent_with_gas, sent_with_blob_gas, external_id
                    )
                    SELECT 
                        id, relayer_id, \"to\", \"from\", nonce, chain_id, data, value, blobs, gas_limit,
                        speed, $2, expires_at, queued_at, NOW(), mined_at, confirmed_at,
                        failed_at, failed_reason, $3, $4, $5, $6, $7, $8, external_id
                    FROM relayer.transaction
                    WHERE id = $1;
                ",
                &[
                    &transaction_id,
                    &TransactionStatus::INMEMPOOL,
                    &transaction_hash,
                    &max_priority_fee_option,
                    &max_fee_fee_option,
                    &legacy_gas_price,
                    &sent_with_gas_json,
                    &sent_with_blob_gas_json,
                ],
            )
            .await?;

        trans.commit().await?;

        Ok(())
    }

    pub async fn transaction_failed_on_send(
        &self,
        relayer_id: &RelayerId, // 入参：relayer id（用于写入两张表的 relayer_id 字段）
        transaction: &Transaction, // 入参：失败的交易快照（包含 to/from/nonce/data/value/speed/expires 等）
        failed_reason: &str, // 入参：失败原因（会被截断到 2000 字符）
    ) -> Result<(), PostgresError> {
        // 【08】“发送阶段失败”的特殊记录方式：
        // - 这里不是 UPDATE 主表，而是直接向两张表 INSERT 一条 FAILED 记录（更接近“写入即事实”）。
        // - 典型场景：gas estimation 永远失败、或构造阶段发现不可恢复错误。
        //
        // 注意：worker 在 PENDING 阶段遇到部分错误会走 `update_transaction_failed()`（UPDATE 主表）；
        // 两者差异属于历史实现风格，阅读时只要记住：最终都能在 transaction + audit_log 看到 FAILED。
        let mut conn = self.pool.get().await?;
        let trans = conn.transaction().await.map_err(PostgresError::PgError)?;

        for table_name in TRANSACTION_TABLES.iter() {
            // 局部变量：table_name 依次为 `relayer.transaction` 与 `relayer.transaction_audit_log`（见常量 TRANSACTION_TABLES）
            // 这里用同一份参数向两张表写入“失败事实”，用于可追溯与审计。
            trans.execute(
                format!("
                INSERT INTO {}(id, relayer_id, \"to\", \"from\", nonce, chain_id, data, value, blobs, speed, status, expires_at, queued_at, failed_at, failed_reason, external_id)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, NOW(), $14, $15);
                ", table_name).as_str(),
                &[
                    &transaction.id,
                    &relayer_id,
                    &transaction.to,
                    &transaction.from,
                    &transaction.nonce,
                    &transaction.chain_id,
                    &transaction.data,
                    &transaction.value,
                    &transaction.blobs,
                    &transaction.speed,
                    &transaction.status,
                    &transaction.expires_at,
                    &transaction.queued_at,
                    &failed_reason.chars().take(2000).collect::<String>(),
                    &transaction.external_id,
                ],
            )
                .await
                .map_err(PostgresError::PgError)?;
        }

        trans.commit().await.map_err(PostgresError::PgError)?;

        Ok(())
    }

    pub async fn update_transaction_noop(
        &mut self,
        transaction_id: &TransactionId, // 入参：要被改成 noop 的交易 id
        to: &EvmAddress, // 入参：noop 的目标地址（通常是 relayer 自己或 safe 地址）
    ) -> Result<(), PostgresError> {
        // 【07】noop 的用途（常见于 cancel/占位）：
        // - 把交易内容改成“to=自己，value=0，data=空”
        // - 仍保留 nonce（nonce 在别处管理/更新），目的是让这笔交易在链上“无副作用”
        let mut conn = self.pool.get().await?;
        let trans = conn.transaction().await.map_err(PostgresError::PgError)?;

        trans
            .execute(
                "
                    UPDATE relayer.transaction
                    SET \"to\" = $2,
                        value = $3,
                        data = $4
                    WHERE id = $1;
                ",
                &[
                    &transaction_id, // $1：交易 id
                    &to,             // $2：noop 目标地址
                    &TransactionValue::zero(), // $3：value=0
                    &TransactionData::empty(), // $4：data=空
                ],
            )
            .await
            .map_err(PostgresError::PgError)?;

        trans
            .execute(
                "
                    INSERT INTO relayer.transaction_audit_log (
                        id, relayer_id, \"to\", \"from\", nonce, chain_id, data, value, blobs, gas_limit,
                        speed, status, expires_at, queued_at, sent_at, mined_at, confirmed_at,
                        failed_at, failed_reason, hash, sent_max_priority_fee_per_gas,
                        sent_max_fee_per_gas, gas_price, external_id
                    )
                    SELECT 
                        id, relayer_id, $2, \"from\", nonce, chain_id, $4, $3, blobs, gas_limit,
                        speed, status, expires_at, queued_at, sent_at, mined_at, confirmed_at,
                        failed_at, failed_reason, hash, sent_max_priority_fee_per_gas,
                        sent_max_fee_per_gas, gas_price, external_id
                    FROM relayer.transaction
                    WHERE id = $1;
                ",
                &[
                    &transaction_id, // $1：交易 id
                    &to,             // $2：noop 目标地址（写入 audit_log 的 to）
                    &TransactionValue::zero(), // $3：value=0（写入 audit_log）
                    &TransactionData::empty(), // $4：data=空（写入 audit_log）
                ],
            )
            .await
            .map_err(PostgresError::PgError)?;

        trans.commit().await.map_err(PostgresError::PgError)?;

        Ok(())
    }

    pub async fn update_transaction_failed(
        &mut self,
        transaction_id: &TransactionId, // 入参：要标记为 FAILED 的交易 id
        reason: &str, // 入参：失败原因（会被截断到 2000 字符，避免 DB 字段过长）
    ) -> Result<(), PostgresError> {
        // 【08】把交易标记为 FAILED（执行失败/不可恢复错误）。
        // - 由 worker 推进状态机时触发（例如 receipt.status=false 或本地错误）
        // - UPDATE 主表 + INSERT audit_log（在本文件下方还能看到对应的 INSERT 语句）
        let mut conn = self.pool.get().await?;
        let trans = conn.transaction().await.map_err(PostgresError::PgError)?;

        let truncated_reason = reason.chars().take(2000).collect::<String>(); // 局部变量：截断后的失败原因

        trans
            .execute(
                "
                    UPDATE relayer.transaction
                    SET status = $2,
                        failed_at = NOW(),
                        failed_reason = $3
                    WHERE id = $1;
                ",
                &[&transaction_id, &TransactionStatus::FAILED, &truncated_reason],
            )
            .await?;

        trans
            .execute(
                "
                    INSERT INTO relayer.transaction_audit_log (
                        id, relayer_id, \"to\", \"from\", nonce, chain_id, data, value, blobs, gas_limit,
                        speed, status, expires_at, queued_at, sent_at, mined_at, confirmed_at,
                        failed_at, failed_reason, hash, sent_max_priority_fee_per_gas,
                        sent_max_fee_per_gas, gas_price, external_id
                    )
                    SELECT 
                        id, relayer_id, \"to\", \"from\", nonce, chain_id, data, value, blobs, gas_limit,
                        speed, $2, expires_at, queued_at, sent_at, mined_at, confirmed_at,
                        NOW(), $3, hash, sent_max_priority_fee_per_gas,
                        sent_max_fee_per_gas, gas_price, external_id
                    FROM relayer.transaction
                    WHERE id = $1;
                ",
                &[
                    &transaction_id,
                    &TransactionStatus::FAILED,
                    &truncated_reason,
                ],
            )
            .await?;

        trans.commit().await?;

        Ok(())
    }

    pub async fn transaction_mined(
        &mut self,
        transaction: &Transaction, // 入参：winner 交易的快照（包含 id/hash/nonce/gas 等，status 由上层决定）
        transaction_receipt: &AnyTransactionReceipt, // 入参：链上 receipt（提供 block_hash/block_number/gas_used/status 等）
    ) -> Result<(), PostgresError> {
        // 【08】INMEMPOOL → MINED（或 FAILED）的“落库证据”（这里写的是 MINED 分支）：
        // - 把 receipt 里拿到的 block_hash / block_number / gas_used 写入主表
        // - mined_at=NOW()
        //
        // 注意：receipt.status=false 的“链上执行失败”通常会在上层逻辑里把状态改成 FAILED；
        // 但无论成功/失败，receipt 的出现都意味着“已出块”，因此都会进入“有 receipt 的阶段”。
        let mut conn = self.pool.get().await?;
        let trans = conn.transaction().await.map_err(PostgresError::PgError)?;

        let gas_used = GasLimit::from(transaction_receipt.gas_used); // 局部变量：实际消耗 gas（来自 receipt.gas_used）
        let block_hash = transaction_receipt.block_hash.map(BlockHash::new); // 局部变量：出块 block_hash（Option）
        let block_number = transaction_receipt.block_number.map(BlockNumber::new); // 局部变量：出块 block_number（Option）

        trans
            .execute(
                "
                UPDATE relayer.transaction
                SET status = $2,
                    \"to\" = $3,
                    \"from\" = $4,
                    value = $5,
                    data = $6,
                    nonce = $7,
                    chain_id = $8,
                    gas_limit = $9,
                    block_hash = $10,
                    block_number = $11,
                    speed = $12,
                    hash = $13,
                    sent_max_fee_per_gas = $14,
                    sent_max_priority_fee_per_gas = $15,
                    external_id = $16,
                    mined_at = NOW()
                WHERE id = $1;
            ",
                &[
                    &transaction.id,
                    &TransactionStatus::MINED,
                    &transaction.to,
                    &transaction.from,
                    &transaction.value,
                    &transaction.data,
                    &transaction.nonce,
                    &transaction.chain_id,
                    &gas_used,
                    &block_hash,
                    &block_number,
                    &transaction.speed,
                    &transaction.known_transaction_hash,
                    &transaction.sent_with_max_fee_per_gas,
                    &transaction.sent_with_max_priority_fee_per_gas,
                    &transaction.external_id,
                ],
            )
            .await?;

        trans
            .execute(
                "
                INSERT INTO relayer.transaction_audit_log (
                    id, relayer_id, \"to\", \"from\", nonce, chain_id, data, value, blobs, gas_limit,
                    speed, status, expires_at, queued_at, sent_at, mined_at, confirmed_at,
                    failed_at, failed_reason, hash, sent_max_priority_fee_per_gas,
                    sent_max_fee_per_gas, gas_price, block_hash, block_number, external_id
                )
                SELECT 
                    $1, relayer_id, $3, $4, $7, $8, $6, $5, blobs, $9,
                    $12, $2, expires_at, queued_at, sent_at, NOW(), confirmed_at,
                    failed_at, failed_reason, $13, $15, $14, gas_price, $10, $11, $16
                FROM relayer.transaction
                WHERE id = $1;
            ",
                &[
                    &transaction.id,
                    &TransactionStatus::MINED,
                    &transaction.to,
                    &transaction.from,
                    &transaction.value,
                    &transaction.data,
                    &transaction.nonce,
                    &transaction.chain_id,
                    &gas_used,
                    &block_hash,
                    &block_number,
                    &transaction.speed,
                    &transaction.known_transaction_hash,
                    &transaction.sent_with_max_fee_per_gas,
                    &transaction.sent_with_max_priority_fee_per_gas,
                    &transaction.external_id,
                ],
            )
            .await?;

        trans.commit().await?;
        Ok(())
    }

    pub async fn transaction_confirmed(
        &mut self,
        transaction_id: &TransactionId, // 入参：要标记为 CONFIRMED 的交易 id
    ) -> Result<(), PostgresError> {
        // 【08】MINED → CONFIRMED：
        // - mined 代表“receipt 已出现”
        // - confirmed 代表“receipt 出现后又等到了 N 个确认数”
        //
        // 这里仅记录 confirmed_at 与 status；确认数判断发生在 worker 逻辑（见 `TransactionsQueues::process_single_mined`）。
        let mut conn = self.pool.get().await?;
        let trans = conn.transaction().await.map_err(PostgresError::PgError)?;

        trans
            .execute(
                "
                    UPDATE relayer.transaction
                    SET status = $2,
                        confirmed_at = NOW()
                    WHERE id = $1;
                ",
                &[&transaction_id, &TransactionStatus::CONFIRMED],
            )
            .await?;

        trans
            .execute(
                "
                    INSERT INTO relayer.transaction_audit_log (
                        id, relayer_id, \"to\", \"from\", nonce, chain_id, data, value, blobs, gas_limit,
                        speed, status, expires_at, queued_at, sent_at, mined_at, confirmed_at,
                        failed_at, failed_reason, hash, sent_max_priority_fee_per_gas,
                        sent_max_fee_per_gas, gas_price, block_hash, block_number, external_id
                    )
                    SELECT 
                        id, relayer_id, \"to\", \"from\", nonce, chain_id, data, value, blobs, gas_limit,
                        speed, $2, expires_at, queued_at, sent_at, mined_at, NOW(),
                        failed_at, failed_reason, hash, sent_max_priority_fee_per_gas,
                        sent_max_fee_per_gas, gas_price, block_hash, block_number, external_id
                    FROM relayer.transaction
                    WHERE id = $1;
                ",
                &[&transaction_id, &TransactionStatus::CONFIRMED],
            )
            .await?;

        trans.commit().await?;

        Ok(())
    }

    pub async fn transaction_update_nonce(
        &mut self,
        transaction_id: &TransactionId, // 入参：要更新 nonce 的交易 id（通常是队列里那笔被“nonce 自愈”修正的交易）
        nonce: &TransactionNonce, // 入参：新的 nonce（已与链上 pending nonce 对齐后的值）
    ) -> Result<(), PostgresError> {
        // 【04】【08】nonce 自愈时的“落库补丁”：
        // - 当广播阶段遇到 `nonce too low / already used / already known` 等错误时，
        //   worker 可能会读链上 pending nonce、同步本地 NonceManager，然后把“pending 队列头”交易的 nonce 改成新的值继续重试。
        // - 这一步必须写入 DB，否则重启后重建队列仍会用旧 nonce，再次报错。
        let mut conn = self.pool.get().await?;
        let trans = conn.transaction().await.map_err(PostgresError::PgError)?;

        trans
            .execute(
                "UPDATE relayer.transaction SET nonce = $2 WHERE id = $1",
                &[&transaction_id, &(nonce.into_inner() as i64)],
            )
            .await?;

        trans
            .execute(
                "
                    INSERT INTO relayer.transaction_audit_log (
                        id, relayer_id, \"to\", \"from\", nonce, chain_id, data, value, blobs, gas_limit,
                        speed, status, expires_at, queued_at, sent_at, mined_at, confirmed_at,
                        failed_at, failed_reason, hash, sent_max_priority_fee_per_gas,
                        sent_max_fee_per_gas, gas_price, block_hash, block_number, external_id
                    )
                    SELECT 
                        id, relayer_id, \"to\", \"from\", $2, chain_id, data, value, blobs, gas_limit,
                        speed, status, expires_at, queued_at, sent_at, mined_at, confirmed_at,
                        failed_at, failed_reason, hash, sent_max_priority_fee_per_gas,
                        sent_max_fee_per_gas, gas_price, block_hash, block_number, external_id
                    FROM relayer.transaction
                    WHERE id = $1;
                ",
                &[&transaction_id, &(nonce.into_inner() as i64)],
            )
            .await?;

        trans.commit().await?;

        Ok(())
    }

    pub async fn transaction_expired(
        &mut self,
        transaction_id: &TransactionId, // 入参：要标记为 EXPIRED 的交易 id
    ) -> Result<(), PostgresError> {
        // 【08】交易过期（EXPIRED）：
        // - expires_at 是队列层给出的“最晚有效期”
        // - worker 在轮询/推进时如果超过期限，就把状态改为 EXPIRED 并写入 expired_at
        let mut conn = self.pool.get().await?;
        let trans = conn.transaction().await.map_err(PostgresError::PgError)?;

        trans
            .execute(
                "
                UPDATE relayer.transaction
                SET status = $2,
                    expired_at = NOW()
                WHERE id = $1;
                ",
                &[&transaction_id, &TransactionStatus::EXPIRED],
            )
            .await?;

        trans
            .execute(
                "
                    INSERT INTO relayer.transaction_audit_log (
                        id, relayer_id, \"to\", \"from\", nonce, chain_id, data, value, blobs, gas_limit,
                        speed, status, expires_at, queued_at, sent_at, mined_at, confirmed_at,
                        failed_at, failed_reason, hash, sent_max_priority_fee_per_gas,
                        sent_max_fee_per_gas, gas_price, block_hash, block_number, expired_at, external_id
                    )
                    SELECT 
                        id, relayer_id, \"to\", \"from\", nonce, chain_id, data, value, blobs, gas_limit,
                        speed, $2, expires_at, queued_at, sent_at, mined_at, confirmed_at,
                        failed_at, failed_reason, hash, sent_max_priority_fee_per_gas,
                        sent_max_fee_per_gas, gas_price, block_hash, block_number, NOW(), external_id
                    FROM relayer.transaction
                    WHERE id = $1;
                ",
                &[&transaction_id, &TransactionStatus::EXPIRED],
            )
            .await?;

        trans.commit().await?;

        Ok(())
    }

    pub async fn transaction_update(
        &self,
        transaction: &Transaction, // 入参：要更新的交易快照（status/nonce/hash/时间戳/gas 参数等都可能被写回）
    ) -> Result<(), PostgresError> {
        // 【08】通用更新入口（UPDATE 主表 + INSERT audit_log）：
        // - 用于多处状态机推进（例如 cancel/replace 写 cancelled_by_transaction_id；或从队列更新 status）
        // - 每次调用都会在 audit_log 留一条“变更快照”，用于事后排查
        let mut conn = self.pool.get().await?;
        let trans = conn.transaction().await.map_err(PostgresError::PgError)?;

        let sent_with_gas_json = transaction // 局部变量：把 sent_with_gas 序列化成 jsonb（DB 字段类型）
            .sent_with_gas
            .as_ref()
            .map(|gas| serde_json::to_value(gas).unwrap_or(serde_json::Value::Null));

        let sent_with_blob_gas_json = transaction // 局部变量：把 sent_with_blob_gas 序列化成 jsonb（blob 交易专用）
            .sent_with_blob_gas
            .as_ref()
            .map(|blob_gas| serde_json::to_value(blob_gas).unwrap_or(serde_json::Value::Null));

        trans
            .execute(
                "
                    UPDATE relayer.transaction
                    SET relayer_id = $2,
                        \"to\" = $3,
                        \"from\" = $4,
                        nonce = $5,
                        chain_id = $6,
                        data = $7,
                        value = $8,
                        speed = $9,
                        status = $10,
                        expires_at = $11,
                        queued_at = $12,
                        sent_at = $13,
                        mined_at = $14,
                        confirmed_at = $15,
                        gas_limit = $16,
                        hash = $17,
                        sent_max_fee_per_gas = $18,
                        sent_max_priority_fee_per_gas = $19,
                        sent_with_gas = $20,
                        sent_with_blob_gas = $21,
                        external_id = $22,
                        cancelled_by_transaction_id = $23
                    WHERE id = $1
                ",
                &[
                    &transaction.id,
                    &transaction.relayer_id,
                    &transaction.to,
                    &transaction.from,
                    &transaction.nonce,
                    &transaction.chain_id,
                    &transaction.data,
                    &transaction.value,
                    &transaction.speed,
                    &transaction.status,
                    &transaction.expires_at,
                    &transaction.queued_at,
                    &transaction.sent_at,
                    &transaction.mined_at,
                    &transaction.confirmed_at,
                    &transaction.gas_limit,
                    &transaction.known_transaction_hash,
                    &transaction.sent_with_max_fee_per_gas,
                    &transaction.sent_with_max_priority_fee_per_gas,
                    &sent_with_gas_json,
                    &sent_with_blob_gas_json,
                    &transaction.external_id,
                    &transaction.cancelled_by_transaction_id,
                ],
            )
            .await
            .map_err(PostgresError::PgError)?;

        trans
            .execute(
                "
                    INSERT INTO relayer.transaction_audit_log (
                        id, relayer_id, \"to\", \"from\", nonce, chain_id, data, value, blobs, gas_limit,
                        speed, status, expires_at, queued_at, sent_at, mined_at, confirmed_at,
                        failed_at, failed_reason, hash, sent_max_priority_fee_per_gas,
                        sent_max_fee_per_gas, gas_price, sent_with_gas, sent_with_blob_gas, 
                        block_hash, block_number, expired_at, external_id
                    )
                    SELECT 
                        id, relayer_id, \"to\", \"from\", nonce, chain_id, data, value, blobs, gas_limit,
                        speed, status, expires_at, queued_at, sent_at, mined_at, confirmed_at,
                        failed_at, failed_reason, hash, sent_max_priority_fee_per_gas,
                        sent_max_fee_per_gas, gas_price, sent_with_gas, sent_with_blob_gas,
                        block_hash, block_number, expired_at, external_id
                    FROM relayer.transaction
                    WHERE id = $1
                ",
                &[&transaction.id],
            )
            .await
            .map_err(PostgresError::PgError)?;

        trans.commit().await.map_err(PostgresError::PgError)?;
        Ok(())
    }
}
