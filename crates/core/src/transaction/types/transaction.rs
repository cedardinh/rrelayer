use std::fmt::Display;

use alloy::{
    consensus::{
        TxEip1559, TxEip4844, TxEip4844Variant, TxEip4844WithSidecar, TxLegacy, TypedTransaction,
    },
    eips::eip2930::AccessList,
    primitives::TxKind,
};
use alloy_eips::eip4844::builder::{SidecarBuilder, SimpleCoder};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Error, Debug)]
pub enum TransactionConversionError {
    #[error("No gas price found in transaction")]
    NoGasPrice,
    #[error("No blob gas price found in transaction")]
    NoBlobGasPrice,
    #[error("No blobs found in transaction")]
    NoBlobs,
    #[error("Failed to build blob sidecar: {0}")]
    BlobSidecarBuild(String),
    #[error("Gas limit not set")]
    NoGasLimit,
}

use super::{
    TransactionBlob, TransactionData, TransactionHash, TransactionId, TransactionNonce,
    TransactionSpeed, TransactionStatus, TransactionValue,
};
use crate::common_types::BlockNumber;
use crate::{
    gas::{BlobGasPriceResult, GasLimit, GasPriceResult, MaxFee, MaxPriorityFee},
    network::ChainId,
    relayer::RelayerId,
    shared::common_types::EvmAddress,
};

#[derive(Clone, Deserialize, Serialize, Debug)]
pub struct Transaction {
    /// 交易 id（服务端生成）：用于查询、取消、替换、审计与幂等。
    /// - 注意：这不是链上 tx_hash；链上 hash 在 `known_transaction_hash`。
    pub id: TransactionId,

    #[serde(rename = "relayerId")]
    /// 归属的 relayer id：决定使用哪个“发送账户/签名器/队列”。
    pub relayer_id: RelayerId,

    /// 目标地址（to）：用户希望把交易发往哪个合约/账户。
    pub to: EvmAddress,

    /// 发送地址（from）：由 relayer 的钱包/账户决定。
    pub from: EvmAddress,

    /// 原生币转账金额（value）：0 表示纯调用；非 0 表示会转 ETH/Native token。
    pub value: TransactionValue,

    /// calldata（data）：合约调用参数编码；普通转账通常为空。
    pub data: TransactionData,

    /// 链上交易 nonce：同一个 from 地址下严格递增序列号，决定交易顺序与“同 nonce 竞争”。
    pub nonce: TransactionNonce,

    #[serde(rename = "chainId")]
    /// 链 id：签名域的一部分，也用于选择 RPC provider。
    pub chain_id: ChainId,

    #[serde(skip_serializing_if = "Option::is_none", default)]
    /// gas limit：交易允许消耗的最大 gas（入队/发送阶段会估算并填入）。
    pub gas_limit: Option<GasLimit>,

    /// 交易状态机状态：PENDING / INMEMPOOL / MINED / CONFIRMED / FAILED / EXPIRED / CANCELLED / DROPPED / REPLACED。
    pub status: TransactionStatus,

    #[serde(skip_serializing_if = "Option::is_none", default)]
    /// EIP-4844 blobs：存在则表示这是 blob 交易；None 表示普通交易。
    pub blobs: Option<Vec<TransactionBlob>>,

    #[serde(rename = "txHash", skip_serializing_if = "Option::is_none", default)]
    /// 已知的链上 tx_hash（可能来自两处）：
    /// - 入队阶段预计算 hash：用于 API 立即返回（可能与后续 bump/replace 后的真实 hash 不一致）
    /// - 广播成功后 RPC 返回 hash：由 `transaction_sent` 落库（通常以这个为准）
    pub known_transaction_hash: Option<TransactionHash>,

    #[serde(rename = "queuedAt")]
    /// 入队时间：交易第一次进入系统队列的时间点（用于审计与超时逻辑）。
    pub queued_at: DateTime<Utc>,

    #[serde(rename = "expiresAt")]
    /// 过期时间：超过该时间可能转为 noop 或标记过期（避免队列阻塞）。
    pub expires_at: DateTime<Utc>,

    #[serde(rename = "sentAt", skip_serializing_if = "Option::is_none", default)]
    /// 广播时间：第一次成功调用 `eth_sendRawTransaction` 后写入。
    pub sent_at: Option<DateTime<Utc>>,

    #[serde(rename = "confirmedAt", skip_serializing_if = "Option::is_none", default)]
    /// 确认时间：进入 CONFIRMED 状态后写入（当前实现为“时间近似 confirmations”）。
    pub confirmed_at: Option<DateTime<Utc>>,

    #[serde(rename = "sentWithGas", skip_serializing_if = "Option::is_none", default)]
    /// 最近一次发送使用的 gas 参数快照（EIP-1559 的 max_fee/max_priority_fee 或 legacy gas_price）。
    /// - INMEMPOOL 阶段用于 gas bump 递增策略。
    pub sent_with_gas: Option<GasPriceResult>,

    #[serde(rename = "sentWithBlobGas", skip_serializing_if = "Option::is_none", default)]
    /// 最近一次发送使用的 blob gas 参数（仅 blob 交易会用到）。
    pub sent_with_blob_gas: Option<BlobGasPriceResult>,

    #[serde(rename = "minedAt", skip_serializing_if = "Option::is_none", default)]
    /// 出块时间：receipt 出现且被处理后写入（MINED 或 FAILED 都属于“已出 receipt”阶段）。
    pub mined_at: Option<DateTime<Utc>>,

    #[serde(rename = "minedAtBlockNumber", skip_serializing_if = "Option::is_none", default)]
    /// 出块高度：来自 receipt.block_number（用于审计/查询）。
    pub mined_at_block_number: Option<BlockNumber>,

    /// 速度档位：FAST / ... / SUPER（影响 gas 选择与 bump 策略）。
    pub speed: TransactionSpeed,

    #[serde(rename = "maxPriorityFee", skip_serializing_if = "Option::is_none", default)]
    /// 最近一次发送使用的 maxPriorityFeePerGas（EIP-1559）。
    pub sent_with_max_priority_fee_per_gas: Option<MaxPriorityFee>,

    #[serde(rename = "maxFee", skip_serializing_if = "Option::is_none", default)]
    /// 最近一次发送使用的 maxFeePerGas（EIP-1559）。
    pub sent_with_max_fee_per_gas: Option<MaxFee>,

    #[serde(rename = "isNoop")]
    /// 是否 noop：典型用于 cancel（给自己转 0）或过期转 noop。
    pub is_noop: bool,

    #[serde(rename = "externalId", skip_serializing_if = "Option::is_none", default)]
    /// 外部业务 id：调用方可传入，用于 webhook/业务对账/幂等。
    pub external_id: Option<String>,

    #[serde(rename = "cancelledByTransactionId", skip_serializing_if = "Option::is_none", default)]
    /// 竞争关系指针：original 交易被哪个 competitor 交易“取消/替换”。
    /// - 用于重启后重建 INMEMPOOL 竞争对（见 `repopulate_competitive_transaction_queue`）。
    pub cancelled_by_transaction_id: Option<TransactionId>,
}

impl Display for Transaction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Transaction {}", self.id)
    }
}

impl Transaction {
    /// Checks if this transaction has been previously sent to the network.
    ///
    /// # Returns
    /// * `bool` - True if the transaction has a sent_at timestamp
    pub fn has_been_sent_before(&self) -> bool {
        self.sent_at.is_some() // sent_at 只有在 `transaction_sent()` 落库后才会被填入
    }

    /// Converts this transaction to an EIP-1559 typed transaction.
    ///
    /// Creates an EIP-1559 transaction with max priority fee and max fee per gas.
    ///
    /// # Arguments
    /// * `override_gas_price` - Optional gas price to override stored values
    /// * `override_gas_limit` - Optional gas limit to override stored values
    ///
    /// # Returns
    /// * `Ok(TypedTransaction)` - EIP-1559 typed transaction
    /// * `Err(TransactionConversionError)` - If gas price information is missing
    pub fn to_eip1559_typed_transaction(
        &self,
        override_gas_price: Option<&GasPriceResult>,
    ) -> Result<TypedTransaction, TransactionConversionError> {
        self.to_eip1559_typed_transaction_with_gas_limit(override_gas_price, None)
    }

    /// Converts this transaction to an EIP-1559 typed transaction with optional gas limit override.
    ///
    /// Creates an EIP-1559 transaction with max priority fee and max fee per gas.
    ///
    /// # Arguments
    /// * `override_gas_price` - Optional gas price to override stored values
    /// * `override_gas_limit` - Optional gas limit to override stored values
    ///
    /// # Returns
    /// * `Ok(TypedTransaction)` - EIP-1559 typed transaction
    /// * `Err(TransactionConversionError)` - If gas price or gas limit information is missing
    pub fn to_eip1559_typed_transaction_with_gas_limit(
        &self,
        override_gas_price: Option<&GasPriceResult>, // 入参：可选的 gas 参数覆盖（常用于估算/重发时用最新 gas）
        override_gas_limit: Option<GasLimit>, // 入参：可选的 gas_limit 覆盖（估算阶段常用）
    ) -> Result<TypedTransaction, TransactionConversionError> {
        let gas_price_result = match override_gas_price { // 局部变量：本次构造 tx 使用的 gas 参数来源
            Some(gas_price) => gas_price,
            None => self.sent_with_gas.as_ref().ok_or(TransactionConversionError::NoGasPrice)?,
        };

        let gas_limit = match override_gas_limit { // 局部变量：本次构造 tx 使用的 gas_limit 来源
            Some(limit) => limit,
            None => self.gas_limit.ok_or(TransactionConversionError::NoGasLimit)?,
        };

        Ok(TypedTransaction::Eip1559(TxEip1559 {
            to: TxKind::Call(self.to.into()),
            value: self.value.into(),
            input: self.data.clone().into(),
            gas_limit: gas_limit.into(),
            nonce: self.nonce.into(),
            max_priority_fee_per_gas: gas_price_result.max_priority_fee.into(),
            max_fee_per_gas: gas_price_result.max_fee.into(),
            chain_id: self.chain_id.into(),
            access_list: AccessList::default(),
        }))
    }

    pub fn to_legacy_typed_transaction(
        &self,
        override_gas_price: Option<&GasPriceResult>,
    ) -> Result<TypedTransaction, TransactionConversionError> {
        self.to_legacy_typed_transaction_with_gas_limit(override_gas_price, None)
    }

    pub fn to_legacy_typed_transaction_with_gas_limit(
        &self,
        override_gas_price: Option<&GasPriceResult>, // 入参：可选 gas 覆盖（legacy 只用 gas_price）
        override_gas_limit: Option<GasLimit>, // 入参：可选 gas_limit 覆盖
    ) -> Result<TypedTransaction, TransactionConversionError> {
        let gas_price_result = match override_gas_price { // 局部变量：legacy tx 实际使用的 gas_price
            Some(gas_price) => gas_price.legacy_gas_price(),
            None => self
                .sent_with_gas
                .as_ref()
                .ok_or(TransactionConversionError::NoGasPrice)?
                .legacy_gas_price(),
        };

        let gas_limit = match override_gas_limit { // 局部变量：legacy tx 实际使用的 gas_limit
            Some(limit) => limit,
            None => self.gas_limit.ok_or(TransactionConversionError::NoGasLimit)?,
        };

        Ok(TypedTransaction::Legacy(TxLegacy {
            to: TxKind::Call(self.to.into()),
            value: self.value.into(),
            input: self.data.clone().into(),
            gas_limit: gas_limit.into(),
            nonce: self.nonce.into(),
            gas_price: gas_price_result.into(),
            chain_id: Some(self.chain_id.into()),
        }))
    }

    pub fn to_blob_typed_transaction(
        &self,
        override_gas_price: Option<&GasPriceResult>,
        override_blob_gas_price: Option<&BlobGasPriceResult>,
    ) -> Result<TypedTransaction, TransactionConversionError> {
        self.to_blob_typed_transaction_with_gas_limit(
            override_gas_price,
            override_blob_gas_price,
            None,
        )
    }

    pub fn to_blob_typed_transaction_with_gas_limit(
        &self,
        override_gas_price: Option<&GasPriceResult>, // 入参：可选 gas 覆盖（EIP-1559 max_fee/max_priority_fee）
        override_blob_gas_price: Option<&BlobGasPriceResult>, // 入参：可选 blob gas 覆盖（max_fee_per_blob_gas）
        override_gas_limit: Option<GasLimit>, // 入参：可选 gas_limit 覆盖
    ) -> Result<TypedTransaction, TransactionConversionError> {
        // 【06】blob 交易的 typed tx 构造要点：
        // - 仍然是 EIP-1559 风格的 max_fee/max_priority_fee
        // - 额外多一个 max_fee_per_blob_gas
        // - 需要 sidecar（blobs 的承载体）：包含 versioned_hashes 等
        let gas_price_result = match override_gas_price { // 局部变量：本次构造 tx 使用的 gas 参数来源
            Some(gas_price) => gas_price,
            None => self.sent_with_gas.as_ref().ok_or(TransactionConversionError::NoGasPrice)?,
        };

        let blob_gas_price = match override_blob_gas_price { // 局部变量：本次构造 tx 使用的 blob gas 来源
            Some(blob_price) => blob_price.blob_gas_price,
            None => {
                self.sent_with_blob_gas
                    .as_ref()
                    .ok_or(TransactionConversionError::NoBlobGasPrice)?
                    .blob_gas_price
            }
        };

        let blobs = self.blobs.clone().ok_or(TransactionConversionError::NoBlobs)?; // 局部变量：原始 blob 数据（必须存在）

        let builder: SidecarBuilder<SimpleCoder> = // 局部变量：sidecar builder（把 blobs 转成 builder 输入）
            blobs.iter().map(|blob| blob.as_slice()).collect();
        let sidecar = builder
            .build()
            .map_err(|e| TransactionConversionError::BlobSidecarBuild(e.to_string()))?;

        let gas_limit = match override_gas_limit { // 局部变量：本次构造 tx 使用的 gas_limit 来源
            Some(limit) => limit,
            None => self.gas_limit.ok_or(TransactionConversionError::NoGasLimit)?,
        };
        let blob_versioned_hashes = sidecar.versioned_hashes().collect::<Vec<_>>(); // 局部变量：EIP-4844 需要写入 tx 的 versioned_hash 列表

        let tx = TxEip4844 { // 局部变量：不含 sidecar 的主体交易（tx body）
            chain_id: self.chain_id.into(),
            nonce: self.nonce.into(),
            max_priority_fee_per_gas: gas_price_result.max_priority_fee.into(),
            max_fee_per_gas: gas_price_result.max_fee.into(),
            gas_limit: gas_limit.into(),
            to: self.to.into(),
            value: self.value.into(),
            access_list: Default::default(),
            blob_versioned_hashes,
            max_fee_per_blob_gas: blob_gas_price,
            input: self.data.clone().into(),
        };

        Ok(TypedTransaction::Eip4844(TxEip4844Variant::TxEip4844WithSidecar(
            TxEip4844WithSidecar { tx, sidecar },
        )))
    }

    /// Checks if this is a blob transaction (EIP-4844).
    ///
    /// # Returns
    /// * `bool` - True if the transaction has blob data
    pub fn is_blob_transaction(&self) -> bool {
        self.blobs.is_some() // Some(blobs) 表示这是一笔 EIP-4844 blob 交易
    }
}
