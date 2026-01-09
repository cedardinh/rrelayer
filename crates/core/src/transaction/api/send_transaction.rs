use super::types::TransactionSpeed;
use crate::rate_limiting::RateLimiter;
use crate::relayer::{get_relayer, Relayer};
use crate::shared::utils::convert_blob_strings_to_blobs;
use crate::shared::{internal_server_error, not_found, unauthorized, HttpError};
use crate::{
    app_state::{AppState, NetworkValidateAction},
    rate_limiting::RateLimitOperation,
    relayer::RelayerId,
    shared::common_types::EvmAddress,
    transaction::{
        queue_system::TransactionToSend,
        types::{TransactionData, TransactionHash, TransactionId, TransactionValue},
    },
};
use axum::{
    extract::{Path, State},
    http::HeaderMap,
    Json,
};
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use std::sync::Arc;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RelayTransactionRequest {
    pub to: EvmAddress, // 入参字段：目标地址 to（交易要调用/转账到的地址）
    #[serde(default)]
    pub value: TransactionValue, // 入参字段：原生币转账金额 value（默认 0）
    #[serde(default)]
    pub data: TransactionData, // 入参字段：调用数据 data calldata（默认空 bytes）
    pub speed: Option<TransactionSpeed>, // 入参字段：速度档位 speed（可选，缺省时服务端会用 FAST）
    /// This allows an app to pass their own custom external id in perfect for webhooks
    #[serde(rename = "externalId", skip_serializing_if = "Option::is_none", default)]
    pub external_id: Option<String>, // 入参字段：外部业务 id externalId（用于 webhook 关联/业务侧幂等）
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub blobs: Option<Vec<String>>, // 入参字段：EIP-4844 blobs（hex string 列表）；不用 Blob 类型是为了避免栈溢出
}

impl FromStr for RelayTransactionRequest {
    type Err = serde_json::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        serde_json::from_str(s)
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SendTransactionResult {
    pub id: TransactionId, // 出参字段：服务端生成的交易 id（后续查询/替换/取消都用它）
    pub hash: TransactionHash, // 出参字段：已知的交易 hash（入队阶段预计算得到；注意不代表已广播成功）
}

// 教程导读序号对照：
// 【01】状态机总览（PENDING → INMEMPOOL → MINED → CONFIRMED / FAILED / EXPIRED 等）
// 【05】交易请求入口（API 入参校验 → 转为 TransactionToSend → 入队；注意：这里“不直接广播”）
// 【08】持久化/幂等（入队时会写 DB；真正广播发生在后台 pending worker）
//
// 这一文件的核心价值：回答“外部调用 `/send_transaction` 后到底发生了什么？”：
// - 你会看到：API 只做鉴权/限流/网络权限检查 + 把请求塞进队列。
// - 交易真正的“构造(含 gas/nonce) + 签名 + 广播 + receipt/confirm 追踪”都在 queue_system 的 worker 里。
//
// 阅读顺序建议：
// - 先看这里的 `send_transaction()`（【05.1】~【05.4】），知道 API 的边界。
// - 再跳到 `TransactionsQueues::add_transaction()`（【05.5】）看入队时做了哪些“预计算/落库”。
// - 最后看 `spawn_processing_tasks_for_relayer()` 与 `process_single_pending()`（【02】【06】）理解广播何时发生。

/// API endpoint to send a new transaction through a relayer.
pub async fn handle_send_transaction(
    State(state): State<Arc<AppState>>, // 入参：全局应用状态（含 DB、缓存、队列系统、配置等）
    Path(relayer_id): Path<RelayerId>, // 入参：URL path 中的 relayer id（决定用哪个 relayer 来发交易）
    headers: HeaderMap, // 入参：HTTP headers（承载 BasicAuth/API key/限流标识等）
    Json(transaction): Json<RelayTransactionRequest>, // 入参：用户提交的交易请求体（to/value/data/speed/blobs/externalId）
) -> Result<Json<SendTransactionResult>, HttpError> {
    state.validate_allowed_passed_basic_auth(&headers)?;

    let relayer = get_relayer(&state.db, &state.cache, &relayer_id)
        .await?
        .ok_or(not_found("Relayer does not exist".to_string()))?;

    let result = send_transaction(relayer, transaction, &state, &headers).await?;

    Ok(Json(result))
}

pub async fn send_transaction(
    relayer: Relayer, // 入参：已从 DB/cache 查到的 relayer（包含 address/chain_id/wallet_index 等）
    transaction: RelayTransactionRequest, // 入参：用户的交易请求（会被标准化为 TransactionToSend）
    state: &Arc<AppState>, // 入参：应用状态引用（用于权限、队列、配置等）
    headers: &HeaderMap, // 入参：HTTP headers 引用（用于鉴权/限流）
) -> Result<SendTransactionResult, HttpError> {
    // 【05.1】鉴权：允许 BasicAuth / API Key；同时校验 chain_id 必须匹配 relayer 所在链。
    state.validate_auth_basic_or_api_key(headers, &relayer.address, &relayer.chain_id)?;

    // 【05.2】安全限制：某些 relayer 只能“内部使用”，对外部请求直接拒绝。
    if state.relayer_internal_only.restricted(&relayer.address, &relayer.chain_id) {
        return Err(unauthorized(Some("Relayer can only be used internally".to_string())));
    }

    // 【05.3】网络权限检查：例如 allowlist / 额度 / 目标地址白名单等（具体策略看 AppState 里的实现）。
    state.network_permission_validate(
        &relayer.address,
        &relayer.chain_id,
        &transaction.to,
        &transaction.value,
        NetworkValidateAction::Transaction,
    )?;

    // Check if blob transactions are enabled for this network
    if transaction.blobs.is_some() {
        let network_config =
            state.network_configs.iter().find(|n| n.chain_id == relayer.chain_id).ok_or_else(
                || internal_server_error(Some("Network configuration not found".to_string())),
            )?;

        if !network_config.enable_sending_blobs.unwrap_or(false) {
            return Err(internal_server_error(Some(
                "Blob transactions are not enabled for this network".to_string(),
            )));
        }
    }

    let rate_limit_reservation = RateLimiter::check_and_reserve_rate_limit( // 局部变量：限流预占位（成功后需要 commit）
        state,
        headers,
        &relayer.id,
        RateLimitOperation::Transaction,
    )
    .await?;

    // 【05.4】把用户请求“标准化”为内部结构 TransactionToSend：
    // - 注意这里仍然没有分配 nonce / gas，更不会签名或广播。
    // - nonce/gas/hash/落库 都在下一层 `TransactionsQueues::add_transaction()` 完成（【05.5】【08】）。
    let transaction_to_send = TransactionToSend::new( // 局部变量：把 API 请求“标准化”为内部结构（还不含 nonce/gas/hash）
        transaction.to,
        transaction.value,
        transaction.data.clone(),
        transaction.speed.clone(),
        convert_blob_strings_to_blobs(transaction.blobs)?,
        transaction.external_id,
    );

    let transaction = state // 局部变量：入队后得到的完整 Transaction（包含 nonce/gas/hash/status 等）
        .transactions_queues
        .lock()
        .await
        // 【05.5】入队：这一步会（a）读链上 nonce + 同步 NonceManager（b）分配 nonce（c）估 gas + 校验余额
        // （d）预先计算 tx hash（e）写 DB（f）放入 pending 队列。
        .add_transaction(&relayer.id, &transaction_to_send)
        .await?;

    let result = SendTransactionResult { // 局部变量：API 返回体（注意：这里返回的是“入队结果”，不是“已上链结果”）
        id: transaction.id,
        hash: transaction.known_transaction_hash.ok_or(internal_server_error(Some(
            "should always have a known transaction hash".to_string(),
        )))?,
    };

    if let Some(reservation) = rate_limit_reservation {
        reservation.commit();
    }

    Ok(result)
}
