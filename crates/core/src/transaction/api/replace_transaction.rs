use super::send_transaction::RelayTransactionRequest;
use crate::app_state::NetworkValidateAction;
use crate::rate_limiting::{RateLimitOperation, RateLimiter};
use crate::shared::{internal_server_error, not_found, unauthorized, HttpError};
use crate::transaction::queue_system::ReplaceTransactionResult;
use crate::{
    app_state::AppState,
    transaction::{get_transaction_by_id, types::TransactionId},
};
use axum::http::HeaderMap;
use axum::{
    extract::{Path, State},
    Json,
};
use std::sync::Arc;

// 教程导读序号对照：
// 【05】入口层 permit/鉴权/限流（这里不广播，只把请求交给队列系统）
// 【07】同 nonce 竞争（replace 的核心逻辑在 `TransactionsQueues::replace_transaction()`）
//
// 这一 API 的要点：
// - 如果原交易还在 PENDING：直接改队列/DB 里的交易内容（还没广播，所以不涉及链上竞争）
// - 如果原交易已在 INMEMPOOL：生成 competitor（同 nonce + 更高 gas + 新 calldata/value）并广播参与竞争（见【07】）
/// API endpoint to replace an existing pending transaction.
/// Returns the new transaction ID and hash for tracking the replacement.
pub async fn replace_transaction(
    State(state): State<Arc<AppState>>, // 入参：全局 AppState（包含 db/cache/queues/权限/限流配置）
    Path(transaction_id): Path<TransactionId>, // 入参：路径参数 transaction_id（要替换的原交易 id）
    headers: HeaderMap, // 入参：HTTP headers（用于 basic auth / api key / rate limit）
    Json(replace_with): Json<RelayTransactionRequest>, // 入参：新的交易请求体（to/value/data/speed/blobs/external_id）
) -> Result<Json<ReplaceTransactionResult>, HttpError> {
    state.validate_allowed_passed_basic_auth(&headers)?; // 校验：BasicAuth 透传开关/白名单（若未开启会直接拒绝）

    let transaction = get_transaction_by_id(&state.cache, &state.db, transaction_id) // 局部变量：原交易（必须存在；否则 404）
        .await?
        .ok_or(not_found("Could not find transaction id".to_string()))?;

    state.validate_auth_basic_or_api_key(&headers, &transaction.from, &transaction.chain_id)?; // 校验：BasicAuth 或 API Key（否则 401）

    if state.relayer_internal_only.restricted(&transaction.from, &transaction.chain_id) {
        // 校验：某些 relayer 地址/链只允许“内部调用”（对外 API 禁止）
        return Err(unauthorized(Some("Relayer can only be used internally".to_string())));
    }

    state.network_permission_validate(
        &transaction.from,
        &transaction.chain_id,
        &replace_with.to, // 校验：replace 可能会改变 to/value，必须基于“新请求”做 permit 校验，避免绕过 allowlist/额度
        &replace_with.value,
        NetworkValidateAction::Transaction,
    )?; // 校验：网络级 permit（允许给谁发、能发多少 value 等；与链上 EIP-2612 permit 无关）

    // Check if blob transactions are enabled for this network
    if replace_with.blobs.is_some() {
        // 校验：如果请求体带了 blobs，说明想发 EIP-4844 blob tx，需要网络配置显式允许
        let network_config = // 局部变量：该链的网络配置（用于判断是否允许发送 blobs）
            state.network_configs.iter().find(|n| n.chain_id == transaction.chain_id).ok_or_else(
                || internal_server_error(Some("Network configuration not found".to_string())),
            )?;

        if !network_config.enable_sending_blobs.unwrap_or(false) {
            return Err(internal_server_error(Some(
                "Blob transactions are not enabled for this network".to_string(),
            )));
        }
    }

    let rate_limit_reservation = RateLimiter::check_and_reserve_rate_limit( // 局部变量：限流预留票据（成功后 commit）
        &state,
        &headers,
        &transaction.relayer_id,
        RateLimitOperation::Transaction,
    )
    .await?;

    let result = state // 局部变量：队列系统返回的 replace 结果（PENDING 直接修改原交易；INMEMPOOL 创建 competitor 并返回其 id/hash）
        .transactions_queues
        .lock()
        .await
        .replace_transaction(&transaction, &replace_with)
        .await?;

    if let Some(reservation) = rate_limit_reservation {
        reservation.commit(); // 提交：本次请求确实消耗了一次额度
    }

    Ok(Json(result))
}
