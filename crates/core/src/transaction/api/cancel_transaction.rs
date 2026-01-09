use crate::app_state::NetworkValidateAction;
use crate::rate_limiting::{RateLimitOperation, RateLimiter};
use crate::shared::{not_found, unauthorized, HttpError};
use crate::{
    app_state::AppState,
    transaction::{get_transaction_by_id, types::TransactionId},
};
use axum::http::HeaderMap;
use axum::{
    extract::{Path, State},
    Json,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Serialize, Deserialize)]
pub struct CancelTransactionResponse {
    pub success: bool, // 出参字段：是否成功受理 cancel（PENDING 可能“立即取消”；INMEMPOOL 可能“创建 competitor 并开始竞争”）
    #[serde(rename = "cancelTransactionId", skip_serializing_if = "Option::is_none")]
    pub cancel_transaction_id: Option<TransactionId>, // 出参字段：cancel 交易的 id（如果创建了 competitor，则返回该 id 供查询/追踪）
}

// 教程导读序号对照：
// 【05】入口层 permit/鉴权/限流（这里仍然是“API 边界”，不直接做广播）
// 【07】同 nonce 竞争（cancel 的核心逻辑在 `TransactionsQueues::cancel_transaction()`）
//
// 这一 API 的要点：
// - 先查原交易（必须存在）
// - 做权限/限流校验
// - 把“取消请求”交给队列系统：如果原交易还在 PENDING，直接本地取消；如果已在 INMEMPOOL，会生成 competitor 并广播参与竞争（见【07】）。
/// API endpoint to cancel a pending transaction.
/// Creates a new cancel transaction instead of overwriting the original.
pub async fn cancel_transaction(
    State(state): State<Arc<AppState>>, // 入参：全局 AppState（包含 db/cache/queues/权限/限流配置）
    Path(transaction_id): Path<TransactionId>, // 入参：路径参数 transaction_id（要取消的原交易 id）
    headers: HeaderMap, // 入参：HTTP headers（用于 basic auth / api key / rate limit）
) -> Result<Json<CancelTransactionResponse>, HttpError> {
    state.validate_allowed_passed_basic_auth(&headers)?; // 校验：如果服务启用了“允许 BasicAuth 透传”，这里先做一次白名单/开关校验

    let transaction = get_transaction_by_id(&state.cache, &state.db, transaction_id) // 局部变量：原交易（必须存在；否则 404）
        .await?
        .ok_or(not_found("Could not find transaction id".to_string()))?;

    if state.relayer_internal_only.restricted(&transaction.from, &transaction.chain_id) {
        // 校验：某些 relayer 地址/链只允许“内部调用”（对外 API 禁止）
        return Err(unauthorized(Some("Relayer can only be used internally".to_string())));
    }

    state.validate_auth_basic_or_api_key(&headers, &transaction.from, &transaction.chain_id)?; // 校验：BasicAuth 或 API Key 必须匹配（否则 401）

    state.network_permission_validate(
        &transaction.from,
        &transaction.chain_id,
        &transaction.to,
        &transaction.value,
        NetworkValidateAction::Transaction,
    )?; // 校验：网络级 permit（允许给谁发、能发多少 value 等；与链上 EIP-2612 permit 无关）

    let rate_limit_reservation = RateLimiter::check_and_reserve_rate_limit( // 局部变量：限流预留票据（成功后 commit，失败/提前返回则自动释放）
        &state,
        &headers,
        &transaction.relayer_id,
        RateLimitOperation::Transaction,
    )
    .await?;

    let cancel_result = // 局部变量：队列系统返回的 cancel 结果（PENDING 可能立即成功；INMEMPOOL 可能创建 competitor 并返回其 id）
        state.transactions_queues.lock().await.cancel_transaction(&transaction).await?;

    if let Some(reservation) = rate_limit_reservation {
        reservation.commit(); // 提交：本次请求确实消耗了一次额度
    }

    Ok(Json(CancelTransactionResponse {
        success: cancel_result.success,
        cancel_transaction_id: cancel_result.cancel_transaction_id,
    }))
}
