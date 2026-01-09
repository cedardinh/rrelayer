use super::builders::build_transaction_from_transaction_view;
use crate::{
    postgres::{PostgresClient, PostgresError},
    relayer::RelayerId,
    shared::common_types::{PagingContext, PagingResult},
    transaction::types::{Transaction, TransactionId, TransactionStatus},
};

impl PostgresClient {
    // 教程导读序号对照：
    // 【02】启动与队列重建（启动时从 DB 拉取 PENDING/INMEMPOOL/MINED 以恢复内存队列）
    // 【08】持久化/幂等（DB 是“事实来源”，内存队列可以丢，但 DB 不能丢）
    //
    // 这组 read API 的核心作用：
    // - 支持查询单笔交易（对外 API / webhook / debug）
    // - 支持按 relayer + status 分页拉取，并按 nonce 排序（用于 worker 重启后重建队列）
    pub async fn get_transaction(
        &self,
        id: &TransactionId, // 入参：交易 id（服务端生成的 TransactionId，用于主键查询）
    ) -> Result<Option<Transaction>, PostgresError> {
        let row = self
            .query_one_or_none(
                "
                    SELECT *
                    FROM relayer.transaction
                    WHERE id = $1;
                ",
                &[id],
            )
            .await?;

        match row {
            None => Ok(None),
            Some(row) => Ok(Some(build_transaction_from_transaction_view(&row))),
        }
    }

    pub async fn get_transactions_for_relayer(
        &self,
        id: &RelayerId, // 入参：relayer id（筛选该 relayer 的所有交易）
        paging_context: &PagingContext, // 入参：分页参数（limit/offset）
    ) -> Result<PagingResult<Transaction>, PostgresError> {
        let rows = self
            .query(
                "
                    SELECT *
                    FROM relayer.transaction
                    WHERE relayer_id = $1
                    LIMIT $2
                    OFFSET $3;
                ",
                &[&id, &(paging_context.limit as i64), &(paging_context.offset as i64)],
            )
            .await?;

        let results: Vec<Transaction> =
            rows.iter().map(build_transaction_from_transaction_view).collect();

        let result_count = results.len();

        Ok(PagingResult::new(results, paging_context.next(result_count), paging_context.previous()))
    }

    pub async fn get_transactions_by_status_for_relayer(
        &self,
        id: &RelayerId, // 入参：relayer id（筛选该 relayer 的交易）
        status: &TransactionStatus, // 入参：状态过滤（PENDING/INMEMPOOL/MINED 等）
        paging_context: &PagingContext, // 入参：分页参数（用于全量重建队列时循环翻页）
    ) -> Result<PagingResult<Transaction>, PostgresError> {
        // 【02.4】关键细节：`ORDER BY nonce ASC`
        // 这保证“重建队列”时是按 nonce 顺序塞回去的：
        // - pending / inmempool / mined 都会用到这一点
        // - 同 nonce 竞争（cancel/replace）需要额外重建逻辑（见 `queue_system/start.rs::repopulate_competitive_transaction_queue`，【07】）
        let rows = self
            .query(
                "
                    SELECT *
                    FROM relayer.transaction
                    WHERE relayer_id = $1
                    AND status = $2
                    ORDER BY nonce ASC
                    LIMIT $3
                    OFFSET $4;
                ",
                &[id, status, &(paging_context.limit as i64), &(paging_context.offset as i64)],
            )
            .await?;

        let results: Vec<Transaction> =
            rows.iter().map(build_transaction_from_transaction_view).collect();

        let result_count = results.len();

        Ok(PagingResult::new(results, paging_context.next(result_count), paging_context.previous()))
    }
}
