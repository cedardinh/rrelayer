use core::fmt;
use std::{
    error::Error,
    fmt::{Display, Formatter},
    str::from_utf8,
};

use bytes::BytesMut;
use serde::{Deserialize, Serialize};
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type};

#[derive(Clone, Copy, Debug, PartialEq, Deserialize, Serialize)]
pub enum TransactionStatus {
    // 教程导读序号对照：
    // 【01】状态机总览（这一 enum 就是状态机的“状态集合”）
    //
    // 你可以把 rrelayer 的交易生命周期理解成一个“状态机”：
    // - **入队**：PENDING（已持久化，等待后台 worker 广播）
    // - **已广播/等待上链**：INMEMPOOL（已拿到 tx_hash，开始轮询 receipt，必要时做 gas bump）
    // - **已出 receipt**：MINED（receipt.status=true/false 决定成功/失败，但都进入“已出块”阶段）
    // - **达到确认数**：CONFIRMED（MINED 后等待 N confirmations）
    //
    // 还有一些“分支终态 / 特殊状态”：
    // - FAILED：链上执行失败，或本地不可恢复错误导致的失败（不同路径写入）
    // - EXPIRED：超过 expires_at，被转换为 noop 或标记过期（见队列处理逻辑）
    // - CANCELLED / REPLACED / DROPPED：同 nonce 竞争（cancel/replace）带来的结果状态（【07】）
    //
    // 关键状态迁移发生位置（建议按这个顺序读代码）：
    // - PENDING → INMEMPOOL：`TransactionsQueues::process_single_pending()` + `TransactionsQueue::send_transaction()`（【06】）
    // - INMEMPOOL → MINED：`TransactionsQueues::process_single_inmempool()` + `TransactionsQueue::move_inmempool_to_mining()`（【06】【07】）
    // - MINED → CONFIRMED：`TransactionsQueues::process_single_mined()`（【06】）
    // - CANCEL/REPLACE 竞争：`TransactionsQueues::cancel_transaction()` / `replace_transaction()`（【07】）
    PENDING,
    INMEMPOOL,
    MINED,
    CONFIRMED,
    FAILED,
    EXPIRED,
    CANCELLED,
    DROPPED,
    REPLACED,
}

impl Display for TransactionStatus {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        write!(f, "{}", self.format())
    }
}

impl TransactionStatus {
    fn format(&self) -> String {
        match self {
            TransactionStatus::PENDING => "PENDING".to_string(),
            TransactionStatus::INMEMPOOL => "INMEMPOOL".to_string(),
            TransactionStatus::MINED => "MINED".to_string(),
            TransactionStatus::CONFIRMED => "CONFIRMED".to_string(),
            TransactionStatus::FAILED => "FAILED".to_string(),
            TransactionStatus::EXPIRED => "EXPIRED".to_string(),
            TransactionStatus::CANCELLED => "CANCELLED".to_string(),
            TransactionStatus::DROPPED => "DROPPED".to_string(),
            TransactionStatus::REPLACED => "REPLACED".to_string(),
        }
    }
}

impl<'a> FromSql<'a> for TransactionStatus {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        // 入参说明：
        // - ty：数据库字段类型（可能是自定义 enum `tx_status`，也可能是 text/varchar）
        // - raw：数据库返回的原始字节（需要按 UTF-8 解成字符串再 match）
        if ty.name() == "tx_status" {
            let status =
                from_utf8(raw).map_err(|err| format!("Invalid UTF-8 sequence: {}", err))?;

            match status {
                "PENDING" => Ok(TransactionStatus::PENDING),
                "INMEMPOOL" => Ok(TransactionStatus::INMEMPOOL),
                "MINED" => Ok(TransactionStatus::MINED),
                "CONFIRMED" => Ok(TransactionStatus::CONFIRMED),
                "FAILED" => Ok(TransactionStatus::FAILED),
                "EXPIRED" => Ok(TransactionStatus::EXPIRED),
                "CANCELLED" => Ok(TransactionStatus::CANCELLED),
                "DROPPED" => Ok(TransactionStatus::DROPPED),
                "REPLACED" => Ok(TransactionStatus::REPLACED),
                _ => Err(format!("Unknown TransactionStatus: {}", status).into()),
            }
        } else if *ty == Type::TEXT
            || *ty == Type::CHAR
            || *ty == Type::VARCHAR
            || *ty == Type::BPCHAR
        {
            // 兼容：如果 DB 字段不是 enum，而是普通字符串类型，也能解析
            let status =
                from_utf8(raw).map_err(|err| format!("Invalid UTF-8 sequence: {}", err))?;

            match status {
                "PENDING" => Ok(TransactionStatus::PENDING),
                "INMEMPOOL" => Ok(TransactionStatus::INMEMPOOL),
                "MINED" => Ok(TransactionStatus::MINED),
                "CONFIRMED" => Ok(TransactionStatus::CONFIRMED),
                "FAILED" => Ok(TransactionStatus::FAILED),
                "EXPIRED" => Ok(TransactionStatus::EXPIRED),
                "CANCELLED" => Ok(TransactionStatus::CANCELLED),
                "DROPPED" => Ok(TransactionStatus::DROPPED),
                "REPLACED" => Ok(TransactionStatus::REPLACED),
                _ => Err(format!("Unknown TransactionStatus: {}", status).into()),
            }
        } else {
            Err(format!("Unexpected type for TransactionStatus: {}", ty).into())
        }
    }

    fn accepts(ty: &Type) -> bool {
        (*ty == Type::TEXT || *ty == Type::CHAR || *ty == Type::VARCHAR || *ty == Type::BPCHAR)
            || (ty.name() == "tx_status")
    }
}

impl ToSql for TransactionStatus {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        // 入参说明：
        // - ty：目标 DB 字段类型（需要能接受 tx_status 或 text/varchar）
        // - out：要写入的 bytes buffer
        if !<Self as ToSql>::accepts(ty) {
            return Err(format!("Unexpected type for TransactionStatus: {}", ty).into());
        }

        let status_str = match self {
            TransactionStatus::PENDING => "PENDING",
            TransactionStatus::INMEMPOOL => "INMEMPOOL",
            TransactionStatus::MINED => "MINED",
            TransactionStatus::CONFIRMED => "CONFIRMED",
            TransactionStatus::FAILED => "FAILED",
            TransactionStatus::EXPIRED => "EXPIRED",
            TransactionStatus::CANCELLED => "CANCELLED",
            TransactionStatus::DROPPED => "DROPPED",
            TransactionStatus::REPLACED => "REPLACED",
        };

        out.extend_from_slice(status_str.as_bytes());

        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        (*ty == Type::TEXT || *ty == Type::CHAR || *ty == Type::VARCHAR || *ty == Type::BPCHAR)
            || (ty.name() == "tx_status")
    }

    tokio_postgres::types::to_sql_checked!();
}
