use crate::types::ReindexStatus;
use anyhow::Result;
use tokio_postgres::types::ToSql;
use tokio_postgres::Client;

#[derive(Debug, Clone)]
pub struct IndexData {
    pub schema_name: String,
    pub index_name: String,
    pub index_type: String,
    pub reindex_status: ReindexStatus,
    pub before_size: Option<i64>,
    pub after_size: Option<i64>,
    pub size_change: Option<f32>,
    pub reindex_duration: Option<f32>,
    /// Set for rows written by `apply`
    pub plan_id: Option<String>,
}

pub async fn save_index_info(client: &Client, index_data: &IndexData) -> Result<()> {
    let status = index_data.reindex_status.to_string();
    let mut params: Vec<&(dyn ToSql + Sync)> = vec![
        &index_data.schema_name,
        &index_data.index_name,
        &index_data.index_type,
        &status,
        &index_data.before_size,
        &index_data.after_size,
        &index_data.size_change,
        &index_data.reindex_duration,
    ];
    // Only `apply` names the plan_id column, so a reindex run still records its results when
    // the column could not be added (the role does not own the table)
    let query = if let Some(plan_id) = &index_data.plan_id {
        params.push(plan_id);
        r#"
        INSERT INTO reindexer.reindex_logbook (schema_name, index_name, index_type, reindex_status, before_size, after_size, size_change, reindex_duration, plan_id)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
    "#
    } else {
        r#"
        INSERT INTO reindexer.reindex_logbook (schema_name, index_name, index_type, reindex_status, before_size, after_size, size_change, reindex_duration)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
    "#
    };

    // need some details about the error.
    let result = client.execute(query, &params).await;
    if let Err(e) = result {
        println!("Failed to save index info: {:?}", e);
        return Err(e.into());
    }

    Ok(())
}
