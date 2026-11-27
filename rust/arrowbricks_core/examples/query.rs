//! Runs a statement on a Databricks SQL warehouse and prints the Arrow result.
//!
//! ```text
//! DATABRICKS_HOST=adb-123.azuredatabricks.net \
//! DATABRICKS_WAREHOUSE_ID=abc123 \
//! DATABRICKS_TOKEN=dapi... \
//! cargo run --example query -- "SELECT * FROM samples.nyctaxi.trips LIMIT 10"
//! ```

use std::env;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrowbricks_core::client::DbClient;
use arrowbricks_core::pipeline;

fn var(name: &str) -> Result<String, String> {
    env::var(name).map_err(|_| format!("set {name}"))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let statement = env::args().nth(1).unwrap_or_else(|| "SELECT 1 AS one".to_string());
    let client = Arc::new(DbClient::new(
        &var("DATABRICKS_HOST")?,
        &var("DATABRICKS_WAREHOUSE_ID")?,
        &var("DATABRICKS_TOKEN")?,
    ));

    let mut result = pipeline::execute(client, &statement, None, None, None, false).await?;
    let (batches, schema) = result.fetchall_arrow().await?;

    if let Some(schema) = schema {
        for field in schema.fields() {
            println!("{}: {}", field.name(), field.data_type());
        }
    }
    println!("{} rows", batches.iter().map(RecordBatch::num_rows).sum::<usize>());
    Ok(())
}
