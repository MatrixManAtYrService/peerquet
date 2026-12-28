//! DataFusion querying a Parquet file through the store reads the footer and
//! the row groups a filter can't rule out, not the whole file.

use std::ops::Range;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::prelude::*;
use futures::FutureExt;
use futures::future::BoxFuture;
use peerquet_store::{RangeSource, RangeStore, ReadEvent, SourceError};

#[derive(Debug)]
struct OneFile(Bytes);

impl RangeSource for OneFile {
    fn len(&self, path: &str) -> BoxFuture<'static, Result<Option<u64>, SourceError>> {
        let len = (path == "t.parquet").then_some(self.0.len() as u64);
        async move { Ok(len) }.boxed()
    }
    fn read(
        &self,
        _path: &str,
        range: Range<u64>,
    ) -> BoxFuture<'static, Result<Bytes, SourceError>> {
        let bytes = self.0.slice(range.start as usize..range.end as usize);
        async move { Ok(bytes) }.boxed()
    }
}

const ROWS: i64 = 400_000;
const ROW_GROUP: usize = 20_000;

/// `id` ascending (so row-group statistics rule most groups out of a range
/// filter) and a text column that doesn't compress to nothing.
fn parquet_file() -> Bytes {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
    ]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROW_GROUP))
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, schema.clone(), Some(props)).unwrap();
    for start in (0..ROWS).step_by(ROW_GROUP) {
        let ids: Vec<i64> = (start..start + ROW_GROUP as i64).collect();
        let labels: Vec<String> = ids
            .iter()
            .map(|i| format!("{:016x}", (*i as u64).wrapping_mul(0x9E3779B97F4A7C15)))
            .collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(labels)),
            ],
        )
        .unwrap();
        writer.write(&batch).unwrap();
    }
    writer.close().unwrap();
    out.into()
}

async fn context(file: Bytes, log: Arc<Mutex<Vec<ReadEvent>>>) -> SessionContext {
    let store = RangeStore::new(Arc::new(OneFile(file)))
        .with_observer(Arc::new(move |e| log.lock().unwrap().push(e.clone())));
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let url = url::Url::parse("peerquet://data").unwrap();
    ctx.register_object_store(&url, Arc::new(store));
    ctx.register_parquet("t", "peerquet://data/t.parquet", Default::default())
        .await
        .unwrap();
    ctx
}

fn bytes_read(log: &Mutex<Vec<ReadEvent>>) -> u64 {
    log.lock()
        .unwrap()
        .iter()
        .map(|e| e.range.end - e.range.start)
        .sum()
}

#[tokio::test]
async fn a_filtered_query_reads_a_fraction_of_the_file() {
    let file = parquet_file();
    let size = file.len() as u64;
    assert!(size > 4 << 20, "the file should be several MB, is {size}");
    let log = Arc::new(Mutex::new(Vec::new()));
    let ctx = context(file, log.clone()).await;

    let rows = ctx
        .sql("select id, label from t where id between 123456 and 123460 order by id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ids: Vec<i64> = rows
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(ids, vec![123456, 123457, 123458, 123459, 123460]);

    let read = bytes_read(&log);
    assert!(read < size / 8, "read {read} of {size} bytes");
    assert!(
        log.lock()
            .unwrap()
            .iter()
            .all(|e| e.path == "t.parquet" && e.file_len == size)
    );
}

#[tokio::test]
async fn a_missing_file_is_an_error_not_a_hang() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let ctx = context(parquet_file(), log).await;
    let err = ctx
        .register_parquet("nope", "peerquet://data/nope.parquet", Default::default())
        .await;
    assert!(err.is_err());
}
