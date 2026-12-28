//! The browser build: DataFusion reading Parquet through [`RangeStore`], as
//! one wasm module with a small JS face.
//!
//! ```js
//! const engine = new Engine(new URL('data/', location.href).href);
//! engine.onRead((path, start, end, fileLen) => { ... });
//! await engine.registerParquet('events', 'events.parquet');
//! const rows = JSON.parse(await engine.query('select count(*) n from events'));
//! ```

use std::sync::Arc;

use datafusion::arrow::json::ArrayWriter;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::*;
use peerquet_store::RangeStore;
use wasm_bindgen::prelude::*;

mod fetch;

/// The scheme and host the store is registered under; tables are
/// `peerquet://data/<path>`.
const ROOT: &str = "peerquet://data";

fn js_err(e: impl std::fmt::Display) -> JsError {
    JsError::new(&e.to_string())
}

/// A JS function the store can call from wherever DataFusion polls it. The
/// module runs on one thread, which is what makes this sound.
struct Callback(js_sys::Function);
unsafe impl Send for Callback {}
unsafe impl Sync for Callback {}

#[wasm_bindgen]
pub struct Engine {
    ctx: SessionContext,
    on_read: Arc<std::sync::Mutex<Option<Callback>>>,
}

#[wasm_bindgen]
impl Engine {
    /// `base`: the URL the data files' paths are relative to, ending in `/`.
    #[wasm_bindgen(constructor)]
    pub fn new(base: String) -> Result<Engine, JsError> {
        console_error_panic_hook::set_once();
        let on_read: Arc<std::sync::Mutex<Option<Callback>>> = Arc::default();
        let observer = on_read.clone();
        let store = RangeStore::new(Arc::new(fetch::FetchSource::new(base))).with_observer(
            Arc::new(move |e| {
                if let Some(Callback(f)) = &*observer.lock().unwrap() {
                    let args = js_sys::Array::of4(
                        &JsValue::from_str(&e.path),
                        &JsValue::from_f64(e.range.start as f64),
                        &JsValue::from_f64(e.range.end as f64),
                        &JsValue::from_f64(e.file_len as f64),
                    );
                    let _ = f.apply(&JsValue::NULL, &args);
                }
            }),
        );
        // No threads and no disk in a browser tab.
        let runtime = RuntimeEnvBuilder::new()
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
            )
            .build_arc()
            .map_err(js_err)?;
        let ctx = SessionContext::new_with_config_rt(
            SessionConfig::new().with_target_partitions(1),
            runtime,
        );
        ctx.register_object_store(&url::Url::parse(ROOT).unwrap(), Arc::new(store));
        Ok(Engine { ctx, on_read })
    }

    /// Called for every read the engine makes: `(path, start, end, fileLen)`.
    #[wasm_bindgen(js_name = onRead)]
    pub fn on_read(&self, f: js_sys::Function) {
        *self.on_read.lock().unwrap() = Some(Callback(f));
    }

    /// Makes the Parquet file at `path` (relative to the base) a table.
    #[wasm_bindgen(js_name = registerParquet)]
    pub async fn register_parquet(&self, table: String, path: String) -> Result<(), JsError> {
        self.ctx
            .register_parquet(&table, format!("{ROOT}/{path}"), Default::default())
            .await
            .map_err(js_err)
    }

    /// Runs one statement; the rows come back as a JSON array of objects.
    pub async fn query(&self, sql: String) -> Result<String, JsError> {
        let batches = self
            .ctx
            .sql(&sql)
            .await
            .map_err(js_err)?
            .collect()
            .await
            .map_err(js_err)?;
        let mut writer = ArrayWriter::new(Vec::new());
        writer
            .write_batches(&batches.iter().collect::<Vec<_>>())
            .map_err(js_err)?;
        writer.finish().map_err(js_err)?;
        String::from_utf8(writer.into_inner()).map_err(js_err)
    }
}
