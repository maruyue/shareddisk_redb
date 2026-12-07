//! The network node: serves reads locally, forwards writes to the writer, keeps the writer role
//! alive or hands it over, and keeps a reader's snapshot fresh.
//!
//! Wire format is JSON. The writer exposes `/cluster/connect`, `/cluster/heartbeat` and
//! `/cluster/write`; every node serves the same key-value endpoints, and a write that arrives at
//! a reader is forwarded to the writer and its result returned.

use crate::cluster::Leader;
use crate::format::{read_lease, WriterLease};
use crate::io::open_device;
use crate::lease::{now_ms, Election, FlockLock, NvmeReservationLock, WriterLock};
use crate::{Options, Snapshot, SnapshotRoot, Store, WriteOp};
use anyhow::{Context, Result};
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::File;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::RwLock;

/// How long a forwarded write's id is remembered, so a retry after a failed response does not
/// apply it twice.
const DEDUP_TTL_MS: u64 = 30_000;

#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub node_id: String,
    pub listen: String,
    /// Where other nodes reach this one, e.g. `http://10.0.1.12:9100`.
    pub advertise: String,
    pub device: PathBuf,
    pub direct: bool,
    pub cache_bytes: usize,
    pub lease_ttl_ms: u64,
    /// How often the node checks the lease, renews it, and heartbeats.
    pub tick_ms: u64,
    /// Take the writer role through an NVMe reservation instead of `flock`.
    pub nvme_reservation: bool,
    pub nvme_key: u64,
}

enum Role {
    Writer {
        store: Arc<Store>,
        leader: Leader,
        epoch: u64,
    },
    Reader {
        store: Option<Arc<Store>>,
        /// The snapshot sequence number this reader installed, and reports to the writer.
        installed: u64,
        leader_addr: Option<String>,
    },
}

pub struct Node {
    cfg: NodeConfig,
    election: Election,
    lease_file: File,
    role: RwLock<Role>,
    /// Whether a reader currently holds a snapshot from the writer. A reader without one must not
    /// answer: the header on the device may be partway through being published.
    attached: AtomicBool,
    /// Forwarded write ids and the commit they produced, so a retry returns the first result.
    forwarded: Mutex<HashMap<String, (u64, u64)>>,
    client: reqwest::Client,
}

impl Node {
    pub fn new(cfg: NodeConfig) -> Result<Arc<Self>> {
        let lease_file = open_device(&cfg.device, false)?;
        let lock: Box<dyn WriterLock> = if cfg.nvme_reservation {
            Box::new(NvmeReservationLock::new(cfg.device.clone(), cfg.nvme_key))
        } else {
            Box::new(FlockLock::open(&cfg.device)?)
        };
        let election = Election::new(
            lock,
            lease_file.try_clone()?,
            cfg.node_id.clone(),
            cfg.advertise.clone(),
            cfg.lease_ttl_ms,
        );
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_millis(200))
            .timeout(Duration::from_secs(5))
            .build()?;
        Ok(Arc::new(Self {
            cfg,
            election,
            lease_file,
            role: RwLock::new(Role::Reader {
                store: None,
                installed: 0,
                leader_addr: None,
            }),
            attached: AtomicBool::new(false),
            forwarded: Mutex::new(HashMap::new()),
            client,
        }))
    }

    /// Serves the key-value endpoints and runs the cluster loop.
    pub async fn serve(self: Arc<Self>) -> Result<()> {
        let app = Router::new()
            .route("/kv/{table}/{key}", get(Self::get_key))
            .route("/kv/{table}/{key}", put(Self::put_key))
            .route("/kv/{table}/{key}", delete(Self::delete_key))
            .route("/kv/{table}", get(Self::scan_table))
            .route("/cluster/connect", post(Self::connect))
            .route("/cluster/heartbeat", post(Self::heartbeat))
            .route("/cluster/write", post(Self::cluster_write))
            .route("/cluster/status", get(Self::status))
            .with_state(self.clone());

        {
            let node = self.clone();
            tokio::spawn(async move { node.cluster_loop().await });
        }

        let listener = tokio::net::TcpListener::bind(&self.cfg.listen)
            .await
            .with_context(|| format!("binding {}", self.cfg.listen))?;
        tracing::info!(node = %self.cfg.node_id, listen = %self.cfg.listen, "serving");
        axum::serve(listener, app).await?;
        Ok(())
    }

    // ---------------------------------------------------------------- cluster loop

    async fn cluster_loop(self: Arc<Self>) {
        let tick = Duration::from_millis(self.cfg.tick_ms);
        loop {
            if let Err(err) = self.tick().await {
                tracing::warn!(
                    node = %self.cfg.node_id,
                    error = %format!("{err:#}"),
                    "cluster tick failed"
                );
            }
            tokio::time::sleep(tick).await;
        }
    }

    async fn tick(&self) -> Result<()> {
        if self.is_writer().await {
            self.renew_as_writer().await
        } else {
            self.follow_lease().await
        }
    }

    async fn is_writer(&self) -> bool {
        matches!(&*self.role.read().await, Role::Writer { .. })
    }

    /// Keeps the writer role: renews the lease, drops expired pins, and steps down if the lease
    /// no longer names this node. A writer that kept writing after losing its lease would fight
    /// the new one.
    async fn renew_as_writer(&self) -> Result<()> {
        let mut role = self.role.write().await;
        let Role::Writer { leader, epoch, .. } = &mut *role else {
            return Ok(());
        };
        if !self.election.renew(*epoch)? {
            tracing::warn!(node = %self.cfg.node_id, epoch = *epoch, "lease moved on; stepping down");
            *role = Role::Reader {
                store: None,
                installed: 0,
                leader_addr: None,
            };
            self.attached.store(false, Ordering::Release);
            return Ok(());
        }
        leader.reap();
        Ok(())
    }

    /// Tries to become the writer, or follows whoever holds the lease.
    async fn follow_lease(&self) -> Result<()> {
        if let Some(leadership) = self.election.try_become_writer()? {
            let options = self.options();
            let store = tokio::task::spawn_blocking(move || Store::open_writer(&options))
                .await
                .context("writer open task panicked")??;
            let store = Arc::new(store);
            store.set_epoch(leadership.epoch)?;
            tracing::info!(node = %self.cfg.node_id, epoch = leadership.epoch, "became the writer");
            let leader = Leader::new(store.clone(), self.cfg.lease_ttl_ms * 3);
            *self.role.write().await = Role::Writer {
                store,
                leader,
                epoch: leadership.epoch,
            };
            self.attached.store(true, Ordering::Release);
            return Ok(());
        }

        let Some(lease) = read_lease(&self.lease_file)? else {
            self.attached.store(false, Ordering::Release);
            return Ok(());
        };
        if lease.is_expired(now_ms()) {
            // Nobody renewed it; the election above decides who may take it.
            self.attached.store(false, Ordering::Release);
            return Ok(());
        }
        self.follow(&lease).await
    }

    async fn follow(&self, lease: &WriterLease) -> Result<()> {
        let mut role = self.role.write().await;
        let Role::Reader {
            store,
            installed,
            leader_addr,
        } = &mut *role
        else {
            return Ok(());
        };

        if store.is_none() {
            let options = self.options();
            let opened = tokio::task::spawn_blocking(move || Store::open_reader(&options))
                .await
                .context("reader open task panicked")??;
            *store = Some(Arc::new(opened));
        }
        let reader = store.as_ref().unwrap().clone();

        // First contact with this writer, or the writer changed: connect and take its snapshot.
        if leader_addr.as_deref() != Some(lease.writer_addr.as_str()) {
            match self.connect_to(&lease.writer_addr).await {
                Ok(snapshot) => {
                    reader.install_snapshot(snapshot)?;
                    *installed = snapshot.transaction_id;
                    *leader_addr = Some(lease.writer_addr.clone());
                    self.attached.store(true, Ordering::Release);
                    tracing::info!(
                        node = %self.cfg.node_id,
                        leader = %lease.writer_addr,
                        seq = snapshot.transaction_id,
                        "attached to the writer"
                    );
                }
                Err(err) => {
                    tracing::debug!(node = %self.cfg.node_id, error = %format!("{err:#}"), "connect failed");
                    self.attached.store(false, Ordering::Release);
                }
            }
            return Ok(());
        }

        // Attached: report what we are using, and pick up a newer snapshot.
        match self.heartbeat_to(&lease.writer_addr, *installed).await {
            Ok(snapshot) => {
                if snapshot.transaction_id > *installed {
                    reader.install_snapshot(snapshot)?;
                    *installed = snapshot.transaction_id;
                }
                self.attached.store(true, Ordering::Release);
            }
            Err(err) => {
                tracing::debug!(node = %self.cfg.node_id, error = %format!("{err:#}"), "heartbeat failed; not serving");
                self.attached.store(false, Ordering::Release);
            }
        }
        Ok(())
    }

    async fn connect_to(&self, addr: &str) -> Result<Snapshot> {
        let response = self
            .client
            .post(format!("{addr}/cluster/connect"))
            .json(&ConnectRequest {
                node_id: self.cfg.node_id.clone(),
            })
            .send()
            .await?;
        if !response.status().is_success() {
            anyhow::bail!("connect answered {}", response.status());
        }
        let snapshot: SnapshotJson = response.json().await?;
        Ok(snapshot.into())
    }

    async fn heartbeat_to(&self, addr: &str, retained: u64) -> Result<Snapshot> {
        let response = self
            .client
            .post(format!("{addr}/cluster/heartbeat"))
            .json(&HeartbeatRequest {
                node_id: self.cfg.node_id.clone(),
                retained_seq: retained,
            })
            .send()
            .await?;
        if !response.status().is_success() {
            anyhow::bail!("heartbeat answered {}", response.status());
        }
        let snapshot: SnapshotJson = response.json().await?;
        Ok(snapshot.into())
    }

    fn options(&self) -> Options {
        let mut options = Options::new(self.cfg.device.clone());
        options.direct = self.cfg.direct;
        options.cache_bytes = self.cfg.cache_bytes;
        options
    }

    // ---------------------------------------------------------------- kv handlers

    async fn get_key(
        State(node): State<Arc<Node>>,
        AxumPath((table, key)): AxumPath<(String, String)>,
    ) -> Result<Json<Option<Vec<u8>>>, ApiError> {
        let store = node.local_store().await?;
        Ok(Json(store.get(&table, key.as_bytes())?))
    }

    async fn scan_table(
        State(node): State<Arc<Node>>,
        AxumPath(table): AxumPath<String>,
        Query(query): Query<ScanQuery>,
    ) -> Result<Json<Vec<(Vec<u8>, Vec<u8>)>>, ApiError> {
        let store = node.local_store().await?;
        let prefix = query.prefix.unwrap_or_default();
        Ok(Json(store.scan(&table, prefix.as_bytes())?))
    }

    async fn put_key(
        State(node): State<Arc<Node>>,
        AxumPath((table, key)): AxumPath<(String, String)>,
        body: axum::body::Body,
    ) -> Result<Json<WriteAck>, ApiError> {
        let value = axum::body::to_bytes(body, 64 * 1024 * 1024)
            .await
            .map_err(|e| ApiError::bad_request(e.to_string()))?;
        node.submit(vec![WriteOp::put(&table, key.into_bytes(), value.to_vec())])
            .await
    }

    async fn delete_key(
        State(node): State<Arc<Node>>,
        AxumPath((table, key)): AxumPath<(String, String)>,
    ) -> Result<Json<WriteAck>, ApiError> {
        node.submit(vec![WriteOp::delete(&table, key.into_bytes())])
            .await
    }

    async fn submit(&self, ops: Vec<WriteOp>) -> Result<Json<WriteAck>, ApiError> {
        let request_id = uuid::Uuid::new_v4().to_string();
        self.submit_encoded(request_id, ops.iter().map(WireOp::from).collect())
            .await
    }

    async fn submit_encoded(
        &self,
        request_id: String,
        ops: Vec<WireOp>,
    ) -> Result<Json<WriteAck>, ApiError> {
        if self.is_writer().await {
            let seq = self.apply(&request_id, &ops).await?;
            return Ok(Json(WriteAck {
                seq,
                node: self.cfg.node_id.clone(),
                forwarded: false,
            }));
        }

        // Forward to the writer. One retry after re-reading the lease, in case the writer just
        // changed under us; the request id makes the retry idempotent.
        let mut last = String::from("no writer in the lease");
        for _ in 0..2 {
            let Some(lease) = read_lease(&self.lease_file)? else {
                last = "no writer in the lease".to_string();
                tokio::time::sleep(Duration::from_millis(self.cfg.tick_ms)).await;
                continue;
            };
            let response = self
                .client
                .post(format!("{}/cluster/write", lease.writer_addr))
                .json(&ForwardRequest {
                    request_id: request_id.clone(),
                    ops: ops.clone(),
                })
                .send()
                .await;
            match response {
                Ok(response) if response.status().is_success() => {
                    let ack: AckJson = response.json().await.map_err(|e| ApiError::from(anyhow::anyhow!(e)))?;
                    return Ok(Json(WriteAck {
                        seq: ack.seq,
                        node: ack.node,
                        forwarded: true,
                    }));
                }
                Ok(response) => last = format!("the writer answered {}", response.status()),
                Err(err) => last = format!("{err}"),
            }
            tokio::time::sleep(Duration::from_millis(self.cfg.tick_ms)).await;
        }
        Err(ApiError::unavailable(last))
    }

    async fn apply(&self, request_id: &str, ops: &[WireOp]) -> Result<u64, ApiError> {
        {
            let mut forwarded = self.forwarded.lock().unwrap();
            let now = now_ms();
            forwarded.retain(|_, (_, at)| now.saturating_sub(*at) < DEDUP_TTL_MS);
            if let Some((seq, _)) = forwarded.get(request_id) {
                return Ok(*seq);
            }
        }
        let role = self.role.read().await;
        let Role::Writer { store, .. } = &*role else {
            return Err(ApiError::unavailable("not the writer"));
        };
        let ops: Vec<WriteOp> = ops.iter().map(WriteOp::from).collect();
        let seq = store.write(&ops)?;
        drop(role);
        self.forwarded
            .lock()
            .unwrap()
            .insert(request_id.to_string(), (seq, now_ms()));
        Ok(seq)
    }

    async fn local_store(&self) -> Result<Arc<Store>, ApiError> {
        let role = self.role.read().await;
        match &*role {
            Role::Writer { store, .. } => Ok(store.clone()),
            Role::Reader { store, .. } => {
                if !self.attached.load(Ordering::Acquire) {
                    return Err(ApiError::unavailable("no snapshot from the writer yet"));
                }
                store
                    .clone()
                    .ok_or_else(|| ApiError::unavailable("reader not open"))
            }
        }
    }

    // ---------------------------------------------------------------- cluster handlers

    async fn connect(
        State(node): State<Arc<Node>>,
        Json(request): Json<ConnectRequest>,
    ) -> Result<Json<SnapshotJson>, ApiError> {
        let role = node.role.read().await;
        let Role::Writer { leader, .. } = &*role else {
            return Err(ApiError::unavailable("not the writer"));
        };
        Ok(Json(leader.connect(&request.node_id)?.into()))
    }

    async fn heartbeat(
        State(node): State<Arc<Node>>,
        Json(request): Json<HeartbeatRequest>,
    ) -> Result<Json<SnapshotJson>, ApiError> {
        let role = node.role.read().await;
        let Role::Writer { leader, .. } = &*role else {
            return Err(ApiError::unavailable("not the writer"));
        };
        Ok(Json(
            leader.heartbeat(&request.node_id, request.retained_seq)?.into(),
        ))
    }

    async fn cluster_write(
        State(node): State<Arc<Node>>,
        Json(request): Json<ForwardRequest>,
    ) -> Result<Json<AckJson>, ApiError> {
        let seq = node.apply(&request.request_id, &request.ops).await?;
        Ok(Json(AckJson {
            seq,
            node: node.cfg.node_id.clone(),
        }))
    }

    async fn status(State(node): State<Arc<Node>>) -> Json<StatusJson> {
        let role = node.role.read().await;
        let (role_name, epoch, floor, snapshot) = match &*role {
            Role::Writer {
                leader, epoch, store, ..
            } => (
                "writer",
                Some(*epoch),
                leader.floor(),
                store.snapshot().ok(),
            ),
            Role::Reader { installed, .. } => (
                "reader",
                None,
                0,
                Some(Snapshot {
                    transaction_id: *installed,
                    epoch: 0,
                    user_root: None,
                }),
            ),
        };
        Json(StatusJson {
            node: node.cfg.node_id.clone(),
            role: role_name,
            epoch,
            attached: node.attached.load(Ordering::Acquire),
            pin_floor: floor,
            snapshot: snapshot.map(SnapshotJson::from),
        })
    }
}

// ---------------------------------------------------------------- wire types

#[derive(Serialize, Deserialize)]
struct ConnectRequest {
    node_id: String,
}

#[derive(Serialize, Deserialize)]
struct HeartbeatRequest {
    node_id: String,
    retained_seq: u64,
}

#[derive(Serialize, Deserialize)]
struct ForwardRequest {
    request_id: String,
    ops: Vec<WireOp>,
}

#[derive(Serialize, Deserialize)]
struct AckJson {
    seq: u64,
    node: String,
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(tag = "op", rename_all = "snake_case")]
enum WireOp {
    Put {
        table: String,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        table: String,
        key: Vec<u8>,
    },
}

impl From<&WriteOp> for WireOp {
    fn from(op: &WriteOp) -> Self {
        match op {
            WriteOp::Put { table, key, value } => WireOp::Put {
                table: table.clone(),
                key: key.clone(),
                value: value.clone(),
            },
            WriteOp::Delete { table, key } => WireOp::Delete {
                table: table.clone(),
                key: key.clone(),
            },
        }
    }
}

impl From<&WireOp> for WriteOp {
    fn from(op: &WireOp) -> Self {
        match op {
            WireOp::Put { table, key, value } => WriteOp::Put {
                table: table.clone(),
                key: key.clone(),
                value: value.clone(),
            },
            WireOp::Delete { table, key } => WriteOp::Delete {
                table: table.clone(),
                key: key.clone(),
            },
        }
    }
}

#[derive(Serialize, Deserialize, Clone)]
struct SnapshotJson {
    transaction_id: u64,
    epoch: u64,
    user_root: Option<RootJson>,
}

#[derive(Serialize, Deserialize, Clone)]
struct RootJson {
    root: u64,
    seq: u64,
    hash: u64,
    length: u64,
}

impl From<Snapshot> for SnapshotJson {
    fn from(snapshot: Snapshot) -> Self {
        Self {
            transaction_id: snapshot.transaction_id,
            epoch: snapshot.epoch,
            user_root: snapshot.user_root.map(|root| RootJson {
                root: root.root,
                seq: root.seq,
                hash: root.hash,
                length: root.length,
            }),
        }
    }
}

impl From<SnapshotJson> for Snapshot {
    fn from(json: SnapshotJson) -> Self {
        Self {
            transaction_id: json.transaction_id,
            epoch: json.epoch,
            user_root: json.user_root.map(|root| SnapshotRoot {
                root: root.root,
                seq: root.seq,
                hash: root.hash,
                length: root.length,
            }),
        }
    }
}

#[derive(Serialize)]
struct WriteAck {
    seq: u64,
    node: String,
    forwarded: bool,
}

#[derive(Serialize)]
struct StatusJson {
    node: String,
    role: &'static str,
    epoch: Option<u64>,
    attached: bool,
    pin_floor: u64,
    snapshot: Option<SnapshotJson>,
}

#[derive(Deserialize)]
struct ScanQuery {
    prefix: Option<String>,
}

// ---------------------------------------------------------------- errors

struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }

    fn unavailable(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: message.into(),
        }
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(err: anyhow::Error) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: format!("{err:#}"),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> axum::response::Response {
        let mut response = self.message.into_response();
        *response.status_mut() = self.status;
        response
    }
}
