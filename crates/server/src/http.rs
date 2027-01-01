use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use axum::extract::rejection::QueryRejection;
use axum::extract::ws::Message;
use axum::extract::{FromRef, Query, State, WebSocketUpgrade};
use axum::http::{Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use futures_util::{Sink, SinkExt, StreamExt};
use jiff::Timestamp;
use search::{Actor, Reader};
use serde::{Deserialize, Serialize, Serializer};
use store::Store;
use tower_http::cors::{AllowHeaders, Any, CorsLayer};
use tower_http::timeout::TimeoutLayer;
use types::{
    Account, Datetime, Did, Handle, Label, PdsUrl, SigningKey, Verification, VerificationState,
};

use crate::syslog::Syslog;
use crate::telemetry::Exporter;

const AVATAR_BASE_URL: &str = "https://cdn.bsky.app/img/avatar/plain";
const DEFAULT_LIMIT: usize = 10;
const PREFLIGHT_MAX_AGE: Duration = Duration::from_secs(86_400);
const MAX_LIMIT: usize = 100;
const CHANGE_STREAM_LIMIT: usize = 1000;
const CHANGE_STREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub struct HttpState {
    pub reader: Reader,
    pub store: Arc<Store>,
    pub syslog: Option<Arc<Syslog>>,
}

#[derive(Clone)]
pub struct MetricsState {
    pub exporter: Arc<Exporter>,
    pub reader: Reader,
    pub store: Arc<Store>,
}

impl FromRef<HttpState> for search::Reader {
    fn from_ref(state: &HttpState) -> Self {
        state.reader.clone()
    }
}

impl FromRef<HttpState> for Option<Arc<Syslog>> {
    fn from_ref(state: &HttpState) -> Self {
        state.syslog.clone()
    }
}

pub fn router(state: HttpState) -> Router {
    Router::new()
        .route(
            "/xrpc/town.cove.actor.searchActorsTypeahead",
            get(typeahead),
        )
        .route("/xrpc/app.bsky.actor.searchActorsTypeahead", get(typeahead))
        .route(
            "/xrpc/town.cove.identity.resolveHandle",
            get(resolve_handle),
        )
        .route(
            "/xrpc/com.atproto.identity.resolveHandle",
            get(resolve_handle),
        )
        .route(
            "/xrpc/town.cove.identity.resolveMiniDoc",
            get(resolve_mini_doc),
        )
        .route(
            "/xrpc/blue.microcosm.identity.resolveMiniDoc",
            get(resolve_mini_doc),
        )
        .route(
            "/xrpc/town.cove.actor.subscribeChanges",
            get(subscribe_changes),
        )
        .route("/xrpc/town.cove.actor.getStats", get(stats))
        .route("/xrpc/_health", get(health))
        .layer(TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            REQUEST_TIMEOUT,
        ))
        .layer(cors())
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            Syslog::log_request,
        ))
        .with_state(state)
}

pub fn metrics_router(state: MetricsState) -> Router {
    Router::new()
        .route("/metrics", get(render_metrics))
        .with_state(state)
}

fn cors() -> CorsLayer {
    CorsLayer::new()
        .allow_origin(Any)
        .allow_methods([Method::GET])
        .allow_headers(AllowHeaders::mirror_request())
        .max_age(PREFLIGHT_MAX_AGE)
}

#[derive(Deserialize)]
struct TypeaheadParams {
    q: Option<String>,
    term: Option<String>,
    limit: Option<usize>,
}

#[derive(Serialize)]
struct TypeaheadResponse {
    actors: Vec<ActorView>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ActorView {
    did: Did,
    handle: Handle,
    #[serde(skip_serializing_if = "Option::is_none")]
    display_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    avatar: Option<String>,
    labels: Vec<LabelView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    created_at: Option<Datetime>,
    #[serde(skip_serializing_if = "Option::is_none")]
    verification: Option<VerificationStateView>,
}

impl ActorView {
    fn new(actor: Actor, now: Timestamp) -> ActorView {
        let avatar = actor
            .avatar_cid
            .map(|cid| format!("{AVATAR_BASE_URL}/{}/{cid}", actor.did));
        let labels = actor
            .labels
            .into_iter()
            .filter(|label| !has_expired(label, now))
            .map(LabelView::from)
            .collect();
        ActorView {
            did: actor.did,
            handle: actor.handle,
            display_name: actor.display_name,
            avatar,
            labels,
            created_at: actor.created_at,
            verification: actor.verification.map(VerificationStateView::from),
        }
    }
}

#[derive(Serialize)]
struct LabelView {
    src: Did,
    uri: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    cid: Option<String>,
    val: String,
    cts: Datetime,
    #[serde(skip_serializing_if = "Option::is_none")]
    exp: Option<Datetime>,
}

impl From<Label> for LabelView {
    fn from(label: Label) -> LabelView {
        LabelView {
            src: label.src,
            uri: label.uri,
            cid: label.cid.map(|cid| cid.to_string()),
            val: label.val,
            cts: label.cts,
            exp: label.exp,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VerificationStateView {
    verifications: Vec<VerificationView>,
    verified_status: String,
    trusted_verifier_status: String,
}

impl From<VerificationState> for VerificationStateView {
    fn from(state: VerificationState) -> VerificationStateView {
        VerificationStateView {
            verifications: state
                .verifications
                .into_iter()
                .map(VerificationView::from)
                .collect(),
            verified_status: state.verified_status,
            trusted_verifier_status: state.trusted_verifier_status,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VerificationView {
    issuer: Did,
    #[serde(skip_serializing_if = "Option::is_none")]
    issuer_display_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    issuer_handle: Option<String>,
    uri: String,
    is_valid: bool,
    created_at: Datetime,
}

impl From<Verification> for VerificationView {
    fn from(verification: Verification) -> VerificationView {
        VerificationView {
            issuer: verification.issuer,
            issuer_display_name: verification.issuer_display_name,
            issuer_handle: verification.issuer_handle.map(|handle| handle.to_string()),
            uri: verification.uri,
            is_valid: verification.is_valid,
            created_at: verification.created_at,
        }
    }
}

fn has_expired(label: &Label, now: Timestamp) -> bool {
    label.exp.as_ref().is_some_and(|exp| exp.timestamp() <= now)
}

async fn typeahead(
    State(reader): State<Reader>,
    params: Result<Query<TypeaheadParams>, QueryRejection>,
) -> Result<Json<TypeaheadResponse>, XrpcError> {
    let Query(params) =
        params.map_err(|rejection| XrpcError::InvalidRequest(rejection.body_text()))?;
    let limit = params.limit.unwrap_or(DEFAULT_LIMIT);
    if !(1..=MAX_LIMIT).contains(&limit) {
        let message = format!("limit must be between 1 and {MAX_LIMIT}");
        return Err(XrpcError::InvalidRequest(message));
    }
    let query = params.q.or(params.term).unwrap_or_default();

    let start = Instant::now();
    let search = move || reader.search(&query, limit);
    let actors = tokio::task::spawn_blocking(search)
        .await
        .map_err(|err| XrpcError::Internal(err.into()))?
        .map_err(|err| XrpcError::Internal(err.into()))?;

    metrics::histogram!("tern_search_seconds").record(start.elapsed());

    let now = Timestamp::now();
    let actors = actors
        .into_iter()
        .map(|actor| ActorView::new(actor, now))
        .collect();
    Ok(Json(TypeaheadResponse { actors }))
}

#[derive(Deserialize)]
struct ResolveHandleParams {
    handle: String,
}

#[derive(Serialize)]
struct ResolveHandleResponse {
    did: Did,
}

async fn resolve_handle(
    State(reader): State<Reader>,
    params: Result<Query<ResolveHandleParams>, QueryRejection>,
) -> Result<Json<ResolveHandleResponse>, XrpcError> {
    let Query(params) =
        params.map_err(|rejection| XrpcError::InvalidRequest(rejection.body_text()))?;
    let handle = Handle::try_from(params.handle)
        .map_err(|_| XrpcError::InvalidRequest("invalid handle".to_owned()))?;

    let start = Instant::now();
    let did = tokio::task::spawn_blocking(move || reader.resolve_handle(&handle))
        .await
        .map_err(|err| XrpcError::Internal(err.into()))?
        .map_err(|err| XrpcError::Internal(err.into()))?;
    metrics::histogram!("tern_resolve_handle_seconds").record(start.elapsed());

    match did {
        Some(did) => Ok(Json(ResolveHandleResponse { did })),
        None => Err(XrpcError::HandleNotFound),
    }
}

#[derive(Deserialize)]
struct ResolveMiniDocParams {
    identifier: Identity,
}

#[derive(Serialize)]
struct ResolveMiniDocResponse {
    did: Did,
    #[serde(serialize_with = "handle_or_invalid")]
    handle: Option<Handle>,
    pds: PdsUrl,
    signing_key: SigningKey,
}

fn handle_or_invalid<S: Serializer>(
    handle: &Option<Handle>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let handle = handle.as_ref().map_or("handle.invalid", Handle::as_str);
    serializer.serialize_str(handle)
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Identity {
    Did(Did),
    Handle(Handle),
}

async fn resolve_mini_doc(
    State(state): State<HttpState>,
    params: Result<Query<ResolveMiniDocParams>, QueryRejection>,
) -> Result<Json<ResolveMiniDocResponse>, XrpcError> {
    let Query(params) =
        params.map_err(|rejection| XrpcError::InvalidRequest(rejection.body_text()))?;
    let identity = params.identifier;

    let start = Instant::now();
    let (did, account) = tokio::task::spawn_blocking(move || {
        let did = match identity {
            Identity::Did(did) => did,
            Identity::Handle(handle) => {
                let did = state
                    .reader
                    .resolve_handle(&handle)
                    .map_err(|e| XrpcError::Internal(e.into()))?;
                did.ok_or(XrpcError::HandleNotFound)?
            }
        };

        let account = state
            .store
            .account(&did)
            .map_err(|e| XrpcError::Internal(e.into()))?;
        Ok((did, account))
    })
    .await
    .map_err(|err| XrpcError::Internal(err.into()))??;

    metrics::histogram!("tern_resolve_mini_doc_seconds").record(start.elapsed());

    let Some(Account {
        handle,
        pds_url: Some(pds),
        signing_key: Some(signing_key),
        ..
    }) = account
    else {
        return Err(XrpcError::InvalidRequest(
            "Errored while trying to resolve handle to DID".to_owned(),
        ));
    };

    Ok(Json(ResolveMiniDocResponse {
        did,
        handle,
        pds,
        signing_key,
    }))
}

#[derive(Deserialize)]
struct SubscribeChangesParams {
    cursor: Option<u64>,
}

async fn subscribe_changes(
    State(state): State<HttpState>,
    params: Result<Query<SubscribeChangesParams>, QueryRejection>,
    upgrade: WebSocketUpgrade,
) -> Response {
    let cursor = params
        .map(|params| params.cursor.unwrap_or(0u64))
        .unwrap_or(0);
    upgrade.on_upgrade(async move |socket| {
        metrics::gauge!("tern_replication_subscribers").increment(1.0);
        let (sink, mut stream) = socket.split();

        let reading = async { while let Some(Ok(_)) = stream.next().await {} };

        tokio::select! {
            result = stream_frames(state, cursor, sink) => {
                if let Err(err) = result {
                            if err.is::<axum::Error>() {
                                tracing::info!("replica disconnected");
                            } else {
                                tracing::error!("subscribe changes failed: {err:#}");
                            }
                        }
            }
            () = reading => {
                tracing::info!("replica disconnected");
            }
        }
        metrics::gauge!("tern_replication_subscribers").decrement(1.0);
    })
}

/// There is no heartbeat implementation because under all normal circumstances the
/// rate of events will be fairly consistent.
async fn stream_frames(
    state: HttpState,
    mut cursor: u64,
    mut sink: impl Sink<Message, Error: std::error::Error + Send + Sync + 'static> + Unpin,
) -> anyhow::Result<()> {
    let mut subscription = state.store.replication_log_subscriber();

    loop {
        let store = Arc::clone(&state.store);
        let changes = store
            .after_cursor(cursor, CHANGE_STREAM_LIMIT)
            .context("reading after cursor failed")?;

        if changes.is_empty() {
            subscription.changed().await?;
        }

        for change in changes {
            let mut frame = change.0.to_be_bytes().to_vec();
            frame.extend_from_slice(&change.1);

            tokio::time::timeout(
                CHANGE_STREAM_IDLE_TIMEOUT,
                sink.send(Message::binary(frame)),
            )
            .await
            .context("timed out sending frame")?
            .context("failed sending frame")?;
            cursor = change.0;
        }
    }
}

#[derive(Serialize)]
struct StatsResponse {
    index: IndexStats,
}

#[derive(Serialize)]
struct IndexStats {
    accounts: u64,
}

async fn stats(State(reader): State<Reader>) -> Json<StatsResponse> {
    let index = IndexStats {
        accounts: reader.num_docs(),
    };
    Json(StatsResponse { index })
}

async fn health() -> StatusCode {
    StatusCode::OK
}

async fn render_metrics(State(state): State<MetricsState>) -> String {
    for (keyspace, bytes) in state.store.disk_space() {
        metrics::gauge!("tern_store_bytes", "keyspace" => keyspace).set(bytes as f64);
    }
    let log_position = state.store.replication_log_position();
    metrics::gauge!("tern_replication_position").set(log_position as f64);
    match state.reader.disk_space() {
        Ok(bytes) => metrics::gauge!("tern_index_bytes").set(bytes as f64),
        Err(err) => {
            tracing::error!(
                "failed to read the index size: {}",
                types::error_chain(&err)
            );
        }
    }
    state.exporter.render()
}

enum XrpcError {
    InvalidRequest(String),
    Internal(anyhow::Error),
    HandleNotFound,
}

#[derive(Serialize)]
struct XrpcErrorBody {
    error: &'static str,
    message: String,
}

impl IntoResponse for XrpcError {
    fn into_response(self) -> Response {
        let (status, error, message) = match self {
            XrpcError::InvalidRequest(message) => {
                (StatusCode::BAD_REQUEST, "InvalidRequest", message)
            }
            XrpcError::Internal(err) => {
                tracing::error!("request failed: {err:#}");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalServerError",
                    "request failed".to_owned(),
                )
            }
            XrpcError::HandleNotFound => (
                StatusCode::BAD_REQUEST,
                "HandleNotFound",
                "handle not found".to_owned(),
            ),
        };
        (status, Json(XrpcErrorBody { error, message })).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use axum::http::Uri;
    use types::{Change, ChangeKind, Facts, Input, JobKey, MiniDoc};

    struct Fixture {
        _dir: tempfile::TempDir,
        state: HttpState,
        index: search::Writer,
    }

    impl Fixture {
        fn add(&mut self, name: &str) -> Account {
            let account = account(name);
            write_account(&self.state.store, name, &account);
            let actor = Actor {
                did: did(name),
                handle: account.handle.clone().unwrap(),
                display_name: None,
                avatar_cid: None,
                labels: Vec::new(),
                created_at: None,
                verification: None,
            };
            self.index.upsert(&actor, 1).unwrap();
            self.index.commit().unwrap();
            account
        }
    }

    fn fixture() -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("store")).unwrap());
        let (reader, index) = search::open_in_memory().unwrap();
        Fixture {
            _dir: dir,
            state: HttpState {
                reader,
                store,
                syslog: None,
            },
            index,
        }
    }

    fn did(name: &str) -> Did {
        Did::try_from(format!("did:plc:{name:a<24}")).unwrap()
    }

    fn account(name: &str) -> Account {
        Account {
            handle: Handle::try_from(format!("{name}.test")).ok(),
            pds_url: "https://pds.test".parse().ok(),
            signing_key: "zQ3shpq1g134o7HGDb86CtQFxnHqzx5pZWknrVX2Waum3fF6j"
                .parse()
                .ok(),
            ..Account::default()
        }
    }

    fn write_account(store: &Store, name: &str, account: &Account) {
        let doc = MiniDoc {
            handle: account.handle.clone(),
            pds: account.pds_url.clone().unwrap(),
            signing_key: account.signing_key.clone().unwrap(),
        };
        let facts = Facts {
            mini_doc: Some(doc),
            ..Facts::default()
        };
        let change = Change {
            key: JobKey([0; 9]),
            did: did(name),
            kind: ChangeKind::Facts {
                facts: Box::new(facts),
                fetched_at: 0,
            },
        };
        store.write(Input::Primary(change)).unwrap();
    }

    fn label(exp: Option<&str>) -> Label {
        Label {
            src: "did:plc:labeleraaaaaaaaaaaaaaaaa".parse().unwrap(),
            uri: "did:plc:aliceaaaaaaaaaaaaaaaaaaa".to_owned(),
            cid: None,
            val: "spam".to_owned(),
            cts: "2026-01-01T00:00:00Z".parse().unwrap(),
            exp: exp.map(|exp| exp.parse().unwrap()),
        }
    }

    fn position_from_message(message: Message) -> u64 {
        let bytes = message.into_data();
        let position: [u8; 8] = bytes[..8].try_into().expect("message contains position");
        u64::from_be_bytes(position)
    }

    #[test]
    fn expired_labels_are_not_shown() {
        let actor = Actor {
            did: "did:plc:aliceaaaaaaaaaaaaaaaaaaa".parse().unwrap(),
            handle: "alice.test".parse().unwrap(),
            display_name: None,
            avatar_cid: None,
            labels: vec![label(Some("2026-02-01T00:00:00Z")), label(None)],
            created_at: None,
            verification: None,
        };
        let now: Timestamp = "2026-03-01T00:00:00Z".parse().unwrap();

        let view = ActorView::new(actor, now);

        let exps: Vec<_> = view.labels.iter().map(|label| label.exp.clone()).collect();
        assert_eq!(exps, [None]);
    }

    #[tokio::test]
    async fn did_resolves_to_mini_doc() {
        let mut fixture = fixture();
        let account = fixture.add("alice");

        let params = ResolveMiniDocParams {
            identifier: Identity::Did(did("alice")),
        };
        let response = resolve_mini_doc(State(fixture.state.clone()), Ok(Query(params))).await;

        let Ok(Json(doc)) = response else {
            panic!("the mini doc did not resolve");
        };
        assert_eq!(doc.did, did("alice"));
        assert_eq!(doc.handle, account.handle);
        assert_eq!(doc.pds, account.pds_url.unwrap());
        assert_eq!(doc.signing_key, account.signing_key.unwrap());
    }

    #[tokio::test]
    async fn handle_resolves_to_mini_doc() {
        let mut fixture = fixture();
        let state = State(fixture.state.clone());
        fixture.add("alice");

        let params = ResolveMiniDocParams {
            identifier: Identity::Handle("alice.test".parse().unwrap()),
        };
        let response = resolve_mini_doc(state, Ok(Query(params))).await;

        let Ok(Json(doc)) = response else {
            panic!("the mini doc did not resolve");
        };
        assert_eq!(doc.did, did("alice"));
    }

    #[tokio::test]
    async fn no_handle_to_handle_invalid() {
        let fixture = fixture();
        let state = State(fixture.state.clone());
        let name = "alice";
        let mut account = account(name);
        account.handle = None;
        write_account(&state.store, name, &account);

        let params = ResolveMiniDocParams {
            identifier: Identity::Did(did("alice")),
        };
        let response = resolve_mini_doc(state, Ok(Query(params)))
            .await
            .into_response();

        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let response_string = std::str::from_utf8(&bytes).expect("response is valid utf8");
        assert!(response_string.contains(r#""handle":"handle.invalid""#));
    }

    #[tokio::test]
    async fn resolving_non_existant_did() {
        let fixture = fixture();
        let state = State(fixture.state.clone());
        let params = ResolveMiniDocParams {
            identifier: Identity::Did(did("alice")),
        };
        let response = resolve_mini_doc(state, Ok(Query(params))).await;

        let Err(XrpcError::InvalidRequest(message)) = response else {
            panic!("the mini doc did not resolve");
        };
        assert_eq!(message, "Errored while trying to resolve handle to DID");
    }

    #[tokio::test]
    async fn reading_query_params_identity() {
        let uri = "/?identifier=did:plc:aliceaaaaaaaaaaaaaaaaaaa"
            .parse::<Uri>()
            .unwrap();
        let query = Query::<ResolveMiniDocParams>::try_from_uri(&uri).unwrap();
        assert!(matches!(query.identifier, Identity::Did(_)));

        let uri = "/?identifier=nel.pet".parse::<Uri>().unwrap();
        let query = Query::<ResolveMiniDocParams>::try_from_uri(&uri).unwrap();
        assert!(matches!(query.identifier, Identity::Handle(_)));
    }

    #[tokio::test]
    async fn stream_frames_sends_rows_after_cursor() {
        let fixture = fixture();
        let name = "alice";
        let account = account(name);
        write_account(fixture.state.store.as_ref(), name, &account);
        write_account(fixture.state.store.as_ref(), name, &account);

        let (sender, mut receiver) = tokio::sync::mpsc::channel::<Message>(10);
        let sink = tokio_util::sync::PollSender::new(sender);

        tokio::spawn(stream_frames(fixture.state.clone(), 1, sink));

        let message = receiver.recv().await.expect("frames are written");
        let position = position_from_message(message);

        assert_eq!(position, 2);

        write_account(fixture.state.store.as_ref(), name, &account);
        let message = receiver.recv().await.expect("frames are written");
        let position = position_from_message(message);

        assert_eq!(position, 3);
    }

    #[tokio::test(start_paused = true)]
    async fn stream_frames_times_out_on_send() {
        let fixture = fixture();
        let name = "alice";
        let account = account(name);
        write_account(fixture.state.store.as_ref(), name, &account);
        write_account(fixture.state.store.as_ref(), name, &account);
        write_account(fixture.state.store.as_ref(), name, &account);

        let (sender, _receiver) = tokio::sync::mpsc::channel::<Message>(1);
        let sink = tokio_util::sync::PollSender::new(sender);

        let result = stream_frames(fixture.state.clone(), 1, sink).await;
        assert!(result.unwrap_err().is::<tokio::time::error::Elapsed>());
    }

    #[tokio::test]
    async fn request_sends_syslog_line() {
        let receiver = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let destination = receiver.local_addr().unwrap().to_string();
        let syslog = Syslog::connect(&destination, Some("9".to_owned()), None)
            .await
            .unwrap();
        let mut fixture = fixture();
        fixture.state.syslog = Some(Arc::new(syslog));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = router(fixture.state.clone());
        tokio::spawn(async move { axum::serve(listener, app).await });

        reqwest::Client::new()
            .get(format!("http://{address}/xrpc/_health?probe=1"))
            .header("user-agent", "tern-test")
            .header("x-forwarded-for", "203.0.113.7, 10.0.0.1")
            .send()
            .await
            .unwrap();

        let mut buffer = vec![0; 2048];
        let length = receiver.recv(&mut buffer).await.unwrap();
        let line = std::str::from_utf8(&buffer[..length]).unwrap();

        let expected_end = format!("|https://{address}/xrpc/_health?probe=1|-|tern-test|-|-");
        assert!(line.contains(" -|200|"));
        assert!(line.contains("|203.0.113.7|"));
        assert!(!line.contains("10.0.0.1"));
        assert!(line.ends_with(&expected_end));
    }
}
