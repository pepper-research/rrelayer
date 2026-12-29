use alloy::{
    rpc::json_rpc::{RequestPacket, ResponsePacket},
    transports::{
        http::{reqwest, Client, Http},
        layers::{RateLimitRetryPolicy, RetryPolicy},
        RpcError, TransportError, TransportErrorKind, TransportFut,
    },
};
use std::{
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};
use tokio::time::{sleep, timeout_at, Instant};
use tower::Service;
use tracing::{error, info};

/// The queue owns reconciliation and resubmission of durable signed bytes.
/// Only known, single reads are safe to replay at the transport boundary.
fn retryable_read(method: &str) -> bool {
    matches!(
        method,
        "eth_chainId"
            | "eth_blockNumber"
            | "eth_blobBaseFee"
            | "eth_feeHistory"
            | "eth_gasPrice"
            | "eth_maxPriorityFeePerGas"
            | "eth_getBalance"
            | "eth_getBlockByNumber"
            | "eth_getBlockByHash"
            | "eth_getCode"
            | "eth_getTransactionByHash"
            | "eth_getTransactionReceipt"
            | "eth_getTransactionCount"
            | "eth_call"
            | "eth_estimateGas"
            | "eth_simulateV1"
    )
}

#[derive(Clone)]
pub(super) struct RpcTransport {
    http: Http<Client>,
    // Shared by clones of this client, never by unrelated endpoints.
    exhausted_until: Arc<Mutex<Option<Instant>>>,
}

impl RpcTransport {
    pub(super) fn new(http: Http<Client>) -> Self {
        Self { http, exhausted_until: Arc::default() }
    }
}

impl Service<RequestPacket> for RpcTransport {
    type Response = ResponsePacket;
    type Error = TransportError;
    type Future = TransportFut<'static>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.http.poll_ready(cx)
    }

    fn call(&mut self, request: RequestPacket) -> Self::Future {
        let mut client = self.clone();
        Box::pin(async move {
            let method = match &request {
                RequestPacket::Single(r) => r.method(),
                RequestPacket::Batch(_) => "batch",
            };
            let start = Instant::now();
            // Keep the original 15s deadline across attempts, including the backoff.
            let deadline = start + Duration::from_secs(15);
            let mut retry = retryable_read(method);
            loop {
                if client
                    .exhausted_until
                    .lock()
                    .unwrap()
                    .is_some_and(|until| until > Instant::now())
                {
                    return Err(TransportErrorKind::http_error(
                        429,
                        "Monthly capacity exhausted".into(),
                    ));
                }
                let response = timeout_at(deadline, client.http.call(request.clone()))
                    .await
                    .map_err(|_| TransportErrorKind::custom_str("RPC request timed out"))?;
                let mut error = match response {
                    Ok(response) => match response.as_error() {
                        Some(payload) => RpcError::ErrorResp(payload.clone()),
                        None => {
                            if start.elapsed().as_secs() >= 10 {
                                info!(
                                    method,
                                    elapsed_ms = start.elapsed().as_millis(),
                                    "Slow RPC call"
                                );
                            }
                            return Ok(response);
                        }
                    },
                    Err(error) => error,
                };

                // Never log request URLs, HTTP bodies or signed bytes. Keep typed
                // JSON-RPC failures (including revert data) for the queue.
                let (code, monthly) = match &mut error {
                    RpcError::Transport(TransportErrorKind::HttpError(http)) => {
                        let monthly = http.status == 429
                            && http.body.to_ascii_lowercase().contains("monthly capacity");
                        http.body.clear();
                        if monthly {
                            http.body.push_str("Monthly capacity exhausted");
                        }
                        (i64::from(http.status), monthly)
                    }
                    RpcError::ErrorResp(payload) => {
                        let monthly = payload.code == 429
                            && payload.message.to_ascii_lowercase().contains("monthly capacity");
                        (payload.code, monthly)
                    }
                    RpcError::Transport(TransportErrorKind::Custom(err)) => {
                        let reason = match err.downcast_ref::<reqwest::Error>() {
                            Some(e) if e.is_timeout() => "RPC request timed out",
                            Some(e) if e.is_connect() => "RPC connection failed",
                            _ => "RPC transport failed",
                        };
                        *err = reason.into();
                        (0, false)
                    }
                    RpcError::DeserError { text, .. } => {
                        text.clear();
                        (0, false)
                    }
                    _ => (0, false),
                };
                if monthly {
                    *client.exhausted_until.lock().unwrap() =
                        Some(Instant::now() + Duration::from_secs(60));
                }
                let delay = Duration::from_secs(1);
                if retry
                    && !monthly
                    && matches!(code, 429 | 503)
                    && Instant::now() + delay < deadline
                    && RateLimitRetryPolicy::default()
                        .backoff_hint(&error)
                        .is_none_or(|hint| hint <= delay)
                {
                    retry = false;
                    sleep(delay).await;
                    continue;
                }
                if let RpcError::ErrorResp(payload) = &mut error {
                    if matches!(code, 429 | 503) {
                        payload.message = if monthly {
                            "Monthly capacity exhausted"
                        } else {
                            "RPC provider unavailable"
                        }
                        .into();
                        payload.data = None;
                    }
                }
                error!(
                    method,
                    code,
                    monthly,
                    elapsed_ms = start.elapsed().as_millis(),
                    "RPC request failed"
                );
                return Err(error);
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::provider::{create_retry_client, RelayerProvider};
    use axum::{http::StatusCode, routing::post, Json, Router};
    use serde_json::{json, Value};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    async fn fixture(errors: Vec<(u16, Value)>) -> (Arc<RelayerProvider>, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v2/test-credential", listener.local_addr().unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let errors = Arc::new(errors);
        let app = Router::new().route(
            "/v2/test-credential",
            post(move |Json(req): Json<Value>| {
                let index = count.fetch_add(1, Ordering::SeqCst);
                let (status, mut reply) =
                    errors.get(index).cloned().unwrap_or((200, json!({"result":"0x1"})));
                reply["id"] = req["id"].clone();
                reply["jsonrpc"] = json!("2.0");
                async move { (StatusCode::from_u16(status).unwrap(), Json(reply)) }
            }),
        );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (create_retry_client(&url).await.unwrap(), calls)
    }

    #[tokio::test]
    async fn transient_read_recovers_once_and_stops_on_repeated_throttling() {
        let (provider, calls) = fixture(vec![
            (503, json!({})),
            (200, json!({"result":"0x1"})),
            (200, json!({"error":{"code":429,"message":"too many requests"}})),
            (429, json!({"error":{"message":"test-credential"}})),
        ])
        .await;
        assert_eq!(provider.get_chain_id().await.unwrap(), 1);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let err = provider.get_chain_id().await.unwrap_err();
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        assert!(!format!("{err:?}").contains("test-credential"));
    }

    #[tokio::test]
    async fn monthly_capacity_blocks_followup_work_for_this_client_only() {
        for status in [429, 200] {
            let (provider, calls) = fixture(vec![(
                status,
                json!({
                    "error":{"code":429,"message":"Monthly capacity limit exceeded"}
                }),
            )])
            .await;
            assert!(provider.get_chain_id().await.is_err());
            assert!(provider.get_block_number().await.is_err());
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            let (healthy, _) = fixture(vec![]).await;
            assert_eq!(healthy.get_chain_id().await.unwrap(), 1);
            let transport = provider
                .client()
                .transport()
                .as_any()
                .downcast_ref::<super::RpcTransport>()
                .unwrap();
            *transport.exhausted_until.lock().unwrap() = Some(tokio::time::Instant::now());
            assert_eq!(provider.get_chain_id().await.unwrap(), 1);
            assert_eq!(calls.load(Ordering::SeqCst), 2);
        }
    }

    #[tokio::test]
    async fn writes_unknown_methods_and_mixed_batches_are_never_replayed() {
        let (provider, calls) =
            fixture(vec![(503, json!({})), (429, json!({})), (503, json!({}))]).await;
        assert!(provider.send_raw_transaction(&[1]).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let client = provider.client();
        assert!(client.request::<_, Value>("custom_method", ()).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let mut batch = alloy::rpc::client::BatchRequest::new(client);
        let _read = batch.add_call::<_, Value>("eth_chainId", &()).unwrap();
        let _write = batch.add_call::<_, Value>("eth_sendRawTransaction", &["0x01"]).unwrap();
        assert!(batch.send().await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn long_backoff_is_not_retried_and_provider_details_do_not_escape() {
        let (provider, calls) = fixture(vec![(200, json!({
            "error":{"code":429,"message":"test-credential: try again in 60s","data":"test-credential"}
        }))]).await;
        let error = provider.get_chain_id().await.unwrap_err();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(error.as_error_resp().unwrap().code, 429);
        assert!(!format!("{error:?}").contains("test-credential"));

        let url = "http://127.0.0.1:0/v2/test-credential";
        let err = create_retry_client(url).await.unwrap().get_chain_id().await.unwrap_err();
        assert!(!format!("{err:?}").contains("test-credential"));
    }

    #[tokio::test]
    async fn deterministic_revert_retains_its_data_without_retry() {
        let (provider, calls) = fixture(vec![(
            200,
            json!({
                "error":{"code":3,"message":"execution reverted","data":"0xdeadbeef"}
            }),
        )])
        .await;
        let err = provider.client().request::<_, Value>("eth_call", ()).await.unwrap_err();
        assert_eq!(
            err.as_error_resp().unwrap().as_revert_data().unwrap().as_ref(),
            &[0xde, 0xad, 0xbe, 0xef]
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
