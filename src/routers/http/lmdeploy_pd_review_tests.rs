#![cfg(all(test, feature = "cpu", feature = "ready"))]

use super::*;
use crate::config::{PolicyConfig, RouterConfig, RoutingMode};
use crate::policies::{CacheAwareCandidate, CacheAwarePolicy};
use crate::server::AppContext;
use axum::{
    extract::State,
    routing::{get, post},
    Json, Router,
};
use std::sync::atomic::AtomicUsize;
use tokio::sync::Notify;

#[derive(Default)]
struct PeerState {
    init_calls: AtomicUsize,
    active_init: AtomicUsize,
    max_init: AtomicUsize,
    drop_calls: AtomicUsize,
    decode_calls: AtomicUsize,
    fail_and_block_init: AtomicBool,
    first_init: Notify,
    second_init: Notify,
    release_first: Notify,
    release_second: Notify,
    stream_end: Notify,
}

struct Peer {
    url: String,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Peer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn peer(state: Arc<PeerState>, prefill: bool) -> Peer {
    async fn initialize(State(s): State<Arc<PeerState>>) -> Response {
        let active = s.active_init.fetch_add(1, Ordering::SeqCst) + 1;
        s.max_init.fetch_max(active, Ordering::SeqCst);
        let call = s.init_calls.fetch_add(1, Ordering::SeqCst) + 1;
        if s.fail_and_block_init.load(Ordering::SeqCst) {
            if call == 1 {
                s.first_init.notify_one();
                s.release_first.notified().await;
                s.active_init.fetch_sub(1, Ordering::SeqCst);
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            if call == 2 {
                s.second_init.notify_one();
                s.release_second.notified().await;
            }
        }
        s.active_init.fetch_sub(1, Ordering::SeqCst);
        Json(json!({"status":1,"engine_endpoint_info":{},"kvtransfer_endpoint_info":[]}))
            .into_response()
    }
    let app = Router::new()
        .route(
            "/distserve/engine_info",
            get(|| async { Json(json!({"tp_size":1})) }),
        )
        .route("/distserve/p2p_initialize", post(initialize))
        .route(
            "/distserve/p2p_connect",
            post(|| async { Json(json!({"status":1})) }),
        )
        .route(
            "/distserve/p2p_drop_connect",
            post(|State(s): State<Arc<PeerState>>| async move {
                s.drop_calls.fetch_add(1, Ordering::SeqCst);
                Json(json!({"status":1}))
            }),
        )
        .route(
            "/distserve/free_cache",
            post(|| async { Json(json!({"status":1})) }),
        )
        .route(
            "/v1/chat/completions",
            post(
                move |State(s): State<Arc<PeerState>>, Json(body): Json<Value>| async move {
                    if prefill {
                        if let Some(status) = body.get("prefill_error").and_then(Value::as_u64) {
                            return (
                                StatusCode::from_u16(status as u16).unwrap(),
                                [("retry-after", "7")],
                                Json(json!({"error":{"code":"prefill_rejected"}})),
                            )
                                .into_response();
                        }
                        return Json(
                            json!({"id":42,"cache_block_ids":[10,11],"remote_token_ids":[21]}),
                        )
                        .into_response();
                    }
                    s.decode_calls.fetch_add(1, Ordering::SeqCst);
                    if let Some(status) = body.get("decode_error").and_then(Value::as_u64) {
                        return (
                            StatusCode::from_u16(status as u16).unwrap(),
                            Json(json!({"error":"rejected"})),
                        )
                            .into_response();
                    }
                    if body.get("stream").and_then(Value::as_bool) == Some(true) {
                        let fail = body
                            .get("stream_error")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        let stream = futures_util::stream::once(async {
                            Ok::<_, std::io::Error>("data: first\n\n")
                        })
                        .chain(futures_util::stream::once(async move {
                            s.stream_end.notified().await;
                            if fail {
                                Err(std::io::Error::other("fixture body failure"))
                            } else {
                                Ok("data: [DONE]\n\n")
                            }
                        }));
                        return Response::new(Body::from_stream(stream));
                    }
                    Json(json!({"choices":[{"message":{"content":"ok"}}]})).into_response()
                },
            ),
        )
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    Peer { url, task }
}

async fn empty_router(dummy: bool) -> LMDeployPDRouter {
    let config = RouterConfig {
        mode: RoutingMode::LMDeployPrefillDecode {
            prefill_urls: vec![],
            decode_urls: vec![],
            prefill_policy: None,
            decode_policy: None,
            migration_protocol: LMDeployMigrationProtocol::Rdma,
            rdma_config: None,
            dummy_prefill: dummy,
        },
        policy: PolicyConfig::RoundRobin,
        ..Default::default()
    };
    let ctx = Arc::new(
        AppContext::new(
            config,
            reqwest::Client::builder().no_proxy().build().unwrap(),
            64,
            None,
            vec![],
        )
        .unwrap(),
    );
    ctx.policy_registry
        .set_prefill_policy(Arc::new(CacheAwarePolicy::new()));
    ctx.policy_registry
        .set_decode_policy(Arc::new(CacheAwarePolicy::new()));
    let mut router = LMDeployPDRouter::new(
        vec![],
        vec![],
        LMDeployMigrationProtocol::Rdma,
        None,
        dummy,
        &ctx,
    )
    .await
    .unwrap();
    router.http_client = reqwest::Client::builder().no_proxy().build().unwrap();
    router
}

async fn request(router: &LMDeployPDRouter, body: Value) -> Response {
    let p = router
        .pd_router
        .worker_registry
        .get_prefill_workers()
        .first()
        .cloned();
    let d = router.pd_router.worker_registry.get_decode_workers()[0].clone();
    router
        .process_lmd_two_stage_request(body, p, d, "/v1/chat/completions", None)
        .await
        .unwrap()
}

#[tokio::test]
async fn prefill_http_errors_preserve_status_body_and_headers() {
    let state = Arc::new(PeerState::default());
    let p = peer(state.clone(), true).await;
    let d = peer(state.clone(), false).await;
    let router = empty_router(false).await;
    router
        .register_prefill_server_unchecked(p.url.clone())
        .unwrap();
    router
        .register_decode_server_unchecked(d.url.clone())
        .unwrap();
    for code in [400, 401, 429] {
        let response = request(&router, json!({"prefill_error":code})).await;
        assert_eq!(response.status().as_u16(), code);
        assert_eq!(response.headers()["retry-after"], "7");
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap(),
            json!({"error":{"code":"prefill_rejected"}})
        );
        assert_eq!(state.decode_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            router.pd_router.worker_registry.get_prefill_workers()[0].load(),
            0
        );
    }
}

#[tokio::test]
async fn request_rejections_do_not_drop_a_shared_streaming_connection() {
    let state = Arc::new(PeerState::default());
    let p = peer(state.clone(), true).await;
    let d = peer(state.clone(), false).await;
    let router = empty_router(false).await;
    router
        .register_prefill_server_unchecked(p.url.clone())
        .unwrap();
    router
        .register_decode_server_unchecked(d.url.clone())
        .unwrap();
    let response = request(&router, json!({"stream":true})).await;
    let mut stream = response.into_body().into_data_stream();
    assert!(stream.next().await.unwrap().is_ok());
    for code in [400, 429] {
        let response = request(&router, json!({"decode_error":code})).await;
        assert_eq!(response.status().as_u16(), code);
        axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(state.drop_calls.load(Ordering::SeqCst), 0);
    }
    assert_eq!(state.init_calls.load(Ordering::SeqCst), 2);
    state.stream_end.notify_one();
    while let Some(chunk) = stream.next().await {
        chunk.unwrap();
    }
    let response = request(&router, json!({})).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(state.init_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn decode_load_lasts_until_completion_body_error_or_disconnect() {
    for outcome in ["complete", "error", "disconnect"] {
        let state = Arc::new(PeerState::default());
        let d = peer(state.clone(), false).await;
        let router = empty_router(true).await;
        router
            .register_decode_server_unchecked(d.url.clone())
            .unwrap();
        let worker = router.pd_router.worker_registry.get_decode_workers()[0].clone();
        let response = request(
            &router,
            json!({"stream":true,"stream_error":outcome=="error"}),
        )
        .await;
        assert_eq!(worker.load(), 1);
        let mut stream = response.into_body().into_data_stream();
        assert!(stream.next().await.unwrap().is_ok());
        assert_eq!(worker.load(), 1);
        if outcome == "disconnect" {
            drop(stream);
        } else {
            state.stream_end.notify_one();
            let mut failed = false;
            while let Some(item) = stream.next().await {
                failed |= item.is_err();
            }
            assert_eq!(failed, outcome == "error");
        }
        assert_eq!(worker.load(), 0);
    }
}

#[tokio::test]
async fn failed_initialization_keeps_waiters_and_new_arrivals_serialized() {
    let state = Arc::new(PeerState::default());
    state.fail_and_block_init.store(true, Ordering::SeqCst);
    let p = peer(state.clone(), true).await;
    let router = Arc::new(empty_router(false).await);
    let acquire = || {
        let router = router.clone();
        let url = p.url.clone();
        tokio::spawn(async move { router.ensure_p2p_connection(&url, &url).await })
    };
    let first = acquire();
    state.first_init.notified().await;
    let second = acquire();
    tokio::task::yield_now().await;
    state.release_first.notify_one();
    assert!(first.await.unwrap().is_err());
    state.second_init.notified().await;
    let third = acquire();
    // Give a competing initializer time to reach the peer if serialization broke.
    assert!(tokio::time::timeout(Duration::from_millis(50), async {
        while state.max_init.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .is_err());
    state.release_second.notify_one();
    drop(second.await.unwrap().unwrap());
    drop(third.await.unwrap().unwrap());
    assert_eq!(state.max_init.load(Ordering::SeqCst), 1);
    assert_eq!(router.p2p_pool.len(), 1);
}

#[tokio::test]
async fn reconnection_waits_for_existing_leases() {
    let state = Arc::new(PeerState::default());
    let p = peer(state.clone(), true).await;
    let router = Arc::new(empty_router(false).await);
    let lease = router.ensure_p2p_connection(&p.url, &p.url).await.unwrap();
    lease.invalidate();
    let next = {
        let router = router.clone();
        let url = p.url.clone();
        tokio::spawn(async move { router.ensure_p2p_connection(&url, &url).await })
    };
    tokio::task::yield_now().await;
    assert_eq!(state.drop_calls.load(Ordering::SeqCst), 0);
    assert!(!next.is_finished());
    drop(lease);
    let next = tokio::time::timeout(Duration::from_secs(5), next)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(state.drop_calls.load(Ordering::SeqCst), 2);
    assert_eq!(state.init_calls.load(Ordering::SeqCst), 4);
    drop(next);
}

#[tokio::test]
async fn dynamic_registration_updates_stage_cache_affinity_and_removal() {
    let router = empty_router(false).await;
    for prefill in [true, false] {
        let url = if prefill {
            "http://prefill:8000"
        } else {
            "http://decode:8000"
        };
        if prefill {
            router
                .register_prefill_server_unchecked(url.into())
                .unwrap();
        } else {
            router.register_decode_server_unchecked(url.into()).unwrap();
        }
        let workers = if prefill {
            router.pd_router.worker_registry.get_prefill_workers()
        } else {
            router.pd_router.worker_registry.get_decode_workers()
        };
        for worker in &workers {
            worker.set_healthy(true);
        }
        let policy = if prefill {
            router.policy_registry.get_prefill_policy()
        } else {
            router.policy_registry.get_decode_policy()
        };
        let text = "a shared conversation prefix".repeat(20);
        assert_eq!(policy.select_worker(&workers, Some(&text)), Some(0));
        let cache = policy.as_any().downcast_ref::<CacheAwarePolicy>().unwrap();
        let candidates = [CacheAwareCandidate {
            target_id: url,
            kv_pressure: 0.0,
        }];
        assert_eq!(
            cache
                .evaluate_initial_placement(workers[0].model_id(), &text, &candidates)
                .unwrap()
                .match_rate,
            1.0
        );
        if prefill {
            router.remove_prefill_server(url).await.unwrap();
        } else {
            router.remove_decode_server(url).await.unwrap();
        }
        assert_eq!(
            cache
                .evaluate_initial_placement(workers[0].model_id(), &text, &candidates)
                .unwrap()
                .match_rate,
            0.0
        );
    }
}

#[tokio::test]
async fn readiness_matches_dummy_prefill_and_worker_health() {
    for dummy in [true, false] {
        let router = empty_router(dummy).await;
        assert_eq!(router.readiness().status(), StatusCode::SERVICE_UNAVAILABLE);
        router
            .register_decode_server_unchecked("http://decode:8000".into())
            .unwrap();
        let decode = router.pd_router.worker_registry.get_decode_workers()[0].clone();
        decode.set_healthy(true);
        assert_eq!(
            router.readiness().status(),
            if dummy {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            }
        );
        router
            .register_prefill_server_unchecked("http://prefill:8000".into())
            .unwrap();
        let prefill = router.pd_router.worker_registry.get_prefill_workers()[0].clone();
        prefill.set_healthy(true);
        assert_eq!(router.readiness().status(), StatusCode::OK);
        prefill.set_healthy(false);
        assert_eq!(
            router.readiness().status(),
            if dummy {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            }
        );
        decode.set_healthy(false);
        assert_eq!(router.readiness().status(), StatusCode::SERVICE_UNAVAILABLE);
    }
}
