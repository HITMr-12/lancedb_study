// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::sync::Arc;

use bytes::Bytes;
use object_store::Result as OSResult;
use tokio::sync::{broadcast, Mutex};

/// A Clone-safe result type for broadcast channels.
/// `object_store::Error` does not implement `Clone`, so we wrap it
/// as a String for broadcast purposes.
#[derive(Clone)]
enum SharedResult {
    Ok(Bytes),
    Err(String),
}

impl SharedResult {
    fn from_result(result: &OSResult<Bytes>) -> Self {
        match result {
            Ok(data) => SharedResult::Ok(data.clone()),
            Err(e) => SharedResult::Err(e.to_string()),
        }
    }

    fn into_result(self) -> OSResult<Bytes> {
        match self {
            SharedResult::Ok(data) => Ok(data),
            SharedResult::Err(msg) => Err(object_store::Error::Generic {
                store: "RangeCacheStore",
                source: Box::new(io::Error::new(io::ErrorKind::Other, msg)),
            }),
        }
    }
}

/// Manages in-flight remote requests, merging concurrent calls for the same key
/// into a single back-to-source fetch.
///
/// Uses a `broadcast::channel` per key: the first caller spawns a task that
/// fetches and broadcasts the result; subsequent callers wait on the receiver.
/// On completion (success or error) the channel is removed from the map.
pub struct SingleFlight {
    inflight: Mutex<HashMap<String, broadcast::Receiver<SharedResult>>>,
}

impl SingleFlight {
    pub fn new() -> Self {
        Self {
            inflight: Mutex::new(HashMap::new()),
        }
    }

    /// Execute `fetch_fn` once for `key`, sharing the result with all concurrent
    /// callers that request the same key.
    ///
    /// Application scenario: 10 concurrent queries read the same IVF partition
    /// data page → only 1 remote Range GET is issued.
    pub async fn do_or_join<F, Fut>(
        self: &Arc<Self>,
        key: String,
        fetch_fn: F,
    ) -> OSResult<Bytes>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = OSResult<Bytes>> + Send,
    {
        // Check if there's already an in-flight request for this key
        {
            let inflight = self.inflight.lock().await;
            if let Some(rx) = inflight.get(&key) {
                let mut rx = rx.resubscribe();
                drop(inflight);
                match rx.recv().await {
                    Ok(result) => return result.into_result(),
                    Err(broadcast::error::RecvError::Closed)
                    | Err(broadcast::error::RecvError::Lagged(_)) => {
                        // Sender was dropped or we lagged — fall through to re-fetch.
                    }
                }
            }
        }

        // No in-flight request or the channel was closed — start a new one
        let (tx, rx) = broadcast::channel::<SharedResult>(1);

        {
            let mut inflight = self.inflight.lock().await;
            // Double-check: another task may have inserted between our checks
            if let Some(existing) = inflight.get(&key) {
                let mut rx = existing.resubscribe();
                drop(inflight);
                match rx.recv().await {
                    Ok(result) => return result.into_result(),
                    Err(_) => { /* fall through */ }
                }
            } else {
                inflight.insert(key.clone(), rx);
            }
        }

        // Execute the fetch
        let result = fetch_fn().await;

        // Broadcast result to all waiters
        let _ = tx.send(SharedResult::from_result(&result));

        // Clean up
        {
            let mut inflight = self.inflight.lock().await;
            inflight.remove(&key);
        }

        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    #[tokio::test]
    async fn test_single_fetch_for_concurrent_same_key() {
        let sf = Arc::new(SingleFlight::new());
        let call_count = Arc::new(AtomicU32::new(0));

        let mut handles = Vec::new();
        for _ in 0..10 {
            let sf = sf.clone();
            let call_count = call_count.clone();
            handles.push(tokio::spawn(async move {
                sf.do_or_join("key:100".to_string(), move || {
                    let call_count = call_count.clone();
                    async move {
                        call_count.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        Ok(Bytes::from_static(b"shared_result"))
                    }
                })
                .await
            }));
        }

        let mut results = Vec::new();
        for h in handles {
            results.push(h.await.unwrap().unwrap());
        }

        assert_eq!(call_count.load(Ordering::SeqCst), 1);
        for r in &results {
            assert_eq!(r, &Bytes::from_static(b"shared_result"));
        }
    }

    #[tokio::test]
    async fn test_different_keys_independent() {
        let sf = Arc::new(SingleFlight::new());
        let call_count = Arc::new(AtomicU32::new(0));

        let call_count1 = call_count.clone();
        let call_count2 = call_count.clone();

        let (r1, r2) = tokio::join!(
            sf.do_or_join("key:100".to_string(), move || {
                let call_count = call_count1.clone();
                async move {
                    call_count.fetch_add(1, Ordering::SeqCst);
                    Ok(Bytes::from_static(b"data_A"))
                }
            }),
            sf.do_or_join("key:200".to_string(), move || {
                let call_count = call_count2.clone();
                async move {
                    call_count.fetch_add(1, Ordering::SeqCst);
                    Ok(Bytes::from_static(b"data_B"))
                }
            }),
        );

        assert_eq!(call_count.load(Ordering::SeqCst), 2);
        assert_eq!(r1.unwrap(), Bytes::from_static(b"data_A"));
        assert_eq!(r2.unwrap(), Bytes::from_static(b"data_B"));
    }

    #[tokio::test]
    async fn test_error_propagation() {
        let sf = Arc::new(SingleFlight::new());

        let mut handles = Vec::new();
        for _ in 0..10 {
            let sf = sf.clone();
            handles.push(tokio::spawn(async move {
                sf.do_or_join("error_key".to_string(), || async {
                    Err(object_store::Error::Generic {
                        store: "test",
                        source: Box::new(std::io::Error::new(
                            std::io::ErrorKind::ConnectionRefused,
                            "simulated_failure",
                        )),
                    })
                })
                .await
            }));
        }

        for h in handles {
            assert!(h.await.unwrap().is_err());
        }
    }

    #[tokio::test]
    async fn test_cleanup_after_success() {
        let sf = Arc::new(SingleFlight::new());
        let call_count = Arc::new(AtomicU32::new(0));

        // First batch: 5 concurrent, merged to 1 fetch
        {
            let mut handles = Vec::new();
            for _ in 0..5 {
                let sf = sf.clone();
                let call_count = call_count.clone();
                handles.push(tokio::spawn(async move {
                    sf.do_or_join("key:100".to_string(), move || {
                        let call_count = call_count.clone();
                        async move {
                            call_count.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            Ok(Bytes::from_static(b"batch1"))
                        }
                    })
                    .await
                }));
            }
            for h in handles {
                h.await.unwrap().unwrap();
            }
        }

        // Second batch (after cleanup) — should trigger a new fetch
        let call_count_batch2 = call_count.clone();
        let r = sf
            .do_or_join("key:100".to_string(), move || {
                let call_count = call_count_batch2.clone();
                async move {
                    call_count.fetch_add(1, Ordering::SeqCst);
                    Ok(Bytes::from_static(b"batch2"))
                }
            })
            .await
            .unwrap();

        assert_eq!(r, Bytes::from_static(b"batch2"));
        assert_eq!(call_count.load(Ordering::SeqCst), 2);
    }
}
