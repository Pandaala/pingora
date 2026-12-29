// Copyright 2026 Cloudflare, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! End-to-end coverage for an H2 upstream that answers in full and then simply
//! STOPS, without the RST_STREAM(NO_ERROR) of RFC 9113 section 8.1 and without
//! ever granting another byte of request-body flow-control window.
//!
//! `h2` reports "the stream closed" and "the stream was reset", but nothing
//! distinguishes a peer that is about to grant window from one that never will,
//! so a `poll_capacity` wait has no end of its own. The proxy awaits the
//! request-body write INLINE in its duplex loop, so that wait does not merely
//! leak a task: it stops the loop draining the upstream response tasks too, and
//! the client is answered never -- with a complete response sitting in the
//! proxy's own buffer.

mod utils;

use bytes::Bytes;
use http::{Response, StatusCode};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use utils::server_utils::init_without_mock_origin;

/// Big enough that the proxy is provably still writing request body: the origin
/// never reads it, so everything past one h2 flow-control window sits blocked
/// in the pump.
const UPLOAD_LEN: usize = 1024 * 1024;

const RESPONSE_BODY: &str = "the complete response body";

#[derive(Clone, Copy, Debug)]
enum EarlyReply {
    Headers,
    EmptyData,
    InvalidLength,
    Silent,
    ResumeUpload,
}

// Exhaust the receive window before replying. Keep driving the connection
// and retain the request stream so neither a reset nor EOF unblocks the writer.
async fn post_after_window_fills(reply: EarlyReply, timeout_ms: Option<u64>) -> reqwest::Response {
    init_without_mock_origin();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (observed, received) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let (io, _) = listener.accept().await.unwrap();
        let mut conn = h2::server::handshake(io).await.unwrap();
        let (req, mut respond) = conn.accept().await.unwrap().unwrap();
        let mut body = req.into_body();
        let exchange = async {
            let mut bytes = 0;
            while bytes < 65_535 {
                bytes += body.data().await.unwrap().unwrap().len();
            }
            // Let the proxy enter its next capacity wait before sending HEADERS.
            tokio::time::sleep(Duration::from_millis(80)).await;
            if !matches!(reply, EarlyReply::Silent) {
                let response = Response::builder()
                    .status(StatusCode::PAYLOAD_TOO_LARGE)
                    .header("x-origin", "upload-limit")
                    .header(
                        "content-length",
                        if matches!(reply, EarlyReply::InvalidLength) {
                            "1"
                        } else {
                            "0"
                        },
                    )
                    .body(())
                    .unwrap();
                let data = matches!(reply, EarlyReply::EmptyData);
                let mut send = respond.send_response(response, !data).unwrap();
                if data {
                    send.send_data(Bytes::new(), true).unwrap();
                }
            }
            if matches!(reply, EarlyReply::ResumeUpload) {
                tokio::time::sleep(Duration::from_millis(80)).await;
                body.flow_control().release_capacity(bytes).unwrap();
                while let Some(chunk) = body.data().await {
                    let n = chunk.unwrap().len();
                    bytes += n;
                    body.flow_control().release_capacity(n).unwrap();
                }
            }
            observed.send(bytes).unwrap();
        };
        tokio::select! {
            () = exchange => {}
            _ = conn.accept() => panic!("unexpected retry or connection close"),
        }
        while conn.accept().await.is_some() {}
    });
    let response = post_through_proxy(port, timeout_ms, None).await.unwrap();
    let bytes = tokio::time::timeout(Duration::from_secs(5), received)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        bytes,
        if matches!(reply, EarlyReply::ResumeUpload) {
            UPLOAD_LEN
        } else {
            65_535
        }
    );
    response
}

async fn assert_early_413(reply: EarlyReply, timeout_ms: Option<u64>) {
    let start = Instant::now();
    let response = post_after_window_fills(reply, timeout_ms).await;
    assert_eq!(
        response.status(),
        StatusCode::PAYLOAD_TOO_LARGE,
        "{reply:?}"
    );
    assert_eq!(response.headers()["x-origin"], "upload-limit");
    assert!(response.bytes().await.unwrap().is_empty());
    assert!(start.elapsed() < Duration::from_secs(if timeout_ms.is_some() { 5 } else { 30 }));
}

#[tokio::test]
async fn stalled_upload_preserves_413_with_either_end_frame() {
    assert_early_413(EarlyReply::EmptyData, Some(600)).await;
    assert_early_413(EarlyReply::Headers, Some(600)).await;
}

#[tokio::test]
async fn stalled_upload_preserves_header_only_413_on_default_floor() {
    assert_early_413(EarlyReply::Headers, None).await;
}

#[tokio::test]
async fn header_only_413_does_not_stop_a_progressing_upload() {
    assert_early_413(EarlyReply::ResumeUpload, Some(600)).await;
}

#[tokio::test]
async fn stalled_upload_requires_a_valid_response() {
    for reply in [EarlyReply::Silent, EarlyReply::InvalidLength] {
        let response = post_after_window_fills(reply, Some(600)).await;
        assert!(response.status().is_server_error(), "{reply:?}");
        assert!(!response.headers().contains_key("x-origin"));
    }
}

/// Spawn a cleartext-h2 origin that answers ONE request and then goes quiet:
/// it never reads the request body, never resets the stream, and keeps the
/// connection open. One request only.
///
/// `end_stream` picks which half of the discrimination this origin plays:
/// - `true`: the response is COMPLETE, so the wire END_STREAM flag is set and
///   abandoning the upload is safe.
/// - `false`: the response is TRUNCATED -- no END_STREAM ever appears -- so
///   there is no evidence, and the exchange must still fail.
async fn spawn_answer_then_withhold_window_origin(end_stream: bool) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (io, _) = listener.accept().await.unwrap();
        let mut conn = h2::server::handshake(io).await.unwrap();
        // Bound the request rather than dropping it: holding the `RecvStream`
        // without polling it is what keeps the stream's receive window shut.
        let (_req, mut send_resp) = conn.accept().await.unwrap().unwrap();
        let resp = Response::builder().status(StatusCode::OK).body(()).unwrap();
        let mut send_stream = send_resp.send_response(resp, false).unwrap();
        send_stream
            .send_data(Bytes::from(RESPONSE_BODY), end_stream)
            .unwrap();
        // Drive the connection so the response frames flush, but accept nothing
        // and read no body: no RST_STREAM, no WINDOW_UPDATE, ever.
        while conn.accept().await.is_some() {}
    });
    port
}

async fn post_through_proxy(
    port: u16,
    write_timeout_ms: Option<u64>,
    read_timeout_ms: Option<u64>,
) -> reqwest::Result<reqwest::Response> {
    let mut req = reqwest::Client::new()
        .post("http://127.0.0.1:6147/upload")
        .header("x-h2", "true")
        .header("x-port", port.to_string());
    if let Some(ms) = write_timeout_ms {
        req = req.header("x-write-timeout-ms", ms.to_string());
    }
    // Only the truncated case needs one: that origin never ends its response
    // body, so without an upstream read deadline the exchange would be bounded
    // only by the client's own timeout.
    if let Some(ms) = read_timeout_ms {
        req = req.header("x-read-timeout-ms", ms.to_string());
    }
    req.body("x".repeat(UPLOAD_LEN))
        .timeout(Duration::from_secs(60))
        .send()
        .await
}

/// The configured-deadline path, which is what a consumer that sets
/// `peer.options.write_timeout` gets. The expired write window plus the wire
/// END_STREAM flag is the conjunction that says "answered in full, and now
/// withholding capacity", and the complete response must be delivered rather
/// than turned into a 502.
#[tokio::test]
async fn h2_upstream_withholding_capacity_after_a_complete_response_delivers_it() {
    init_without_mock_origin();
    let port = spawn_answer_then_withhold_window_origin(true).await;
    let start = Instant::now();
    let res = post_through_proxy(port, Some(300), None)
        .await
        .expect("the complete response must be delivered, not turned into an error");
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.text().await.unwrap(), RESPONSE_BODY);
    assert!(
        start.elapsed() < Duration::from_secs(20),
        "the exchange must complete on the configured write deadline, not hang"
    );
}

/// The same shape with NO deadline configured anywhere, which before the stall
/// probe existed was an unbounded wait: no `write_timeout`, no reset, no window
/// update, and h2 with nothing to report. Bounded completion is the whole
/// assertion -- the probe is what supplies the bound.
#[tokio::test]
async fn h2_upstream_withholding_capacity_is_bounded_without_a_write_timeout() {
    init_without_mock_origin();
    let port = spawn_answer_then_withhold_window_origin(true).await;
    let start = Instant::now();
    let res = post_through_proxy(port, None, None)
        .await
        .expect("an unbounded write must not hold the response hostage forever");
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.text().await.unwrap(), RESPONSE_BODY);
    assert!(
        start.elapsed() < Duration::from_secs(40),
        "the stall probe must bound the wait"
    );
}

/// The no-evidence mirror case: with no configured write or read timeout, the
/// H2 writer's internal progress floor must fail the exchange instead of
/// waiting forever. Unlike the complete-response case above, there is no
/// END_STREAM evidence that could authorize upload abandonment or success.
#[tokio::test]
async fn h2_upstream_withholding_capacity_without_end_stream_fails_on_the_default_floor() {
    init_without_mock_origin();
    let port = spawn_answer_then_withhold_window_origin(false).await;
    let start = Instant::now();
    match post_through_proxy(port, None, None).await {
        // Response headers and a partial body may already be committed before
        // the request writer reaches its floor. If they are, the body must
        // fail; otherwise a generated 5xx is the expected bounded failure.
        Ok(res) => {
            let status = res.status();
            let body = res.text().await;
            assert!(
                status.is_server_error() || body.is_err(),
                "a response without END_STREAM must not become complete when the default \
                 H2 write floor expires: status={status}, body={body:?}"
            );
        }
        Err(_) => { /* connection error is an acceptable failure shape */ }
    }
    assert!(
        start.elapsed() < Duration::from_secs(40),
        "the default H2 write floor must bound the exchange"
    );
}

/// The negative control, and the reason the wire flag is half of the
/// conjunction rather than the whole of it: the very same withheld window
/// against a TRUNCATED response must still fail the exchange. Nothing about a
/// stalled write may be read as evidence that the response is whole.
#[tokio::test]
async fn h2_upstream_withholding_capacity_still_fails_a_truncated_response() {
    init_without_mock_origin();
    let port = spawn_answer_then_withhold_window_origin(false).await;
    match post_through_proxy(port, Some(300), Some(1000)).await {
        // Depending on whether the response header wins the race against the
        // write timeout, failure surfaces either as a generated 5xx or as an
        // incomplete already-started response body.
        Ok(res) => {
            let status = res.status();
            let body = res.text().await;
            assert!(
                status.is_server_error() || body.is_err(),
                "a response the origin never flagged complete must not read as a \
                 complete body just because the request-body write stalled: \
                 status={status}, body={body:?}"
            );
        }
        Err(_) => { /* connection error is an acceptable shape of the same failure */ }
    }
}
