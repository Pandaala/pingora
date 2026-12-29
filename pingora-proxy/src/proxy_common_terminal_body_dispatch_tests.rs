// Copyright 2026 Cloudflare, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::*;
use crate::response_pipeline::{normalize_trailers, TerminalBodyDispatch};
use crate::UpstreamResponseBodyEvent;
use http::HeaderMap;
use pingora_core::protocols::http::HttpTask;
use pingora_error::ErrorType::InternalError;
use pingora_http::ResponseHeader;

fn header(eos: bool) -> HttpTask {
    HttpTask::Header(Box::new(ResponseHeader::build(200, None).unwrap()), eos)
}

fn body(eos: bool) -> HttpTask {
    HttpTask::Body(Some(Bytes::from_static(b"chunk")), eos)
}

fn trailer() -> HttpTask {
    HttpTask::Trailer(Some(Box::default()))
}

fn failed() -> HttpTask {
    HttpTask::Failed(Error::explain(InternalError, "upstream aborted"))
}

/// Feed a whole response through one latch and collect, for each task,
/// whether it dispatched the terminal callback.
fn dispatches(tasks: &[HttpTask]) -> Vec<Option<UpstreamResponseBodyEvent>> {
    let mut latch = TerminalBodyDispatch::default();
    tasks.iter().map(|t| latch.claim_for(t)).collect()
}

/// The defect this latch exists for: H2 puts END_STREAM on the trailers
/// HEADERS frame, so every DATA frame arrives with `eos = false`. The
/// `Trailer` must dispatch, and the `Done` behind it must not repeat it.
#[test]
fn trailered_response_dispatches_once_on_the_trailer() {
    assert_eq!(
        dispatches(&[
            header(false),
            body(false),
            body(false),
            trailer(),
            HttpTask::Done
        ]),
        [
            None,
            None,
            None,
            Some(UpstreamResponseBodyEvent::TerminalBeforeTrailers),
            None
        ]
    );
}

#[test]
fn bare_done_dispatches_when_nothing_claimed_the_termination() {
    assert_eq!(
        dispatches(&[header(false), body(false), HttpTask::Done]),
        [
            None,
            None,
            Some(UpstreamResponseBodyEvent::TerminalWithoutTrailers)
        ]
    );
}

/// `Header(_, true)` is 204/304/HEAD/`CL:0`: the `terminal_header` branch
/// already runs `terminal_upstream_body_filter` for it.
#[test]
fn terminal_header_claims_without_dispatching() {
    assert_eq!(dispatches(&[header(true), HttpTask::Done]), [None, None]);
}

/// `Body(_, true)` carries `eos = true` into the body filter itself.
#[test]
fn terminal_body_claims_without_dispatching() {
    assert_eq!(
        dispatches(&[header(false), body(false), body(true), HttpTask::Done]),
        [None, None, None, None]
    );
}

/// A trailer arriving after a body task already ended the stream is not a
/// second termination.
#[test]
fn trailer_after_terminal_body_does_not_dispatch() {
    assert_eq!(
        dispatches(&[body(true), trailer(), HttpTask::Done]),
        [None, None, None]
    );
}

/// An aborted response must never be told its truncated body was complete,
/// and the `Done` that may follow the error must not say it either.
#[test]
fn failed_never_dispatches_and_suppresses_a_following_done() {
    assert_eq!(
        dispatches(&[header(false), body(false), failed(), HttpTask::Done]),
        [None, None, None, None]
    );
}

/// `Trailer(None)` is still a termination observation: `upstream_filter`
/// skips it (its match arm is `Trailer(Some(..))`), so if it were ignored
/// here the following `Done` would dispatch a second time.
#[test]
fn empty_trailer_claims_the_termination() {
    assert_eq!(
        dispatches(&[body(false), HttpTask::Trailer(None), HttpTask::Done]),
        [
            None,
            Some(UpstreamResponseBodyEvent::TerminalWithoutTrailers),
            None
        ]
    );
}

/// Released bytes must inherit the response's body variant so
/// `write_response_tasks` keeps routing them down the post-upgrade duplex
/// path. The terminal `Done` itself carries no variant.
#[test]
fn upgraded_body_is_remembered_for_the_terminal_dispatch() {
    let mut latch = TerminalBodyDispatch::default();
    assert!(!latch.is_upgraded());
    latch.claim_for(&HttpTask::UpgradedBody(
        Some(Bytes::from_static(b"frame")),
        false,
    ));
    assert!(latch.is_upgraded());
    assert_eq!(
        latch.claim_for(&HttpTask::Done),
        Some(UpstreamResponseBodyEvent::TerminalWithoutTrailers)
    );
    assert!(latch.is_upgraded());
}

/// An upgraded response can close before yielding any body task. The final
/// filtered handshake must therefore establish the body variant on its
/// own, or bytes released by the later `Done` callback would be emitted as
/// plain `Body` into an already-upgraded downstream session.
#[test]
fn filtered_upgrade_handshake_marks_response_upgraded() {
    let mut latch = TerminalBodyDispatch::default();
    latch.mark_upgraded();
    assert!(latch.is_upgraded());
    assert_eq!(
        latch.claim_for(&HttpTask::Done),
        Some(UpstreamResponseBodyEvent::TerminalWithoutTrailers)
    );
}

#[test]
fn plain_body_response_is_not_marked_upgraded() {
    let mut latch = TerminalBodyDispatch::default();
    latch.claim_for(&body(false));
    latch.claim_for(&trailer());
    assert!(!latch.is_upgraded());
}

/// The latch is per response, not per batch: a fresh one dispatches again.
#[test]
fn a_new_latch_dispatches_for_the_next_response() {
    let mut latch = TerminalBodyDispatch::default();
    assert!(latch.claim_for(&HttpTask::Done).is_some());
    assert!(latch.claim_for(&HttpTask::Done).is_none());
    assert!(TerminalBodyDispatch::default()
        .claim_for(&HttpTask::Done)
        .is_some());
}

#[test]
fn emptied_trailer_map_normalizes_to_no_trailer() {
    assert!(normalize_trailers(Some(Box::default())).is_none());

    let mut trailers = HeaderMap::new();
    trailers.insert("x-test", "present".parse().unwrap());
    assert!(normalize_trailers(Some(Box::new(trailers))).is_some());
}
