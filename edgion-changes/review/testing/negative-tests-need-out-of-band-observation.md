---
name: negative-tests-need-out-of-band-observation
description: Use when reviewing a negative test that asserts something did NOT happen on a deliberately failing exchange; covers why the observation channel must not be the failing exchange itself.
status: fixed
finding_id: issue-abort-terminal-eos-test-false-positive
closed: 2026-08-24
---

# A negative test must observe through a channel the failure cannot erase — FIXED

## Conclusion

When a test asserts that some hook was **not** invoked during an exchange the
test itself forces to fail, the invocation must be recorded out of band — a
test-only counter written from inside the hook — not read back off the client's
view of that broken exchange. The test must also prove the exchange reached the
component under test, and must classify the failure it accepts.

Fix suggestions of the form "just replace `unwrap_or_default()` with `unwrap()`"
are **not accepted**: they change which false pass occurs, not that one can.

## Core Rationale

**1. A failing exchange erases the evidence the assertion depends on**

`pingora-proxy/tests/test_terminal_body_dispatch.rs` observes the terminal
`upstream_response_body_filter` dispatch through the client-visible body: the
`x-retain-until-eos` processor appends an `|eos` marker, so the body doubles as
a callback count. That works for the seven positive cases, whose exchanges
complete. It does not work for the aborted case, whose exchange must fail.

Measured on the real stack: an aborted upstream leaves the client with
`Ok((200, Err(Decode/Body/UnexpectedEof)))` — headers arrive, chunked body
collection fails. A regression that dispatched a synthetic end-of-stream would
release `partial|eos` downstream and then break the stream in exactly the same
place, and the client would discard the partial body just the same. Both the
correct implementation and the regression therefore yield no readable body. The
old `response.text().await.unwrap_or_default()` turned that into `""`, and
`assert!(!body.contains("|eos"))` held in both worlds. The test could not fail.

**2. `unwrap()` instead of `unwrap_or_default()` does not fix it**

`text()` returning `Err` is the *expected* outcome of the correct
implementation, so panicking on it turns the correct case red. The problem is
not the error handling; it is that the client's body is the wrong instrument for
this measurement. The fix is a second instrument: an `x-eos-probe` request
header keying a counter that the filter increments on `end_of_stream`, read back
after the request via `take_eos_dispatches()`. That counter survives a failed
body collection because nothing about the broken stream can reach it.

**3. "The exchange failed" is not evidence the code under test ran**

A negative test that accepts any failure also accepts failures that happen
before the component under test is reached. This was observed, not theorized:
the case passed in a run where sibling cases could not bind their configured
`127.0.0.2` source address and got 502 — the proxy never reached the aborting
origin, nothing about terminal dispatch was exercised, and the test was green.
Two guards close this: an `AtomicBool` the origin sets when it accepts the
proxied request (proving the request arrived), and `assert_eq!(status, OK)`
(the origin sends 200 before resetting, so a downstream 502 means the proxy gave
up earlier).

**4. An out-of-band probe needs a positive control, or it rots silently**

Every assertion the aborted case makes on the counter is `== 0`. That is the
same shape as the defect being fixed: if the probe stops recording — the
`record_eos_dispatch` call dropped from the filter, the header name drifting on
one side, the request routed through a proxy service with no probe
(`ExampleProxyCache` on :6148 has none) — the counter returns 0 and the test
passes forever. Mutating `claim_for` proves the wiring is live today, not that
it stays live.

So one *passing* case must also assert the counter is non-zero.
`trailered_response_dispatches_the_terminal_callback_exactly_once` sends a probe
id and asserts `take_eos_dispatches(&probe) == 1` alongside its existing
`|eos`-marker count, in the same request. The two channels then check each
other. Verified by removing the `record_eos_dispatch` call: the aborted case
still passed (0 == 0), the positive control failed (`left: 0, right: 1`).

Generalize: **a counter asserted only against zero is not a test, it is a
constant.** Pair it with a case that asserts the same counter is non-zero.

## Fix Suggestions Not Accepted

- "Replace `unwrap_or_default()` with `unwrap()`" — makes the correct
  implementation fail, because a broken body read is the expected outcome here.
- "Assert the client received exactly the empty string" — same false pass; the
  regression also produces an empty string.
- "Assert on the `Fail to proxy ... status: 502` log line" — that log reports
  pingora's internal disposition after downstream headers already went out; it
  appears in both the correct and the regressed run.
- "Drop the body assertion now that the counter exists" — the counter covers the
  filter contract, the body covers the client-facing half. Both are wanted.

## Scope this test does and does not cover

`claim_for` gives `HttpTask::Failed` two properties. The E2E test covers the
first (`Failed` must not dispatch). It cannot cover the second (`Failed` must
*claim*, so a following `Done` cannot dispatch instead), because the h2 pump
stops at the error and never emits that `Done`. Verified by mutation:

| Mutation | E2E test | `proxy_common` unit test |
|---|---|---|
| `Failed` dispatches (moved into the `Trailer`/`Done` arm) | **FAILS** (`left: 1, right: 0`) | fails |
| `Failed` no longer claims (removed from the claiming arm) | passes — unreachable | **FAILS** (`failed_never_dispatches_and_suppresses_a_following_done`) |

Do not report the second row as a test gap: it is covered at the unit level and
documented as a scope note on the test.

## H1 extra-byte recorder regression guard (ISSUE-004)

The fork-owned `RespondThenRecordExtra` script in
`pingora-proxy/tests/seam/harness.rs` must include bytes already read beyond
the selected request header, as well as bytes received during its later read
window. Previously, header parsing retained surplus in `pending`, but this
script only recorded fresh socket reads and returned without consuming that
buffer. The H1-upstream cells of `bodyless_with_a_real_body_fails_closed` could
therefore miss forbidden bytes depending on read segmentation. This was a
test-observation defect, not evidence of a production Bodyless forwarding bug.

The corrected branch records nonempty `pending` as `ReqData` for the current
connection and stream, with its exact length and `end_stream: false`, then
clears the buffer before writing the response. A failed response write cannot
erase these already-observed bytes. This terminal script deliberately treats
all surplus as extra bytes, not as a subsequent pipelined request. Other
script steps retain their ordinary framing and request-reuse behavior.

`tests/seam/harness/recorder_tests.rs` drives the actual connection handler
through a private scripted async stream with deterministic read boundaries.
Its five controls cover header-plus-payload in one read, separate reads, mixed
surplus and later payload, header-only input, and response-write failure. They
assert the complete event sequence, byte total, request count and stream
identity. The private H1 helpers accept async read/write traits solely within
the test harness; production APIs and dependency declarations are unchanged.

Verification on 2026-10-27 at Pingora `9a85acbe` plus this change: all five
controls passed. Temporarily removing only the surplus-recording block made
the three surplus cases fail while separate-read and header-only controls
passed; the block was restored. This establishes that the observation channel
detects this omission, independently of TCP scheduling. Historical terminal
dispatch verification above remains separate evidence.

After restoration, `cargo test --locked -p pingora-proxy --test
test_request_body_seam` passed all 73 tests (including the five controls).
`cargo fmt --all -- --check`, `git diff --check`, and proxy all-target
`cargo check --locked` / `cargo clippy --locked` passed; Clippy retained
warnings in unchanged code. These are targeted test-harness checks, not a
fresh core/TLS matrix or sibling Edgion consumer verification.

Re-evaluate this guard if header buffering, the script's terminal behavior, or
the Bodyless scenario's recorder changes. EOF/reset observations and the
existing 300ms observation deadline remain separate from the byte count; this
guard does not claim that bytes arriving outside that window are observed.

## H1 same-batch sink termination

Resolved fork test gap (0.9.1 task `03-sink-termination`, 2026-12-29).
The [streaming contract](../../features/response-body-streaming.md#ordering-and-terminal-dispatch)
discards tasks queued behind the terminating body. Repeating a TCP exchange
cannot prove that those tasks entered the same batch.

The old test sent 20 sequential GETs with one reqwest client. H1 can commit
`Connection: keep-alive` before the body filter requests termination.
`process_upstream_tasks` writes the selected tasks, then the H1 pump disables
keepalive, finishes the body and returns `Terminate` without reusing the stream.
The client can finish reading the chunked body and write its next GET on that
connection before observing EOF.

On an isolated `9fb6ca2`, a temporary reqwest write probe recorded connection
IDs and the local endpoint and Connection header of each completed response.
Five of 40 pooled runs reset on zero-based attempts 3, 7, 13, 15 and 16.
Each failing write reused the immediately preceding ID after a complete
`200` with `safe0` and keep-alive. Fresh clients failed in 0/40 runs.
Full per-read logging changed timing and neither arm failed in 30 runs.
These observations identify a follow-up send race in the recorded resets.
They do not establish the cause of every historical `IncompleteMessage` or
guarantee safe pooling by other clients.

- `terminate_mid_batch_drops_only_the_leaked_tasks` now sends one ordinary
  HTTP/1.1 GET on a fresh socket, reads through EOF with a deadline and
  checks 200, chunked framing, exactly `safe0`, the final zero chunk and
  no surplus. A reset, timeout or truncated body fails the test.
- `proxy_h1::tests::h1_terminate_discards_queued_body_tasks` passes `safe0`
  with three prequeued body tasks to one real `process_upstream_tasks` call.
  The queue must go from nonempty to empty, the hook must run once and the
  outcome must have `terminated` set and `source_done` clear. The duplex
  reader checks the entire chunked body. In an isolated copy, skipping the
  drain failed the queue assertion and forwarding discarded tasks failed
  the wire assertion with `safe0LEAK1LEAK2LEAK3`. The control passed.

With the same workspace lock (h2 0.4.19, reqwest 0.12.28) and
`CARGO_PROFILE_TEST_DEBUG=0`, failures of the target case per run were

| Revision | Focused | Full sink suite | Full suite, one thread |
| --- | --- | --- | --- |
| Original `9fb6ca2` | 1/3 | 3/3 | 0/3 |
| Candidate on `63eafbc` | 0/40 | 0/3 | 0/3 |

All six candidate suite runs passed all 72 cases. One original parallel
run also failed `late_bodyless_status_drains_a_bodyful_origin_and_allows_reuse`
on an empty response. That separate observation has no established link to
sink termination. Revisit the guards if H1 termination starts allowing reuse,
the writer changes framing or the pump changes its batch drain.

## Re-evaluation Triggers

Re-open this decision only if:

- The pumps start emitting a `Done` after a `Failed`, which would make the
  second mutation E2E-reachable and worth adding here.
- The `x-retain-until-eos` processor stops appending `|eos`, removing the
  client-visible half of the observation.

## Reference Cases

- `../Edgion/tasks/todo/issue-abort-terminal-eos-test-false-positive.md` (2026-08-24),
  from the deep review of `h2-trailer-eos-bypasses-response-body-filter`.
- Test: `pingora-proxy/tests/test_terminal_body_dispatch.rs`
  (`aborted_response_never_dispatches_a_terminal_callback`).
- Harness probe: `pingora-proxy/tests/utils/server_utils.rs`
  (`EOS_PROBES`, `take_eos_dispatches`, `record_eos_dispatch`).
- Parent finding: [../h2-grpc/trailer-done-terminal-body-dispatch.md](../h2-grpc/trailer-done-terminal-body-dispatch.md)
- Sibling rule: [ai-tests-must-discriminate-the-claimed-boundary.md](../../../../Edgion/skills/04-review/testing/regression-guards/ai-tests-must-discriminate-the-claimed-boundary.md)
