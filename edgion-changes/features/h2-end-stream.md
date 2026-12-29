# HTTP/2 end-stream evidence

## Problem

An upstream may finish a response and then send `RST_STREAM(NO_ERROR)` because
it no longer wants the remaining request upload. Some `h2` versions overwrite
or otherwise hide the receive-side END_STREAM state after the reset. Treating
that as an incomplete response discards a response the proxy already received;
treating every reset as clean risks accepting truncation.

## Evidence model

`EndStreamWatchStream` observes frame headers before `h2` consumes them.
`EndStreamWatch` records, per stream, whether END_STREAM was observed and how
many DATA payload bytes preceded it. Registration is synchronized with frame
scanning so a fast response cannot publish and evict evidence before the
session knows its stream id.

The client session combines four independent proofs:

1. the ordinary `h2` end-stream state;
2. a latched EOF already returned to the caller;
3. a satisfied declared Content-Length;
4. wire evidence whose DATA byte count matches bytes actually delivered.

A reset before END_STREAM, an underflow, rejected trailers, flow-control loss,
GOAWAY exclusion or a local reset invalidates the corresponding proof. A
terminal HEADERS frame after DATA is only evidence that trailers must now be
validated; it is not published as clean EOF by the wire watcher. Observable
trailer rejection or an ambiguous terminal result fails closed where the
public `h2` API permits it. The upstream decoder can still discard forbidden
pseudo-fields or omit oversized-trailer rejection before exposing a
valid-looking map, so the fork cannot claim to detect every invalid trailer.
The wire flag alone never decides response success or cache admission; see
[`../review/upstream-limitations.md`](../review/upstream-limitations.md).

## GOAWAY eligibility

A GOAWAY's `last_stream_id` is retained as a connection ceiling, not applied
once. Streams above it can never publish wire evidence, whether they were
registered before the frame or after it, because `h2` errors such a stream out
as soon as it processes the GOAWAY and never delivers its body.

The ceiling is only taken from a frame the peer is allowed to send. A GOAWAY on
a nonzero stream id, one whose declared payload is shorter than the fixed eight
octets, one truncated by EOF, or a later GOAWAY that raises `last_stream_id`
are all connection errors after which `h2` delivers nothing further. None of
them names a threshold worth trusting, so each poisons the observer for the
rest of the connection instead of contributing a guessed ceiling. Poisoning
only withdraws wire evidence: affected responses fall back to the other three
proofs, and the byte stream handed to `h2` is unchanged either way.

## Local reset ordering

Giving up wire evidence for a stream this side resets is an irreversible mark
on the shared record, and it is made BEFORE the local RST_STREAM is queued.
Dropping the pending-map entry is not sufficient on its own: the session and
the request-body pump already hold `Arc` clones of that record, so a
publication winning the race would set END_STREAM on handles no later removal
can reach. Publication reads the mark under the same lock, which makes the two
orderings decidable rather than racy.

Evidence published strictly before the mark is kept. The peer flagged the end
of its body before this side decided to walk away, so the body was whole at
that point; retracting it would fail exchanges whose response was already in
hand.

## Request-body writes

The weak wire flag has one consumer outside response completion: the proxy's
H2 request-body capability in
`pingora-proxy/src/proxy_h2_request_body.rs`. It asks a different question --
"did the origin say it was done with me" -- and it decides nothing about the
response, which is settled by the read half exactly as above.

A `poll_capacity` wait has no end of its own. `h2` reports that a stream closed
and that a stream was reset, but nothing distinguishes a peer that is about to
grant window from one that never will, so an origin that answers in full and
then stops granting request-body window leaves the write blocked forever. That
is not merely a leaked task: the pump awaits the write inline in its duplex
loop, so while it is blocked the loop is not delivering the upstream response
either, and a client can be left unanswered while a complete response sits in
the proxy's buffer.

The writer may stop uploading under these conditions:

- Terminal DATA was observed and the stream has closed to writes.
- One capacity wait expires after terminal DATA or after the reader has
  validated a header-only response and successfully queued `Done`. For
  example, an origin can return 413 in HEADERS and withhold further window.
  The proxy then delivers the queued response through the usual filters.
- With no configured timeout, the per-chunk probe may also stop a write after
  terminal DATA. It cannot see progress within a chunk, so it never uses the
  header-only signal.

The header-only signal belongs to one upstream attempt. A status code, a
zero Content-Length, raw HEADERS, or a reader that returned after queueing
`Failed` cannot set it. It grants no cache, retry, or response completion
authority. See the [writer stall regression guard](../review/h2-grpc/h2-writer-capacity-stall-after-response.md).

There is no completely unbounded H2 capacity wait. When the peer supplies no
`write_timeout`, the pump uses a ten-second protocol-local write-progress floor;
any explicitly configured shorter or longer timeout wins unchanged. Like the
configured timeout, the floor is re-armed for each capacity grant and therefore
does not impose a total upload duration on a stream that keeps making progress.

On abandonment the queued response still goes through normal processing. Nothing is
concealed by that: the request half never receives its END_STREAM, so the
stream is reset when the exchange ends and the origin sees a truncated upload
rather than a whole one, and the swallow is logged at `warn`. Before response
delivery continues, every successful abandonment also cancels the request
body's outstanding `SendStream` capacity request. This returns capacity already
assigned to the abandoned stream and prevents a still-live response from
pinning connection capacity away from sibling streams. Without qualifying evidence
every one of these failures still costs the exchange, so a response the origin
never flagged complete can neither be delivered nor admitted to cache on the
strength of a stalled write. In particular, expiry of the protocol-local floor
without that evidence is propagated out of the duplex pump, sends
`RST_STREAM(CANCEL)`, abandons any partial cache entry, and does not retry after
a final response has already been committed. The H2 connection itself remains
eligible for reuse after the failed stream releases its capacity.

## Version-tolerant tests

Supported h2 0.4.19 preserves END_STREAM after a later reset, while releases
before h2 0.4.16 exposed the overwritten state that originally motivated the watch.
Behavioral tests therefore assert clean EOF or truncation, not a particular
private receive state. The frame-scanner unit tests independently prove
record/reset ordering. The proxy capacity test holds one abandoned
`SendStream` alive after assigning it the whole connection window and proves
that cancellation lets a sibling stream acquire capacity before the first
handle is dropped.

The workspace requires `h2 >= 0.4.19`. A 2026-08-29 minimum audit found that
0.4.16, 0.4.17, and 0.4.18 reproducibly close the fork's large-window
continuing-upload case with `too_many_data_frames`; 0.4.19 scales its automatic
small-DATA-frame budget with the configured connection window and passes. The
upper bound remains open, so dependency upgrades must run the minimum/current
contracts and re-audit the private receive-queue, GOAWAY, buffer-lifetime, and
frame-order handoff recorded beside the watcher.

## Implementation concentration

The scanner keeps one `PayloadState` for the currently skipped frame: ordinary
payload, pending Pad Length, terminal DATA, or GOAWAY id collection. These actions
are mutually exclusive. Terminal DATA still waits for the full declared payload,
including padding; GOAWAY still waits for its complete payload before applying
the ceiling. Nonterminal DATA count timing and every shared-record guard remain
unchanged. The test-only frozen scanner provides a differential oracle for this
representation refactor; it is never compiled into production.

- `pingora-core/src/protocols/http/v2/end_stream_watch.rs`.
- `pingora-core/src/connectors/http/v2.rs` wires the watch around production IO.
- `pingora-core/src/protocols/http/v2/client.rs` registers stream ids and
  classifies response completion.
- `pingora-core/src/protocols/http/v2/server.rs` tracks strict downstream body
  completion and timeout behavior.
- `pingora-proxy/src/proxy_h2_request_body.rs` classifies request-body write
  failures, applies the write-progress bound, and releases abandoned capacity;
  `pingora-proxy/src/proxy_h2.rs` retains the owning duplex pump.
