# Fork feature inventory

This file records what the fork adds to upstream Pingora. Detailed files own
the full contracts and tests; this page is the provenance and dependency map.

## Commit provenance

| Layer | Original `edgion_v2` | Migrated `edgion_v3` | Reorganized `edgion_v4` | Purpose |
| --- | --- | --- | --- | --- |
| Inbound transport | `1b33442` | `64d2690` | `d25eb4d` | Parse trusted or mandatory PROXY protocol v1/v2 before TLS |
| Request lifecycle | `879bf3e` | `faf89f5` | `431cd2d` | Capture, finalize, rewind, replay, and carry HTTP body/trailer transport |
| H2 response integrity | `b9ba47c` | `682506d` | `74b1cf3` | Preserve qualified END_STREAM evidence and bound upload non-progress |
| Proxy streaming | `81aa6ac` | `600ac49` | `4bf5ff6` | Add request disposition/termination and async response streaming controls |
| Response-head barrier | — | `af9e1ac` | `3ab9dbe` | Add bounded opt-in Hold with Release/Replace/Fail and protocol-safe abandonment |
| Maintenance knowledge | `2c60acf` | `db3de91` plus later records | current documentation commit | Record behavior, verification, review conclusions, and synchronization policy |

Later `edgion_v3` commits refined these features. `edgion_v4` rebuilds their
final net behavior from the same `09696b5` upstream base as five reviewable
functional commits; tests stay with the functionality they protect. Historical
v2/v3 commits and review records remain provenance, not the current v4 layout.

## Feature map

| Feature | Contract | Implementation center | Detail |
| --- | --- | --- | --- |
| Server configuration YAML | `ServerConf` uses `serde-saphyr` 2.2 with Rust 1.89. Parse failures expose only a fixed message and an optional line number. | core server configuration | [Codec and regression tests](../pingora-core/src/server/configuration/mod.rs) |
| Request-target normalization | Empty or fragment-only header targets resolve explicitly to `/`, independent of URI parser version | pingora-http header construction and mutation | [Normalization guard](review/http1/empty-request-target-normalization.md) |
| Inbound PROXY protocol | Per-handshake parser action before TLS, strict v1/v2 parsing, preserved raw peer | core listeners, L4 parser, digest | [proxy-protocol.md](features/proxy-protocol.md) |
| Connection admission permit | `ConnectionFilter::admit` is consulted for every accepted stream (with `None` for a non-inet peer) and may return an opaque `ConnectionPermit` owned by the l4 `Stream` until it drops on any exit path; `should_accept`-only filters keep their decisions | core listeners (`connection_filter.rs`, `l4.rs`) and l4 stream | [connection-admission-permit.md](features/connection-admission-permit.md) |
| Replayable request body | Full capture/replay or bounded pre-forwarding prefix followed by live bytes; cancellation fails closed | core body buffer and H1/H2 server sessions | [request-body-buffering.md](features/request-body-buffering.md) |
| Request-body transport controls | H1 transfer-coding admission, consistent events, dispositions, termination, trailers, retry gates, custom early responses and failed-exchange cleanup | proxy entry, trait/common and pumps | [request-body-transport.md](features/request-body-transport.md) |
| Response-body streaming controls | Async downstream body filter, upstream filter/sink with allocation-free defaults, bounded emitted bytes and chunk count, typed termination, upstream/downstream terminal dispatch, cache/live ordering | trait, shared pipeline, sink, pumps, cache | [response-body-streaming.md](features/response-body-streaming.md) |
| Response trailer lifecycle | Typed pre-trailer boundary, awaited application hook, H1 parsing/writing with session write bounds, planned framing capability, HTTP/1.0 downgrade | core H1, proxy trait and pumps | [response-trailers.md](features/response-trailers.md) |
| Bounded response-head commit barrier | Default-Immediate final-head plan; opt-in hard-bounded Hold with Release/Replace/Fail, cache bypass, absolute deadline across response and concurrent upload waits, writer claim, released-head capability planning before downstream trailer hooks, and protocol-safe origin abandonment | proxy trait, shared response pipeline/sink, H1/H2 pumps, cache; Edgion Guardrail claimant | [response-head-commit-barrier.md](features/response-head-commit-barrier.md) |
| H2 END_STREAM evidence and upload liveness | Combine decoded state, EOF, content length, and qualified wire evidence; never trust wire flag alone; bound non-progressing request writes and release abandoned reservations | H2 watcher, client/connector, proxy H2 | [h2-end-stream.md](features/h2-end-stream.md) |
| H2 upstream certificate rejection | Retire the connection on `InvalidCert` from `connected_to_upstream` before releasing the session | proxy H2 and connector | [Shutdown and reuse](review/h2-grpc/h2-shutdown-connection-not-allocatable.md#certificate-rejection-before-dispatch) |
| Downstream TLS offload cancellation | An offloaded handshake task is aborted when its caller stops waiting, including listener timeout | core TLS acceptors and offload runtime | [downstream-tls-offload.md](features/downstream-tls-offload.md) |

The cross-cutting composition and ownership of request and response body
features is canonicalized in [the body relay architecture](architecture/body-relay.md).
The bounded response-head commit barrier was introduced in Pingora v3 commit
`af9e1ac`, is reorganized in v4 commit `3ab9dbe`, and was integrated by Edgion
`feature-08-30` at `f31d0169`. It remains default-Immediate unless an
application explicitly opts in. Its closure history and exact verification
snapshot are tracked in
[the Phase 4 record](pending-issues/response-head-commit-barrier.md).

## Cross-feature invariants

1. Each downstream request-body delivery sequence ends at most once as
   `Complete` or `Abandoned`; a retry may replay a new `Data`/`Complete`
   sequence through the application hook, while the request-trailer hook stays
   at most once across attempts. H1, H2, and custom upstream pumps all stop an
   unfinished live upload with `Abandoned` when response completion stops it.
   A custom writer rejecting a write or finish generates no terminal callback.
   Once an H2 request body has ended, the custom pump continues watching for
   a downstream reset while the response is pending.
2. A fork-owned `RequestBodyBuffer` capture that is partial, cancelled,
   drained, or poisoned is never replayed as a complete request body. This
   guarantee does not cover upstream's alpha subrequest `SavedBody` API: its
   infallible conversion to `InputBody` erases incomplete/truncated state, so
   chained consumers must reject incomplete capture before conversion. See the
   [upstream limitation](review/subrequest/incomplete-saved-body-replay.md).
3. A normal response gets exactly one typed terminal event across Header-EOS,
   Body-EOS, Trailer, and Done; a real trailer receives
   `TerminalBeforeTrailers`, while an abort gets no synthetic clean terminal.
4. Application termination is typed and non-retryable. A committed final
   response cannot enter a second response or retry path. If an `Abandoned`
   request-body hook returns `Terminate` after the response pipeline selected
   its final response and the pump independently qualified it complete, the
   request side stops but that selected response still drains; selection alone
   does not preserve an incomplete response, which is explicitly aborted
   without a clean terminator. Only an application-owned local response uses
   ordinary termination.
5. Filtered bytes preserve order across live delivery, cache admission, and
   cache hit; compression finalizes before trailers, and framing metadata
   agrees with transformed body semantics.
6. H1 reuse is rejected when unread/rewritten state makes the next exchange
   ambiguous. H2 stream termination and connection health remain distinct.
7. PROXY source trust is transport trust. Consumers must reject invalid trust
   configuration rather than broaden it.
8. Wire END_STREAM, decoded EOF, content-length satisfaction, abandonment, and
   replay EOF are separate evidence. Cache admission never uses wire evidence
   alone.
9. An H2 upstream request-body capacity wait is always finite. A configured
   write timeout wins unchanged; otherwise the proxy applies its protocol-local
   progress floor. A validated header-only response queued through `Done`
   also qualifies at that capacity deadline. Expiry without qualified response END_STREAM fails and
   resets the stream rather than manufacturing clean completion. Every
   successful upload abandonment cancels its outstanding capacity request
   before response delivery continues.
10. H1 transfer-coding failures are terminal before routing: the generic H1
    layer closes framing-invalid requests, and proxy admission accepts only an
    absent `Transfer-Encoding` or one trimmed, case-insensitive `chunked`
    field among requests that reach `HttpProxy`. Every other core-accepted form
    is submitted to the normal `HTTPStatus(501)` error-rendering path and is
    independently denied downstream reuse before application filters, cache,
    upstream selection, buffering, or retry can observe it.
11. Request-body relay policy is frozen once before the upstream retry loop.
    The application selects framing intent and structural replayability; core
    derives and locks the source, while effective wire framing and backing
    readiness remain per-attempt/runtime facts. Edgion freezes body-affecting
    capability after global/Gateway/route request plugins: backendRef plugins
    may read an existing snapshot but cannot initiate capture, mutate it, or
    install streamed processors.
12. Edgion freezes writable response processors once after the final response
    plugin onion and framing repair. One request-local driver owns AI, semantic,
    ordinary body, and trailer processor instances; body/trailer execution
    leases distinguish normal callback return from cancellation, while logging
    retains a durable finalization handle. Empty processor sets allocate no
    driver, and Pingora's protocol/cache pipeline remains unchanged.
13. A possible response-head Hold is declared before cache key generation or
    lookup, while actual Hold activation waits for an installed claimant and
    the final post-onion response. Every Hold resolves before header
    preparation exactly once as Release, Replace, or Fail; H1 origin
    abandonment forbids reuse, H2 abandons only the affected stream, and the
    default Immediate path remains allocation-free.

## Ownership boundary

The parser/trust wiring, request replay, watcher integration, proxy hooks, sink
bounds, terminal/cache behavior, tests, and docs are fork-owned and must be
fixed here when defective. Decoder behavior inside `h2` is upstream-owned; keep
the normal dependency and the boundary in
[`review/upstream-limitations.md`](review/upstream-limitations.md).

H1 downstream cleanup after H2 upload abandonment uses the pump's bounded drain
even when early response framing disabled keepalive and the application returned
`Continue`; see [request-body transport](features/request-body-transport.md#bounded-h1-close-after-upload-abandonment).

The H2 native replay prelude preserves response-reader refusal evidence after
an upstream send-half closure; see the [retry arbitration record](review/h2-grpc/h2-native-replay-refusal-evidence.md).
