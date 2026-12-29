# Review knowledge index

Read this before reviewing fork changes. Records here capture decisions, fixed
defects, accepted trade-offs, upstream limitations, and rejected reports so a
later review does not rediscover them without new evidence.

## Classification rule

Classify a candidate as a fork defect, upstream limitation, accepted design,
dismissed/unreachable finding, open investigation, or resolved finding. It is
not new unless code/dependency baseline, a stated premise, or reproducible
evidence changed. A reopened report must name that change.

The `status` inside each record is authoritative.

## Accepted boundaries and dismissed findings

- [Known upstream limitations](upstream-limitations.md): `h2` trailer gap,
  retained guards, and adoption triggers.
- [Incomplete subrequest saved-body replay](subrequest/incomplete-saved-body-replay.md):
  upstream's alpha `SavedBody -> InputBody` conversion erases capture state;
  the fork does not locally replace the public API and Edgion has no current
  pipe consumer.
- [Composite H1 response transfer coding](http1/h1-response-composite-transfer-coding-h2.md):
  upstream dechunks only the final coding before an H2 relay removes the
  remaining metadata; the fork does not carry a local transfer-coding decoder.
- [Aborted `MemCache` streaming fills](../../pingora-cache/src/memory.rs):
  the inherited `PartialHit::read` exposes sender closure as clean EOF even
  without a successful terminal state. Edgion's own response cache is separate.
- [H2 CI enforcement](h2-grpc/h2-ci-contract-enforcement-out-of-scope.md)
  (`wont-fix` in the originating workflow): CI is a separate fork task and a
  blanket ban on ignored H2 tests is invalid.
- [Trailer batch/cache completion](h2-grpc/trailer-batch-latch-cache-completion.md)
  (`wont-fix`): the reported cross-batch hang is unreachable; read its residual
  gap before reopening.

## Implemented or resolved conclusions

- [Downstream TLS offload cancellation](../features/downstream-tls-offload.md)
  covers caller cancellation across TLS backends and runtime teardown.
- [Connection admission permit](../features/connection-admission-permit.md#upstream-ownership-and-the-091-extension):
  upstream-main task 01 compared the upstream endpoint permit and listener tracer
  with the stream-owned custom filter guard on the 0.9.1 fork.
- [H1 trailer write timeout](http1/h1-trailer-write-timeout.md): ISSUE-001;
  direct and queued nonempty trailer delivery uses the existing session write
  policy through flush, retaining cancellation progress and terminal accounting.
- [Empty request-target normalization](http1/empty-request-target-normalization.md):
  normalize empty and fragment-only header targets explicitly, independently
  of the linked URI parser's acceptance of an empty component.
- [Unsupported H1 request transfer coding](http1/h1-unsupported-request-transfer-coding-fail-closed.md):
  generic framing errors close before proxy admission; among core-accepted
  requests, `HttpProxy` accepts only a single `chunked` field and submits every
  other form as `HTTPStatus(501)` while independently denying downstream reuse
  before request filters, cache, or upstream selection.
- [Read terminal poisoning](h2-grpc/h2-end-stream-observer-read-terminal-poison.md)
  (H2-002): never scan error-returned bytes; poison partial EOF.
- [Persistent GOAWAY ceiling](h2-grpc/h2-goaway-persistent-ceiling-fail-closed.md)
  (H2-005): retain the ceiling and poison illegal GOAWAY.
- [Local reset invalidation](h2-grpc/h2-local-reset-invalidates-shared-evidence.md)
  (H2-006): invalidate shared evidence before local reset.
- [Writer stall after response](h2-grpc/h2-writer-capacity-stall-after-response.md)
  (H2-007): complete evidence plus stall permits upload abandonment; neither
  condition alone does.
- [Native replay refusal evidence](h2-grpc/h2-native-replay-refusal-evidence.md):
  preserve response-reader retry proof after replay send errors; source history
  distinguishes the inherited gap from recent fork changes.
- [Abandonment termination preserves a selected response](h2-grpc/h2-abandonment-terminate-preserves-selected-response.md):
  qualified `Abandoned + Terminate` preserves a complete selected response;
  every selected but incomplete termination explicitly aborts downstream.
- [Writer stall without response END_STREAM](h2-grpc/h2-writer-stall-without-end-stream-bounded.md):
  every H2 capacity wait has a finite progress bound; without qualified
  response END_STREAM, expiry fails the exchange and releases stream capacity.
- [Configured-timeout capacity cleanup](h2-grpc/h2-configured-timeout-capacity-reservation.md):
  every successful upload abandonment cancels its outstanding H2 capacity
  reservation before response delivery continues.
- [Shutdown allocation](h2-grpc/h2-shutdown-connection-not-allocatable.md)
  (H2-008): enforce shutdown at allocation and pool selection.
- [Version-robust baselines](h2-grpc/h2-dependency-baseline-tests-version-robust.md)
  (H2-011): characterize both sides of an upstream fix without making unsafe
  behavior a product contract.
- [Cache/reuse harness consumers](h2-grpc/h2-proxy-cache-reuse-harness-consumers.md)
  (H2-012): drive harness capabilities through end-to-end tests.
- [Trailer/Done terminal dispatch](h2-grpc/trailer-done-terminal-body-dispatch.md):
  upstream/downstream latches dispatch completion independently while preserving
  released-byte and trailer ordering.
- [Compression/trailer terminal ordering](compression/compression-trailer-terminal-order.md):
  finalize compression before trailers and keep the following Done inert.
- [Custom terminal 101](http1/custom-terminal-101-normalized-before-dispatch.md):
  normalize `Header(101, true)` to `Header(101, false) -> Done` at the producer.
- [Custom early-response request abandonment](custom/custom-upstream-early-response-abandonment.md):
  abandonment stops body polling while natural completion retains downstream
  idle monitoring; the second correction is independently reviewed and fixed.
- [Custom writer error context](custom/custom-writer-error-context.md): preserve
  the original upload error when a complete custom response cannot be delivered.
- [Custom upstream session cleanup](../features/request-body-transport.md#custom-upstream-session-cleanup):
  attempt-local ownership of failed setup and forwarding.
- [Custom request contract coverage](custom/custom-request-contract-coverage.md):
  actual-pump termination, framing rejection and stale source EOF tests.
- [Shared proxy listener readiness](testing/proxy-listener-readiness.md):
  wait for registered listeners under one deadline before the first request.
- [Negative-test observation](testing/negative-tests-need-out-of-band-observation.md):
  failure-path negative assertions need out-of-band evidence and a positive
  control. H1 guards cover recorder surplus and same-batch sink termination.
- [Response trailer filter error parity](response-trailer-filter-error-parity.md):
  H1/H2/custom propagate downstream trailer hook failures consistently; cache
  capability and protocol-specific reuse boundaries are recorded explicitly.
- [ResponseBodySink chunk-count bound](findings/003-medium-response-body-sink-does-not-bound-chunk-count.md):
  independent byte and nonempty-chunk budgets cap downstream and cache fan-out
  per pump batch.
- [Shared response-task pipeline](response-task-pipeline-consolidation.md): H1,
  H2, and custom share hook/cache/terminal/sink semantics while retaining
  explicit protocol framing and upgrade policy; ISSUE-003 guards released-head
  capability planning before downstream trailer hooks.
- [Response processor driver ownership](response-processor-driver-ownership.md):
  final response processors remain Edgion-owned in one request-local driver;
  body/trailer execution leases distinguish callback cancellation from normal
  pump errors while logging retains durable finalization access.
- [Bounded response-head commit barrier design](response-head-commit-barrier-design.md):
  accepted Phase 4 v1 scope, state machine, ownership, budgets, deadlines,
  protocol/cache boundary, and delivery slices.
- [Body relay architecture assessment](body-relay-architecture-assessment.md):
  historical phases 1-4 design assessment; the accepted direction is fully
  implemented and the canonical current flow lives in `architecture/`.
- [Private protocol test extraction](test-module-extraction.md): twelve large
  H1/H2/proxy suites moved to behavior-grouped sibling modules without changing
  test identities, visibility, ignored coverage, or Cargo target topology.
- [Allocation-free default response body hooks](findings/007-low-async-response-filter-adds-per-chunk-boxing.md):
  a zero-sized boxed default plus direct typed delegation removes allocator
  traffic while preserving object compatibility and real async overrides.
- [H2 watcher dependency evidence](findings/004-medium-end-stream-watch-is-not-pinned-to-an-audited-h2.md):
  stale h2 0.4.15 premises were replaced by an audited 0.4.19 handoff checklist;
  the minimum was raised after 0.4.16-0.4.18 reproducibly failed the fork's
  continuing-upload contract.
- [H2 payload-state consolidation](h2-grpc/h2-payload-state-consolidation.md):
  bounded scanner representation, frozen differential oracle, guard mutations,
  and layout/performance evidence; whole-watcher deletion remains deferred.
- [TLS bind-test error classification](findings/008-low-tls-feature-bind-test-rejects-observed-bind-error.md):
  retain the inherited `InternalError -> BindError -> AddrInUse` production
  chain and use localhost-only deterministic bind/TLS failures in feature tests.

- [Request prefix discard lifecycle](request-prefix-discard-lifecycle.md): clear
  pending delivery on terminal discard while retaining cancellation and retry guards.

## Open review findings

- [2026-08-28 fork feature and malformed-input audit](fork-feature-malformed-input-audit-2026-08-28.md),
  including the discovery provenance for the resolved custom-upstream
  abandonment and idle-watch corrections.
- [Non-streaming cache trailer completion](../pending-issues/non-streaming-cache-trailer-completion.md):
  a real H1 trailer does not currently finish admission for storage without
  streaming partial-write support.

## Cross-repository rule

The protocol-specific records were moved from `../Edgion/skills/04-review/`
because their implementation lives here. Historical Edgion task references are
provenance, not current ownership. Review the sibling consumer when
reachability, configuration, public hooks, or end-to-end impact depends on it,
and record both revisions.

New durable fork conclusions belong here. Edgion-only product decisions remain
in `../Edgion`; link them instead of copying them.
