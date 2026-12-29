# Private protocol test module extraction

Status: resolved fork maintainability issue (2026-08-29).

Baseline: Pingora fork `bd89d47`; Edgion sibling checkout `83408c1`. This was
an internal test-layout refactor and did not change a public or consumer-visible
contract, so no Edgion source change was required.

## Decision

Large regression matrices and network/state-machine harnesses that require
private implementation access belong in behavior-grouped sibling test files.
The production parent includes each file through `#[cfg(test)]` and `#[path]`.
This preserves Rust parent-module privacy without adding test-only production
interfaces or new Cargo integration targets. Small tests that exercise one
private implementation detail remain inline.

The extraction covered twelve modules:

- H1 server stream, proxy-task, pipelining, and early-body-buffer suites;
- H2 client, server, and END_STREAM watcher suites;
- proxy common decisions, terminal dispatch, H1, custom, and shared response
  pipeline suites.

The sibling files total 11,620 lines including license headers and module
scaffolding. File count and line count are descriptive maintenance evidence,
not a requirement to split future tests mechanically.

## Preserved boundaries

- No production item visibility changed.
- No Cargo test target, process startup, or fixed-port harness was added.
- Test module names and fully qualified test identities stayed unchanged.
- Feature conditions such as `patched_http1`, ignored attributes, and ignore
  reasons stayed attached to the same tests.
- The response-pipeline counting allocator remains unique at the unit-test
  crate level.

## Evidence

Sorted `cargo test -- --list` output was captured before migration and compared
with the final tree:

- core: 756 lines on both sides, SHA1
  `9ed27e5e7edc992917dd7b9ad773efe8e9f66882`;
- proxy: 126 lines on both sides, SHA1
  `f3388b383452d8c0042298b7f39d0fa3256ee19d`.

The normal unit suites passed with core 737 passed / 17 ignored and proxy 123
passed / 1 ignored. Formatting and diff-whitespace checks passed. An independent
review first identified three remaining H1 modules of the same size class;
those were extracted before the reviewer returned LGTM.

## Duplicate proxy tests after upstream integration

**0.9.1 review, task 05 (05-proxy-common-tests), resolved 2026-12-29.**
At `9b60f941`, `proxy_common.rs` registered the upstream inline suite alongside
two extracted suites. Both ran the same 16 cases. When reconciling these
suites, compare fixtures, inputs, assertions, feature gates and ignore
attributes before removing a duplicate. Keep the fork's independent cases
and their helpers, including `request_with_headers` for H1 transfer coding and
`h2_session` for all three H2 session tests.

The exact `cargo test -p pingora-proxy --lib -- --list` difference follows.
Every removed name below maps to `proxy_common::upstream_tests::<same name>`.
No tests were added or renamed.

Removed from `proxy_common::tests`:

- `h2_upstream_can_retain_connection_nominated_fields`
- `h2_upstream_rejects_excessive_unparseable_connection_nominations`
- `h2_upstream_removes_connection_nominated_fields_by_default`
- `h2_upstream_removes_nominations_after_connection_self_nomination`

Removed from `proxy_common::terminal_body_dispatch_tests`:

- `connection_nomination_allows_tchar_decorated_lookalike`
- `connection_nomination_rejects_decorated_protected_header`
- `connection_nomination_rejects_malformed_token`
- `connection_nomination_rejects_protected_header`
- `connection_nomination_rejects_pseudo_header`
- `errored_is_terminal`
- `lenient_connection_nomination_still_rejects_exact_protected`
- `lenient_connection_nomination_tolerates_malformed_token`
- `maybe_finished_false_is_noop`
- `maybe_finished_true_noop_on_errored`
- `normal_lifecycle`
- `reset_noop_on_errored`

Default and `upstream_modules` lists both went from 239 to 223 tests, with
the same three ignored names. Both library runs passed 220 tests. All 39
remaining `proxy_common::` cases passed, including 12 terminal dispatch tests.
All 32 `test_terminal_body_dispatch` integration tests passed on macOS with
a temporary test configuration binding outbound connections to `127.0.0.1`
because the `127.0.0.2` alias was unavailable.

## H1 server tests during upstream sync

**0.9.1 review, task 06 (06-h1-test-layout), accepted trade-off, 2026-12-29.**
Keep `tests_stream`, `test_proxy_tasks` and `test_pipelining` in sibling files
as recommended by [Test organization](../../AGENTS.md#test-organization).
This keeps large private suites out of the session implementation at the cost
of manually reconciling upstream edits to the original inline modules.
At `3715b96`, `v1/server.rs` differed from `f86ffda` by +580/−2,528 lines.
The three suites accounted for 2,709 of 4,098 lines in `v1/server_test*.rs`.

A file-only `git merge-file` trial against `upstream/main` at `3f87e92` used
the 0.9.1 file, identical to the merge base's copy. Two new header-count
tests just before the absolute-form cases produced one 1,785-line test
conflict including markers. Restoring pipelining alone left it unchanged.
Inlining the upstream stream suite while keeping fork additions external
and the three authority cases in their current module reduced it to 92 lines
but added 1,407 lines to the parent. Moving those cases back as well cleared
the test conflict but changed three fully qualified names. These measurements
describe this snapshot only.

During [sync](../maintenance/upstream-sync.md), compare upstream test edits
by function and fixture. Apply stream changes in `server_tests_stream.rs`
and keep the absolute-form, Host mismatch and CONNECT cases once each under
`test_request_target_authority`. Their bodies match 0.9.1. Preserve the fork's
trailer, reuse, HTTP/1.0, early-response and cancellation-timeout assertions.
Compare fully qualified names, parameterized cases and ignored tests before
and after reconciliation.

The default core list contained 798 tests (17 ignored). All 169 H1 server
cases passed, including 37 parameterized cases. Compiler-expanded test
descriptors matched the default list and showed 804 tests (17 ignored) with
`patched_http1`. Only `tests_stream::read_invalid_path` was added to H1 server
coverage (170 total, 37 parameterized, none ignored). The feature check was
static only. Stock httparse 1.10.1 lacks `Request::parse_unchecked`, so rerun
the feature list and suite when a compatible parser is available.

## Revisit trigger

Revisit if a future extraction changes test identity, feature gating,
privacy, target/process topology, allocator ownership, or harness port behavior.
Reconsider the H1 layout if repeated sync conflicts outweigh the benefit of
separate suites or an alternative avoids manual merges while preserving names.
Do not split small inline tests solely to reduce production-file line counts.
