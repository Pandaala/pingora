---
name: proxy-listener-readiness
status: fixed
finding_id: 04-test-readiness
---

# Shared proxy tests must wait for listener binding

The 0.9.1 fork's test harness used a successful TCP connection to 6147 as
the startup gate. The same assumption is present at upstream snapshot
`d316bab`. In a cold process, delaying 6146 or 6148 reproduced connection
refusal in the first H2 downstream or cache request respectively. This
does not attribute historical flakes to the race.

## Regression guard

Both initializers in `pingora-proxy/tests/utils/server_utils.rs` share one
`Lazy<Server>` per binary. The server schedules independent runtimes in
`Server::run_service`. The blanket `ServiceWithDependents` implementation
signals ready **before** `services/listening.rs` builds the listeners.

`Startup.addresses` comes from the registered services, including conditional
TLS and Unix sockets. On Unix, `CaptureListeners` obtains the same `ListenFds`
table that the server passes to every service. This fresh test process has
no inherited listeners. `ListenerEndpointBuilder::listen` in
`pingora-core/src/listeners/l4.rs` inserts the address after bind and listen.
An unrelated listener cannot satisfy that check. The gate covers the entire
registered fixture, so a missing listener fails startup even if the first
case uses another port. All addresses share one ten-second deadline.

Windows has no shared fd table and uses bounded loopback TCP probes, which
cannot establish process ownership. Revisit the proof if the harness inherits
fds, listener registration changes, or core gains a post-bind notification.
Binding does not establish TLS handshake or origin readiness. OpenResty and
the separate s2n PSK server keep their existing initialization paths.

## Cold-process check on Unix

Build both targets with `cargo test -p pingora-proxy --no-run --test
test_terminal_body_dispatch --test test_h2_upstream_cache_and_reuse`.
From `pingora-proxy/`, run the following with `RUST_LOG=warn` and pass the
two executable paths to Python in that order. Run serially on a free fixture
and observe the [loopback prerequisite](../../verification/test-matrix.md).
A bound socket delays Pingora's bind until its first retry. A listening
socket kept for the entire run also checks against false TCP readiness.

```python
import socket, subprocess, sys, time
for port, exe, case in [
    (6146, sys.argv[1], "downstream_observer_preserves_h2_trailers_and_data"),
    (6148, sys.argv[2], "h2_complete_exchange_caches_and_reuses_the_upstream_connection"),
]:
    for permanent in (False, True):
        with socket.socket() as hold:
            hold.bind(("0.0.0.0", port))
            if permanent:
                hold.listen()
            start = time.monotonic()
            p = subprocess.Popen([exe, "--exact", case, "--nocapture"],
                                 stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            try:
                if not permanent:
                    for line in p.stdout:
                        if f":{port} is in use" in line:
                            time.sleep(0.2)
                            hold.close()
                            break
                    else:
                        raise AssertionError("missing bind retry")
                log = p.communicate(timeout=14)[0]
                elapsed = time.monotonic() - start
                print(port, permanent, p.returncode, round(elapsed, 2), flush=True)
                if permanent:
                    assert p.returncode and f"failed to bind 0.0.0.0:{port} within 10s" in log, log
                    assert 9.9 <= elapsed < 12, elapsed
                else:
                    assert p.returncode == 0 and "1 passed" in log, log
            finally:
                if p.poll() is None:
                    p.kill()
                    p.wait()
```

On macOS with h2 0.4.19 and a temporary working directory substituting
127.0.0.1 for the unavailable outbound 127.0.0.2 alias, both delayed cases
passed and both permanent conflicts identified the target at 10.01 s.
Releasing 6146 after 2.3 s while retaining 6148 still failed at 10.01 s.
A missing config exercised early thread exit. Full terminal dispatch (32),
cache/reuse (8), no-error reset (10) and stalled-after-response (8) passed.
Windows and the OpenResty suites were not exercised.
