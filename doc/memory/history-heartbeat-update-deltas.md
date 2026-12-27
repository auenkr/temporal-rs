# Heartbeat Update counter attribution

Prepared on 4fa8fd2b, not dispatched. Run 52077875968 uses the earlier live
aggregate fixture, not these assertions. No production source changes.

One-second Go exporter buffering makes immediate scrape subtraction unreliable,
especially when the expected difference is zero. The disposable Actions build
instead adds constant stderr markers after each of the two counter calls in
Go's Update handler (overlay) and Rust's UpdateAdmitted path (runner checkout).
The script requires unique source anchors. It records no IDs or payloads.
Each direct ADMITTED RPC reads the owner's synchronous marker counts before
and after the response. This relies on serial requests in whn-enabled; it
checks calls, not per-request exporter delivery or asynchronous dispatch.

For inline and speculative tasks in both input orders, A, duplicate A and B
must add 1,0,1 buffered calls. Only Update-first A adds an estimated-first
call. Both idle speculative seeds must add neither. That isolates 14 requests
while retaining the independent scrape of eight buffered and two first Updates,
the other event totals, 14 starts/completions and all 21 delivery cases.

Enabled signal buffered/first expectations: ordinary 4/2, successor 4/2,
later inputs 6/0, faults 4/2, recovery 2/2 and replacement 8/4. Of 12 first
signals, three lack capability and nine dispatch (six accepted, three faults).
Group timeout and error for the deadline race. Disabled signals contribute 4/2
and no dispatch. Reject unexpected event values in fixture series and missing
namespace labels, but ignore unrelated namespaces that may have background
work. Inflight remains process-wide and has no event label. These are source
predictions pending paired Actions evidence, not verified exporter results.
