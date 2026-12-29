# SQL visibility cursor timestamps

The SQL list continuation contains CloseTime, StartTime and QueryTime. Go
time.Time.UnmarshalJSON falls back to time.Parse for a comma fraction or a
one-digit hour. Chrono's default deserializer rejects comma fractions and
accepts a space separator and leap seconds that Go rejects. Use the same
Go-compatible parser as visibility datetime predicates for all three fields.
Keep null and duplicate key handling in the cursor visitor.

TestRustVisibilityCamelCursor rewrites fractional seconds on every continuation
and supplies a fixed one-digit-hour QueryTime. The following page compares
the clock and row with Go. The pair also covers closed rows and ties. This
tests alternate input accepted by Go, not the canonical format Go emits.
Exact invalid timestamp diagnostics and offsets of 24 hours remain outside
coverage. The shared search attribute parser rejects those offsets.
