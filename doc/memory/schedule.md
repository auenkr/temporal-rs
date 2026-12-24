# Schedule specs

`temporal-schedule` ports `go/service/worker/scheduler/spec.go` and `calendar.go`: the canonical form,
validation, and the search for matching times. It has no workflow code, so the scheduler workflow, the
CHASM scheduler and the frontend's schedule validation can all use it: `SpecBuilder::compile`, then
`CompiledSpec::next_time` and `canonical_form`.

- Results end up in workflow histories. A difference from Go is a nondeterminism error after a worker
  takes over a schedule, not only a wrong time.
- `Location` is Go's `time.Location`, not chrono-tz: `ScheduleSpec.timezone_data` holds a time zone file
  from the user, and the calendar search depends on what `time.Date` does with skipped and repeated times.
  It reads the same system directories as Go, then the zones compiled into `jiff-tzdb`. Go and Rust can
  use different versions of the compiled-in zones; install tzdata on both hosts.
- Not supported: a zip file in `$ZONEINFO` (a directory works).
- The jitter hashes `Time.MarshalBinary` of the nominal time in UTC plus the seed.
- Excluded calendars are not validated, so their ranges can hold any `int32`.
- `schedule-compat.yml` compares random specs, every zone in `zone1970.tab` around its transitions, and
  damaged zone files with the Go code. The log prints the seed; pass it to a manual run to repeat a failure.
- A structured calendar without any second, minute or hour is valid and never matches. Go's search, and
  so ours, then tries every second until the year 2100, which takes about a minute for each search. The
  generator bounds such specs to one day, and has a few without a bound that start in 2099.
