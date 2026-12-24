package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/robfig/cron/v3"
	"go.temporal.io/server/common/backoff"
)

func init() {
	commands["cron-backoff"] = func(args []string) {
		from, err := strconv.ParseInt(args[1], 10, 64)
		check(err)
		now, err := strconv.ParseInt(args[2], 10, 64)
		check(err)
		fmt.Print(int64(backoff.GetBackoffForNextSchedule(args[0], time.Unix(0, from), time.Unix(0, now))))
	}
}

func cronBackoff(spec string, scheduled, now time.Time) time.Duration {
	if !strings.Contains(spec, "TZ=Pacific/Apia ") || scheduled.Year() < 2006 || scheduled.Year() > 2011 || now.Before(scheduled) {
		return backoff.GetBackoffForNextSchedule(spec, scheduled, now)
	}
	// Never leave a spinning goroutine in the generator. A process lets us
	// stop this call and verify where Go stalled before computing an oracle.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "cron-backoff", spec, fmt.Sprint(scheduled.UnixNano()), fmt.Sprint(now.UnixNano()))
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGQUIT) }
	cmd.WaitDelay = time.Second
	var trace bytes.Buffer
	cmd.Stderr = &trace
	out, err := cmd.Output()
	if err == nil {
		value, err := strconv.ParseInt(string(out), 10, 64)
		check(err)
		return time.Duration(value)
	}
	if ctx.Err() == nil || !strings.Contains(trace.String(), "cron/v3.(*SpecSchedule).Next") {
		panic(fmt.Sprintf("unexpected Go cron failure: %v\n%s", err, trace.String()))
	}
	line := fmt.Sprintf("spec=%q scheduled=%d now=%d", spec, scheduled.UnixNano(), now.UnixNano())
	fmt.Fprintln(os.Stderr, "Go cron timed out at the Apia gap, resuming after the missing day:", line)
	if path := os.Getenv("RUSTREF_RESUMED"); path != "" {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		check(err)
		_, err = fmt.Fprintln(f, line)
		check(err)
		check(f.Close())
	}
	// At the gap, there are no remaining instants before local Dec 31.
	// Resume Go's search one second before it and keep the original now,
	// five-year search horizon and ceiling to whole seconds.
	schedule, err := cron.ParseStandard(spec)
	check(err)
	zone, err := time.LoadLocation("Pacific/Apia")
	check(err)
	gap := time.Date(2011, 12, 30, 10, 0, 0, 0, time.UTC)
	next := schedule.Next(gap.Add(-time.Second))
	if next.IsZero() || next.In(zone).Year() > scheduled.In(zone).Year()+5 {
		return backoff.NoBackoff
	}
	for next.Before(now) {
		next = schedule.Next(next)
		if next.IsZero() {
			return backoff.NoBackoff
		}
	}
	return (next.Sub(now) + time.Second - 1) / time.Second * time.Second
}
