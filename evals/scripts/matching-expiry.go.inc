package main

import (
	"fmt"
	"time"

	"go.temporal.io/server/common/primitives/timestamp"
	"google.golang.org/protobuf/types/known/durationpb"
)

func main() {
	now := time.Unix(1700000000, 5)
	for _, d := range []*durationpb.Duration{
		{}, {Nanos: -6}, {Seconds: -1, Nanos: -1}, {Seconds: 1, Nanos: 999999999},
		{Seconds: -315576000000}, {Seconds: 315576000000},
	} {
		delta := d.AsDuration()
		if timestamp.DurationValue(d) != delta {
			panic("activity and workflow timeout conversion disagree")
		}
		if delta == 0 {
			fmt.Println("expiry none")
			continue
		}
		expiry := now.Add(delta)
		fmt.Println("expiry", expiry.Unix(), expiry.Nanosecond())
	}
}
