// Package refsource stands in for math/rand and google/uuid, so that the reference program and the
// Rust server see the same values.
package refsource

import "fmt"

var (
	// Value is what every random number between 0 and 1 is.
	Value float64
	// Made has the IDs made since the last reset.
	Made []string
)

func Reset(value float64) {
	Value = value
	Made = nil
}

func Float64() float64 { return Value }

func Intn(n int) int { return int(Value * float64(n)) }

func Int63n(n int64) int64 { return int64(Value * float64(n)) }

func NewString() string {
	id := fmt.Sprintf("00000000-0000-4000-8000-%012d", len(Made)+1)
	Made = append(Made, id)
	return id
}
