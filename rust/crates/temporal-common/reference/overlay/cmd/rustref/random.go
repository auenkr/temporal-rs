package main

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
)

// cases writes one JSON object per line. The seed makes a failure reproducible.
type cases struct {
	*rand.Rand
	out *json.Encoder
}

func newCases(args []string) *cases {
	if len(args) != 1 {
		panic("expected a seed")
	}
	seed, err := strconv.ParseUint(args[0], 10, 64)
	check(err)
	fmt.Fprintln(os.Stderr, "seed", seed)
	return &cases{rand.New(rand.NewPCG(seed, 0)), json.NewEncoder(os.Stdout)}
}

type object = map[string]any

func (c *cases) emit(kind string, in, out any) {
	check(c.out.Encode(object{"kind": kind, "in": in, "out": out}))
}

// chance is true once in n times.
func (c *cases) chance(n int) bool { return c.IntN(n) == 0 }

func pick[T any](c *cases, from ...T) T { return from[c.IntN(len(from))] }

var letters = [][]rune{
	[]rune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"),
	[]rune("abc-_./:% +0123456789"),
	[]rune("aä\u00dfñΩж任务キュー\u0301\u200d\U0001F389\U00020000"),
}

// text returns strings from empty to more than 1000 bytes.
func (c *cases) text() string {
	length := 0
	switch c.IntN(20) {
	case 0:
	case 1:
		length = 100 + c.IntN(1000)
	default:
		length = 1 + c.IntN(40)
	}
	alphabet := pick(c, letters...)
	var out strings.Builder
	for range length {
		out.WriteRune(pick(c, alphabet...))
	}
	return out.String()
}

// id returns what ids and names usually look like, and random text.
func (c *cases) id() string {
	if c.chance(2) {
		return c.text()
	}
	var b [16]byte
	for i := range b {
		b[i] = byte(c.Uint32())
	}
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}
