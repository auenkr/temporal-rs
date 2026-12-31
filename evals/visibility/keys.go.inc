package main

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

func main() {
	for n := 0; n <= 516; n++ {
		for _, suffix := range []string{"", "é", "猫", "😀"} {
			run := strings.Repeat("r", n) + suffix
			for _, workflow := range []string{"", "a~b", strings.Repeat("猫😀éa", 52)} {
				fmt.Printf("doc\t%s\t%s\t%s\n", workflow, run, GetDocID(workflow, run))
			}
		}
	}
	for _, shard := range []int32{-1 << 31, 0, 17, 1<<31 - 1} {
		for _, task := range []int64{-1 << 63, -1, 0, 1<<63 - 1} {
			fmt.Printf("task\t%d\t%d\t%s\n", shard, task, GetVisibilityTaskKey(shard, task))
		}
	}
}
