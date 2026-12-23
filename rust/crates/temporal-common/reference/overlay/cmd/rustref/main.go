// Program rustref links the pinned Go server. It generates tables of the Rust port and produces
// expected results for its differential tests.
package main

import (
	"fmt"
	"os"
)

var commands = map[string]func(args []string){}

func main() {
	if len(os.Args) > 1 {
		if command, ok := commands[os.Args[1]]; ok {
			command(os.Args[2:])
			return
		}
	}
	fmt.Fprintln(os.Stderr, "usage: rustref <command> [args]; commands:")
	for name := range commands {
		fmt.Fprintln(os.Stderr, " ", name)
	}
	os.Exit(2)
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}
