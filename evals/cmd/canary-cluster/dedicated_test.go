package main

import "testing"

func TestDedicatedMode(t *testing.T) {
	flags := []string{"CANARY_RESET_SIGNALS=true", "CANARY_LOCAL_ACTIVITY=true", "CANARY_SEARCH_ATTRIBUTES=true", "CANARY_RESET_HANDOFF=true"}
	for _, flag := range flags {
		for _, arm := range []string{"gggg", "rrrr", "grgg", "rggg", "rrgg", "gggr", "ggrg"} {
			got, err := dedicatedMode(arm, "", []string{"GITHUB_ACTIONS=true", flag})
			valid := arm == "gggg" || arm == "rrrr" || (flag == flags[0] && arm[2:] == "gg")
			if flag == "CANARY_RESET_HANDOFF=true" {
				valid = arm == "gggg" || arm == "grgg"
			}
			if valid && (err != nil || got != flag) || !valid && (err == nil || got != "") {
				t.Fatalf("%s %s got %q %v", arm, flag, got, err)
			}
		}
		if _, err := dedicatedMode("gggg", "history", []string{flag}); err == nil {
			t.Fatal("accepted live replacement", flag)
		}
		for _, other := range append(flags, "CANARY_BATCH_CANCEL=true", "CANARY_SOAK=true", "CANARY_OPEN_CURSOR=true", "CANARY_APP_LOSS=true") {
			if other != flag {
				if _, err := dedicatedMode("gggg", "", []string{flag, other}); err == nil {
					t.Fatal("accepted incompatible flags", flag, other)
				}
			}
		}
	}
	if got, err := dedicatedMode("rggg", "history", []string{"CANARY_OPEN_CURSOR=true", "CANARY_SWAP_HISTORY=true"}); err != nil || got != "" {
		t.Fatal("intercepted existing cursor transfer", got, err)
	}
}
