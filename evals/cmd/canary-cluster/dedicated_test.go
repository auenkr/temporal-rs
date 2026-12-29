package main

import "testing"

func TestDedicatedMode(t *testing.T) {
	flags := []string{"CANARY_RESET_SIGNALS=true", "CANARY_LOCAL_ACTIVITY=true", "CANARY_SEARCH_ATTRIBUTES=true", resetHandoff, localHistory}
	for _, flag := range flags {
		for _, arm := range []string{"gggg", "rrrr", "grgg", "rggg", "rrgg", "gggr", "ggrg"} {
			got, err := dedicatedMode(arm, "", []string{"GITHUB_ACTIONS=true", flag})
			valid := arm == "gggg" || arm == "rrrr" || (flag == flags[0] && arm[2:] == "gg")
			if flag == resetHandoff || flag == localHistory {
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

func TestDedicatedModeOptions(t *testing.T) {
	const search = "CANARY_SEARCH_ATTRIBUTES=true"
	for arm, role := range map[string]string{"gggg": "frontend", "rrgg": "frontend", "grgg": "history", "rggg": "history"} {
		got, err := dedicatedMode(arm, "", []string{searchSwap, search})
		if got != search || err != nil || searchRole(arm) != role {
			t.Fatalf("search swap %s: %s %v", arm, got, err)
		}
	}
	for _, arm := range []string{"gggg", "rrrr"} {
		for _, flag := range []string{localLoss, "CANARY_LOCAL_LOSS=false"} {
			if got, err := dedicatedMode(arm, "", []string{localActivity, flag}); got != localActivity || err != nil {
				t.Fatalf("local %s: %s %v", arm, got, err)
			}
		}
	}
	for _, flags := range [][]string{
		{localLoss}, {searchSwap}, {localHistory, localLoss}, {localActivity, localLoss, localHistory},
		{resetHandoff, localLoss}, {localActivity, searchSwap}, {search, searchSwap, resetHandoff},
		{search, searchSwap, "CANARY_BATCH_CANCEL=false"}, {localActivity, localLoss, "CANARY_CRASH=true"},
	} {
		if _, err := dedicatedMode("gggg", "", flags); err == nil {
			t.Fatal("accepted conflicting options", flags)
		}
	}
	for _, arm := range []string{"rrrr", "gggr", "ggrg"} {
		if _, err := dedicatedMode(arm, "", []string{search, searchSwap}); err == nil {
			t.Fatal("accepted search replacement with wrong peers", arm)
		}
	}
}
