package main

import "testing"

func TestDedicatedMode(t *testing.T) {
	for _, control := range []string{"none", "same", "swap"} {
		option := "CANARY_RETRY_CONTROL=" + control
		if mode, err := dedicatedMode("grgg", "", []string{retryHistory, option}); err != nil || mode != retryHistory {
			t.Fatal(control, mode, err)
		}
		if _, err := dedicatedMode("gggg", "", []string{"CANARY_RETRY=true", option}); err == nil {
			t.Fatal("accepted static retry control", control)
		}
	}
	const count = "CANARY_POLICY_CHILDREN=11"
	for _, flags := range [][]string{{count}, {childHistory, count}, {policyHistory, "CANARY_POLICY_CHILDREN=9"}} {
		if _, err := dedicatedMode("gggg", "", flags); err == nil {
			t.Fatal("accepted invalid policy options", flags)
		}
	}
	for _, arm := range []string{"gggg", "grgg"} {
		if mode, err := dedicatedMode(arm, "", []string{policyHistory, count}); err != nil || mode != policyHistory {
			t.Fatalf("policy arm %s: %q %v", arm, mode, err)
		}
	}
	flags := []string{"CANARY_RESET_SIGNALS=true", "CANARY_RETRY=true", "CANARY_WINDOW=true", "CANARY_LOCAL_ACTIVITY=true", "CANARY_SEARCH_ATTRIBUTES=true", resetHandoff, timerHandoff, retryHistory, windowHistory, signalHistory, localHistory, "CANARY_TIMER_TIMEOUT=true", "CANARY_SIGNAL_CHAIN=true", "CANARY_CHILD_CANCEL=true", childHistory, policyHistory}
	for _, flag := range flags {
		for _, arm := range []string{"gggg", "rrrr", "grgg", "rggg", "rrgg", "gggr", "ggrg"} {
			got, err := dedicatedMode(arm, "", []string{"GITHUB_ACTIONS=true", flag})
			valid := arm == "gggg" || arm == "rrrr" || (flag == flags[0] && arm[2:] == "gg")
			if flag == resetHandoff || flag == timerHandoff || flag == retryHistory || flag == windowHistory || flag == signalHistory || flag == localHistory || flag == childHistory || flag == policyHistory {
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
		if got != search || err != nil || searchRole(arm, "") != role {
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

func TestDedicatedModePages(t *testing.T) {
	const search = "CANARY_SEARCH_ATTRIBUTES=true"
	for _, arm := range []string{"gggg", "rggg", "grgg", "rrgg", "rrrr", "gggr"} {
		for _, change := range []string{"", "control", "swap", "other"} {
			flags := []string{search, searchSwap, searchPages}
			want := arm == "gggg" || arm == "rrgg"
			if change != "" {
				flags = append(flags, "CANARY_SEARCH_CHANGE="+change)
				want = (change == "control" && arm == "gggg") || (change == "swap" && (arm == "gggg" || arm == "rggg"))
			}
			mode, err := dedicatedMode(arm, "", flags)
			if (err == nil) != want || (want && (mode != search || searchRole(arm, change) != "frontend")) {
				t.Fatalf("pages %s %q: %s %v", arm, change, mode, err)
			}
		}
	}
	for _, flags := range [][]string{
		{searchPages}, {search, searchPages}, {searchSwap, searchPages},
		{search, searchSwap, "CANARY_SEARCH_CHANGE=swap"},
		{search, searchSwap, searchPages, "CANARY_SIGNAL_CHAIN=true"},
		{search, searchSwap, searchPages, "CANARY_TIMER_TIMEOUT=true"},
	} {
		if _, err := dedicatedMode("gggg", "", flags); err == nil {
			t.Fatal("accepted invalid pages flags", flags)
		}
	}
}

func TestDedicatedModeTimerExpiry(t *testing.T) {
	for _, arm := range []string{"gggg", "grgg"} {
		if mode, err := dedicatedMode(arm, "", []string{timerExpiry, timerHandoff}); err != nil || mode != timerHandoff {
			t.Fatal(arm, mode, err)
		}
	}
	for _, flags := range [][]string{{timerExpiry}, {timerExpiry, "CANARY_TIMER_TIMEOUT=true"}, {timerHandoff, timerExpiry, localHistory}} {
		if _, err := dedicatedMode("gggg", "", flags); err == nil {
			t.Fatal("accepted incompatible timer expiry", flags)
		}
	}
}

func TestDedicatedModeWindowCrash(t *testing.T) {
	for _, arm := range []string{"gggg", "grgg"} {
		if mode, err := dedicatedMode(arm, "", []string{windowHistory, windowCrash}); err != nil || mode != windowHistory {
			t.Fatal(arm, mode, err)
		}
	}
	for _, flags := range [][]string{{windowCrash}, {windowCrash, "CANARY_WINDOW=true"}, {windowCrash, timerHandoff}, {windowHistory, windowCrash, "CANARY_CRASH=true"}} {
		if _, err := dedicatedMode("gggg", "", flags); err == nil {
			t.Fatal("accepted incompatible window crash", flags)
		}
	}
}

func TestDedicatedModeWindowSubmit(t *testing.T) {
	for _, arm := range []string{"gggg", "grgg"} {
		if mode, err := dedicatedMode(arm, "", []string{windowSubmit, windowCrash, windowHistory}); err != nil || mode != windowHistory {
			t.Fatal(arm, mode, err)
		}
	}
	for _, flags := range [][]string{{windowSubmit}, {windowHistory, windowSubmit}, {windowCrash, windowSubmit}} {
		if _, err := dedicatedMode("gggg", "", flags); err == nil {
			t.Fatal("accepted offline submission without a window crash", flags)
		}
	}
}

func TestDedicatedModeWindowLoss(t *testing.T) {
	for _, arm := range []string{"gggg", "grgg"} {
		if mode, err := dedicatedMode(arm, "", []string{windowHistory, windowCrash, windowLoss}); err != nil || mode != windowHistory {
			t.Fatal(arm, mode, err)
		}
	}
	for _, flags := range [][]string{{windowLoss}, {windowHistory, windowLoss}, {windowHistory, windowCrash, windowSubmit, windowLoss}} {
		if _, err := dedicatedMode("gggg", "", flags); err == nil {
			t.Fatal("accepted incompatible reply loss", flags)
		}
	}
}
