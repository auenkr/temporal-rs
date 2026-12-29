package scanner

// Supply an idle scanner without starting any SDK workers or workflow starters.
func EvalIdleScanner() *Scanner {
	return &Scanner{lifecycleCancel: func() {}}
}
