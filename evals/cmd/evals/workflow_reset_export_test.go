package main

import "testing"

func TestResetExport(t *testing.T) {
	for _, tc := range []struct {
		file          string
		target, other resetSetting
	}{
		{"dynamicconfig.yaml", resetEnabled, resetEnabled},
		{"reset-retry-disabled.yaml", resetDisabled, resetDisabled},
		{"reset-ns-off.yaml", resetDisabled, resetEnabled},
		{"reset-ns-on.yaml", resetEnabled, resetDisabled},
		{"missing.yaml", resetUnknown, resetUnknown},
	} {
		for ns, want := range map[string]resetSetting{"reset-export": tc.target, "other": tc.other} {
			got, err := readResetExport("../../config/"+tc.file, ns)
			if got != want || (err != nil) != (want == resetUnknown) {
				t.Fatalf("%s %s got %s (%v), want %s", tc.file, ns, got, err, want)
			}
		}
	}
	for _, data := range []string{"", "null", "[", "{}\n---\n{}", resetKey + ": [{value: bad}]",
		resetKey + ": [{value: true}, {value: false}]", resetKey + ": [{constraints: {namespaceId: x}, value: false}]"} {
		if got, err := resolveResetExport([]byte(data), "reset-export"); got != resetUnknown || err == nil {
			t.Fatalf("invalid snapshot %q resolved as %s (%v)", data, got, err)
		}
	}
}
