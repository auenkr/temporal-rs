package main

import "testing"

func TestChildSenderResults(t *testing.T) {
	const cut = `Err(Status { code: Unavailable, message: "transport error", source: None })`
	const canceled = `Err(Status { code: Unavailable, message: "operation was canceled", source: None })`
	const done = `Err(Status { code: NotFound, message: "Pending child execution not found." })`
	const eof = "*serviceerror.Unavailable error reading from server: EOF"
	const missing = "*serviceerror.NotFound Pending child execution not found."
	for _, lines := range [][]string{{cut, done}, {cut, canceled, done}, {eof, missing}} {
		if !validChildSender(lines) {
			t.Errorf("rejected %q", lines)
		}
	}
	for _, lines := range [][]string{
		nil, {cut}, {canceled, done}, {cut, cut, done}, {cut, canceled, canceled, done},
		{cut, "Unavailable connection refused", done}, {cut, "Ok(())", done},
		{cut, done, done}, {cut, done, canceled}, {eof, canceled, missing}, {cut, missing},
	} {
		if validChildSender(lines) {
			t.Errorf("accepted %q", lines)
		}
	}
}
