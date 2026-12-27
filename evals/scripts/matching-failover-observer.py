"""Observe namespace transitions under Go Matching's partition lock on Actions."""
import json
import os
from pathlib import Path

source = Path('service/matching/matching_engine.go').resolve()
text = source.read_text()
anchor = '\t// Stopping a partition waits on persistence, so it runs in the background.'
if text.count(anchor) != 1:
    raise RuntimeError('review Matching namespace callback')
marker = r'''
	if !deletedFromDB && ns.IsGlobalNamespace() {
		fmt.Printf("EVAL_MATCHING_NAMESPACE %s %d %s\n", ns.Name(), ns.FailoverVersion(""), e.namespaceStateTagValue(ns))
	}
'''
temp = Path(os.environ['RUNNER_TEMP'])
replacement = temp / source.name
replacement.write_text(text.replace(anchor, marker + anchor))
(temp / 'matching-observer.json').write_text(json.dumps({'Replace': {str(source): str(replacement)}}))
