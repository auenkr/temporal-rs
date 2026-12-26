import json
import sys
from pathlib import Path


out = Path(sys.argv[1])
source = Path('service/history/archival/archiver.go').resolve()
text = source.read_text()
start = text.index('return historyArchiver.Archive(')
end = text.index('\n\t})', start)
text = text[:end] + '''
    }, func(catalog *carchiver.ArchiveFeatureCatalog) {
        catalog.ProgressManager = fixtureProgress{}
    })''' + text[end + len('\n\t})'):]
text += '''
type fixtureProgress struct{}

func (fixtureProgress) HasProgress(context.Context) bool { return false }
func (fixtureProgress) LoadProgress(context.Context, any) error { panic("no saved progress") }
func (fixtureProgress) RecordProgress(context.Context, any) error { return nil }
'''
replacement = out / 'gcs-archiver.go'
replacement.write_text(text)
(out / 'gcs-overlay.json').write_text(json.dumps({'Replace': {str(source): str(replacement)}}))
