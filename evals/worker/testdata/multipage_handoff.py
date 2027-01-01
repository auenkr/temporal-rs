"""Observe only completed pages two and four in one scheduled batch."""
from repeated_handoff import edit, query, checker

edit('cmd/sdk-canary/batch_cancel.go', 'request.MaxOperationsPerSecond = 0.55',
     'request.MaxOperationsPerSecond = 1.34')
edit(query,'point, err := readCheckpoint(ctx, c, ns, count)', '''if resp.Count!=int64(4*round) {return fmt.Errorf("waiting for four more visible cancellations")}
            point, err := readCheckpoint(ctx, c, ns, count)''')
edit(query,'resp.Count != int64(2*round) || point.SuccessCount != 2*round',
     'resp.Count != int64(4*round) || point.SuccessCount != 4*round || point.CurrentPage!=2*round')
edit(query,'saved, observed := 2*round, 2*round','saved, observed := 4*round, 4*round')
edit(query,'observed = 2*round','observed = 4*round')
edit(checker,'(2, 2) if membership','(4, 4) if membership')
edit(checker,'3 if explicit else 2','3 if explicit else 4')
edit(checker,"data['continuation.json']['outgoing']!=data['stopped.json']['PageToken']",
     "data['scan.json'][1]['outgoing']!=data['stopped.json']['PageToken']")
edit(checker,'(2,4,4,11,0)','(4,8,8,11,0)')
edit(checker,"for w,r in data['continuation.json']['next']", "for page in data['scan.json'][:2] for w,r in page['next']")
edit(checker,"if p['page']==2", "if p['page']==4")
edit(checker,"pages[0]['page']==1", "pages[0]['page']==2")
edit(checker,'confirmed=2,4 remaining=7','confirmed=4,8 remaining=3')
