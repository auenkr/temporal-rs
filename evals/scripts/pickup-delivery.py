"""Suppress one History success below the unmodified Matching retry policy."""
import json
import os
from pathlib import Path

src = Path('go/client/history/client.go').resolve()
out = Path(os.environ['RUNNER_TEMP']) / 'pickup-client.go'
text = src.read_text().replace('import (', 'import (\n\t"os"\n\t"fmt"', 1)
pos = text.index('func (c *clientImpl) RecordActivityTaskStarted(')
pos = text.index('\tif err := c.executeWithRedirect', pos)
text = text[:pos] + r'''    raceDir := os.Getenv("PICKUP_GATE")
    worker := request.GetPollRequest().GetIdentity()
    competing := raceDir != "" && (worker == "race-a" || worker == "race-b") && len(request.GetComponentRef()) > 0
    race := competing && request.GetStamp() == 2
    track := worker == "delivery-worker"
    if competing {
        _, lossErr := os.Stat(raceDir+"/race-loss")
        track = lossErr == nil
    }
    if race {
        if err := os.WriteFile(raceDir+"/"+worker, []byte(request.RequestId), 0600); err != nil { return nil, err }
        for {
            if _, err := os.Stat(raceDir+"/race-release"); err == nil { break }
            select {
            case <-ctx.Done(): return nil, ctx.Err()
            case <-time.After(time.Millisecond):
            }
        }
    }
''' + text[pos:]
pos = text.index('\t\treturn nil, err', text.index('if err := c.executeWithRedirect', pos))
text = text[:pos] + r'''        if race {
            _ = os.WriteFile(raceDir+"/"+worker+"-error", []byte(fmt.Sprintf("%s %T %v", request.RequestId, err, err)), 0600)
        }
        if dir := os.Getenv("PICKUP_GATE"); dir != "" && track {
            if f, e := os.OpenFile(dir+"/reject", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600); e == nil {
                fmt.Fprintf(f, "%s %d %T %v\n", request.RequestId, request.Stamp, err, err)
                f.Close()
            }
        }
''' + text[pos:]
pos = text.index('\treturn response, nil', pos)
text = text[:pos] + r'''    if race {
        _ = os.WriteFile(raceDir+"/"+worker+"-success", []byte(fmt.Sprintf("%s %d", request.RequestId, os.Getpid())), 0600)
    }
    if dir := os.Getenv("PICKUP_GATE"); dir != "" && track && request.GetStamp() >= 2 && len(request.GetComponentRef()) > 0 {
        line := fmt.Sprintf("%s %s %d %d %d\n", request.RequestId, response.GetActivityRunId(), response.GetAttempt(), response.GetStartedTime().AsTime().UnixNano(), os.Getpid())
        file, err := os.OpenFile(dir+"/calls", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
        if err != nil { return nil, err }
        if _, err := file.WriteString(line); err != nil { file.Close(); return nil, err }
        file.Close()
        if request.GetStamp() != 2 { return response, nil }
        marker, err := os.OpenFile(dir+"/held", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
        if err == nil {
            marker.Close()
            deadline, _ := ctx.Deadline()
            _ = os.WriteFile(dir+"/budget", []byte(time.Until(deadline).String()), 0600)
            for {
                if _, err := os.Stat(dir+"/release"); err == nil { break }
                select {
                case <-ctx.Done(): return nil, ctx.Err()
                case <-time.After(10*time.Millisecond):
                }
            }
            if err := os.WriteFile(dir+"/lost", []byte(request.RequestId), 0600); err != nil { return nil, err }
            return nil, serviceerror.NewUnavailable("fixture lost committed pickup")
        }
        if !os.IsExist(err) { return nil, err }
    }
''' + text[pos:]
out.write_text(text)
(out.parent / 'pickup.json').write_text(json.dumps({'Replace': {str(src): str(out)}}))
