    queue := request.GetTaskQueuePartition().GetTaskQueue()
    if strings.HasPrefix(queue, "eager-mixed-") {
        if len(request.Items) != 3 { panic("expected one three-item grant batch") }
        for i, item := range request.Items {
            if item.Count != 1 || item.GetPriority().GetPriorityKey() != int32(i+1) { panic("unexpected eager grant order") }
        }
        println("eager grant control mixed", queue)
        return &matchingservice.GrantEagerDispatchResponse{Items: []*matchingservice.GrantEagerDispatchResponse_Item{
            {GrantedCount: 1}, {GrantedCount: 0}, {GrantedCount: 1},
        }}, nil
    }
    for _, name := range []string{"eager-pinned-partial", "eager-auto-partial"} {
        if strings.HasPrefix(queue, name+"-") {
            if len(request.Items) != 2 { panic("unexpected deployment grant batch") }
            for _, item := range request.Items {
                if item.GetCount() != 1 || item.GetVersion().GetDeploymentName() != name || item.GetVersion().GetBuildId() != "blue" { panic("incorrect deployment grant version") }
            }
            println("eager partial deployment grant", name)
            return &matchingservice.GrantEagerDispatchResponse{Items: []*matchingservice.GrantEagerDispatchResponse_Item{{GrantedCount: 1}, {GrantedCount: 0}}}, nil
        }
    }
    for _, mode := range []string{"denied", "malformed", "error"} {
        if strings.HasPrefix(queue, "eager-"+mode+"-") || (mode == "denied" && strings.HasPrefix(queue, "destination-denied-")) {
            if len(request.Items) != 1 || request.Items[0].Count != 1 { panic("unexpected grant batch") }
            println("eager grant control", mode, queue)
            switch mode {
            case "denied":
                return &matchingservice.GrantEagerDispatchResponse{Items: []*matchingservice.GrantEagerDispatchResponse_Item{{GrantedCount: 0}}}, nil
            case "malformed":
                return &matchingservice.GrantEagerDispatchResponse{}, nil
            case "error":
                return nil, serviceerror.NewInvalidArgument("forced eager grant failure")
            }
        }
    }
