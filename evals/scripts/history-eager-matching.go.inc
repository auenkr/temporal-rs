    queue := request.GetTaskQueuePartition().GetTaskQueue()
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
