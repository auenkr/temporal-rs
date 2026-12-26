// Command frontend-descriptors inventories the exact services linked into evals.
package main

import (
	"fmt"

	operator "go.temporal.io/api/operatorservice/v1"
	workflow "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
)

func main() {
	for _, service := range []*grpc.ServiceDesc{&workflow.WorkflowService_ServiceDesc, &operator.OperatorService_ServiceDesc, &admin.AdminService_ServiceDesc} {
		for _, method := range service.Methods {
			fmt.Printf("/%s/%s\tunary\n", service.ServiceName, method.MethodName)
		}
		for _, stream := range service.Streams {
			fmt.Printf("/%s/%s\tstream\n", service.ServiceName, stream.StreamName)
		}
	}
}
