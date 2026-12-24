// Command matching-probe calls the Rust matching listener from grpc-go.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	taskqueue "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding/gzip"
)

func main() {
	if len(os.Args) != 2 {
		log.Fatal("expected matching host:port")
	}
	if err := probe(os.Args[1]); err != nil {
		log.Fatal(err)
	}
}

func probe(address string) error {
	if err := cluster.CheckAuthorities(address, cluster.Rust); err != nil {
		return err
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := matchingservice.NewMatchingServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	request := &matchingservice.ListTaskQueuePartitionsRequest{
		Namespace: "temporal-system",
		TaskQueue: &taskqueue.TaskQueue{Name: "orders"},
	}
	for _, options := range [][]grpc.CallOption{nil, {grpc.UseCompressor(gzip.Name)}} {
		info, err := client.ListTaskQueuePartitions(ctx, request, options...)
		if err != nil {
			return err
		}
		for _, partitions := range [][]*taskqueue.TaskQueuePartitionMetadata{
			info.ActivityTaskQueuePartitions, info.WorkflowTaskQueuePartitions,
		} {
			if len(partitions) == 0 || partitions[0].Key != "orders" || partitions[0].OwnerHostName != address {
				return fmt.Errorf("unexpected partition metadata from %s: %v", address, partitions)
			}
		}
	}
	fmt.Println("grpc-go matching partition lookup passed with identity and gzip")
	return nil
}
