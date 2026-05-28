package grpcserver_test

import (
	"context"
	"net"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/pavel-polunin/message-broker/internal/broker"
	"github.com/pavel-polunin/message-broker/internal/grpcserver"
	"github.com/pavel-polunin/message-broker/internal/storage"
	pb "github.com/pavel-polunin/message-broker/proto/gen"
)

const bufSize = 1 << 20

func startServer(t *testing.T) (pb.MessageBrokerServiceClient, func()) {
	t.Helper()

	f, _ := os.CreateTemp("", "grpc_test_*.wal")
	path := f.Name()
	f.Close()
	wal, err := storage.Open(path)
	if err != nil {
		t.Fatalf("WAL: %v", err)
	}
	b, err := broker.New(wal)
	if err != nil {
		t.Fatalf("broker.New: %v", err)
	}

	lis := bufconn.Listen(bufSize)
	gs := grpc.NewServer()
	pb.RegisterMessageBrokerServiceServer(gs, grpcserver.New(b))
	go gs.Serve(lis)

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}

	client := pb.NewMessageBrokerServiceClient(conn)
	cleanup := func() {
		conn.Close()
		gs.Stop()
		wal.Close()
		os.Remove(path)
	}
	return client, cleanup
}

func TestGRPC_CreateQueue(t *testing.T) {
	client, cleanup := startServer(t)
	defer cleanup()

	resp, err := client.CreateQueue(context.Background(), &pb.CreateQueueRequest{Name: "orders"})
	if err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if resp.QueueId != "orders" {
		t.Errorf("QueueId = %q, want orders", resp.QueueId)
	}
}

func TestGRPC_CreateQueue_EmptyName(t *testing.T) {
	client, cleanup := startServer(t)
	defer cleanup()

	_, err := client.CreateQueue(context.Background(), &pb.CreateQueueRequest{Name: ""})
	if err == nil {
		t.Fatal("expected error for empty name")
	}
}

func TestGRPC_CreateTopic(t *testing.T) {
	client, cleanup := startServer(t)
	defer cleanup()

	resp, err := client.CreateTopic(context.Background(), &pb.CreateTopicRequest{Name: "alerts"})
	if err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	if resp.TopicId != "alerts" {
		t.Errorf("TopicId = %q, want alerts", resp.TopicId)
	}
}

func TestGRPC_PublishAndSubscribeQueue(t *testing.T) {
	client, cleanup := startServer(t)
	defer cleanup()

	_, err := client.CreateQueue(context.Background(), &pb.CreateQueueRequest{Name: "jobs"})
	if err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	stream, err := client.Subscribe(ctx, &pb.SubscribeRequest{
		Destination:     "jobs",
		DestinationType: pb.DestinationType_DESTINATION_TYPE_QUEUE,
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	pubResp, err := client.Publish(context.Background(), &pb.PublishRequest{
		Destination:     "jobs",
		DestinationType: pb.DestinationType_DESTINATION_TYPE_QUEUE,
		Payload:         []byte("task1"),
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	msg, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	if msg.MessageId != pubResp.MessageId {
		t.Errorf("MessageId = %q, want %q", msg.MessageId, pubResp.MessageId)
	}
	if string(msg.Payload) != "task1" {
		t.Errorf("Payload = %q, want task1", msg.Payload)
	}

	_, err = client.Acknowledge(context.Background(), &pb.AckRequest{MessageId: pubResp.MessageId})
	if err != nil {
		t.Fatalf("Acknowledge: %v", err)
	}
}

func TestGRPC_PublishTopic(t *testing.T) {
	client, cleanup := startServer(t)
	defer cleanup()

	_, err := client.CreateTopic(context.Background(), &pb.CreateTopicRequest{Name: "events"})
	if err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := client.Subscribe(ctx, &pb.SubscribeRequest{
		Destination:     "events",
		DestinationType: pb.DestinationType_DESTINATION_TYPE_TOPIC,
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Даём серверной горутине Subscribe время зарегистрировать подписчика.
	time.Sleep(50 * time.Millisecond)

	_, err = client.Publish(context.Background(), &pb.PublishRequest{
		Destination:     "events",
		DestinationType: pb.DestinationType_DESTINATION_TYPE_TOPIC,
		Payload:         []byte("hello"),
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	msg, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	if string(msg.Payload) != "hello" {
		t.Errorf("Payload = %q, want hello", msg.Payload)
	}
}

func TestGRPC_Acknowledge_EmptyID(t *testing.T) {
	client, cleanup := startServer(t)
	defer cleanup()

	_, err := client.Acknowledge(context.Background(), &pb.AckRequest{MessageId: ""})
	if err == nil {
		t.Fatal("expected error for empty message_id")
	}
}

func TestGRPC_Publish_EmptyDestination(t *testing.T) {
	client, cleanup := startServer(t)
	defer cleanup()

	_, err := client.Publish(context.Background(), &pb.PublishRequest{
		Destination:     "",
		DestinationType: pb.DestinationType_DESTINATION_TYPE_QUEUE,
		Payload:         []byte("x"),
	})
	if err == nil {
		t.Fatal("expected error for empty destination")
	}
}

func TestGRPC_ListQueues(t *testing.T) {
	client, cleanup := startServer(t)
	defer cleanup()

	_, _ = client.CreateQueue(context.Background(), &pb.CreateQueueRequest{Name: "q1"})
	_, _ = client.CreateQueue(context.Background(), &pb.CreateQueueRequest{Name: "q2"})

	resp, err := client.ListQueues(context.Background(), &pb.ListQueuesRequest{})
	if err != nil {
		t.Fatalf("ListQueues: %v", err)
	}
	if len(resp.Queues) != 2 {
		t.Errorf("got %d queues, want 2", len(resp.Queues))
	}
}

func TestGRPC_GetStats(t *testing.T) {
	client, cleanup := startServer(t)
	defer cleanup()

	resp, err := client.GetStats(context.Background(), &pb.GetStatsRequest{})
	if err != nil {
		t.Fatalf("GetStats: %v", err)
	}
	if resp.TotalPublished != 0 {
		t.Errorf("TotalPublished = %d, want 0", resp.TotalPublished)
	}
}
