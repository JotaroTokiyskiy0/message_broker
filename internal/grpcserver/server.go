package grpcserver

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pavel-polunin/message-broker/internal/broker"
	"github.com/pavel-polunin/message-broker/internal/model"
	"github.com/pavel-polunin/message-broker/internal/pubsub"
	"github.com/pavel-polunin/message-broker/internal/queue"
	pb "github.com/pavel-polunin/message-broker/proto/gen"
)

// Server реализует pb.MessageBrokerServiceServer.
type Server struct {
	pb.UnimplementedMessageBrokerServiceServer
	b *broker.Broker
}

func New(b *broker.Broker) *Server {
	return &Server{b: b}
}

func (s *Server) CreateQueue(_ context.Context, req *pb.CreateQueueRequest) (*pb.CreateQueueResponse, error) {
	if req.Name == "" {
		return nil, status.Error(codes.InvalidArgument, "name required")
	}
	if err := s.b.CreateQueue(req.Name); err != nil {
		return nil, status.Errorf(codes.Internal, "create queue: %v", err)
	}
	return &pb.CreateQueueResponse{QueueId: req.Name}, nil
}

func (s *Server) CreateTopic(_ context.Context, req *pb.CreateTopicRequest) (*pb.CreateTopicResponse, error) {
	if req.Name == "" {
		return nil, status.Error(codes.InvalidArgument, "name required")
	}
	if err := s.b.CreateTopic(req.Name); err != nil {
		return nil, status.Errorf(codes.Internal, "create topic: %v", err)
	}
	return &pb.CreateTopicResponse{TopicId: req.Name}, nil
}

func (s *Server) Publish(_ context.Context, req *pb.PublishRequest) (*pb.PublishResponse, error) {
	if req.Destination == "" {
		return nil, status.Error(codes.InvalidArgument, "destination required")
	}
	destType, err := pbDestType(req.DestinationType)
	if err != nil {
		return nil, err
	}
	msgID, err := s.b.Publish(req.Destination, destType, req.Payload, req.Headers)
	if err != nil {
		return nil, grpcErr(err)
	}
	return &pb.PublishResponse{MessageId: msgID}, nil
}

func (s *Server) Subscribe(req *pb.SubscribeRequest, stream pb.MessageBrokerService_SubscribeServer) error {
	destType, err := pbDestType(req.DestinationType)
	if err != nil {
		return err
	}

	ch, unsub, err := s.b.Subscribe(req.Destination, destType)
	if err != nil {
		return grpcErr(err)
	}
	defer unsub()

	s.b.TrackConnection(+1)
	defer s.b.TrackConnection(-1)

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case msg, ok := <-ch:
			if !ok {
				return nil
			}
			if err := stream.Send(modelToProto(msg)); err != nil {
				return err
			}
		}
	}
}

func (s *Server) Acknowledge(_ context.Context, req *pb.AckRequest) (*pb.AckResponse, error) {
	if req.MessageId == "" {
		return nil, status.Error(codes.InvalidArgument, "message_id required")
	}
	if err := s.b.Acknowledge(req.MessageId); err != nil {
		return nil, grpcErr(err)
	}
	return &pb.AckResponse{Ok: true}, nil
}

func (s *Server) ListQueues(_ context.Context, _ *pb.ListQueuesRequest) (*pb.ListQueuesResponse, error) {
	infos := s.b.Queues.List()
	out := make([]*pb.QueueInfo, 0, len(infos))
	for _, q := range infos {
		out = append(out, &pb.QueueInfo{
			Name:      q.Name,
			Pending:   int64(q.Pending),
			Unacked:   int64(q.Unacked),
			Consumers: int32(q.Consumers),
		})
	}
	return &pb.ListQueuesResponse{Queues: out}, nil
}

func (s *Server) GetStats(_ context.Context, _ *pb.GetStatsRequest) (*pb.GetStatsResponse, error) {
	st := s.b.GetStats()
	uptime := time.Since(st.StartedAt).Seconds()
	var throughput float64
	if uptime > 0 {
		throughput = float64(st.TotalPublished) / uptime
	}
	return &pb.GetStatsResponse{
		TotalPublished:    st.TotalPublished,
		TotalAcked:        st.TotalAcked,
		ThroughputPerSec:  throughput,
		ActiveConnections: st.ActiveConnections,
	}, nil
}

// ── helpers ────────────────────────────────────────────────────────────────────

func pbDestType(t pb.DestinationType) (model.DestType, error) {
	switch t {
	case pb.DestinationType_DESTINATION_TYPE_QUEUE:
		return model.DestQueue, nil
	case pb.DestinationType_DESTINATION_TYPE_TOPIC:
		return model.DestTopic, nil
	default:
		return 0, status.Errorf(codes.InvalidArgument, "unknown destination type: %v", t)
	}
}

func modelToProto(msg *model.Message) *pb.DeliveredMessage {
	return &pb.DeliveredMessage{
		MessageId:       msg.ID,
		Destination:     msg.Destination,
		Payload:         msg.Payload,
		Headers:         msg.Headers,
		PublishedAt:     msg.PublishedAt.UnixNano(),
		DeliveryAttempt: msg.DeliveryAttempt,
	}
}

func grpcErr(err error) error {
	if err == nil {
		return nil
	}
	switch err {
	case broker.ErrUnknownDestType,
		queue.ErrQueueNotFound,
		queue.ErrMessageNotFound,
		pubsub.ErrTopicNotFound:
		return status.Errorf(codes.NotFound, "%v", err)
	default:
		return status.Errorf(codes.Internal, "%v", err)
	}
}
