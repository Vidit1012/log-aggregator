package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"time"

	"github.com/segmentio/kafka-go"
	pb "github.com/vidit/log-aggregator/proto/gen"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

type logServer struct {
	pb.UnimplementedLogServiceServer
	writer *kafka.Writer
}

type LogMessage struct {
	ID          string    `json:"id"`
	ServiceName string    `json:"service_name"`
	Level       string    `json:"level"`
	Message     string    `json:"message"`
	Timestamp   time.Time `json:"timestamp"`
}

func (s *logServer) SendLog(ctx context.Context, entry *pb.LogEntry) (*pb.LogResponse, error) {
	id := fmt.Sprintf("%d", time.Now().UnixNano())

	ts := time.Now()
	if entry.Timestamp != nil {
		ts = entry.Timestamp.AsTime()
	}

	msg := LogMessage{
		ID:          id,
		ServiceName: entry.ServiceName,
		Level:       entry.Level,
		Message:     entry.Message,
		Timestamp:   ts,
	}

	data, err := json.Marshal(msg)
	if err != nil {
		return &pb.LogResponse{Success: false}, err
	}

	err = s.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(entry.ServiceName),
		Value: data,
	})
	if err != nil {
		return &pb.LogResponse{Success: false}, err
	}

	return &pb.LogResponse{Success: true, Id: id}, nil
}

func (s *logServer) SendLogStream(stream pb.LogService_SendLogStreamServer) error {
	var count int
	for {
		entry, err := stream.Recv()
		if err != nil {
			break
		}

		id := fmt.Sprintf("%d-%d", time.Now().UnixNano(), count)
		ts := time.Now()
		if entry.Timestamp != nil {
			ts = entry.Timestamp.AsTime()
		}

		msg := LogMessage{
			ID:          id,
			ServiceName: entry.ServiceName,
			Level:       entry.Level,
			Message:     entry.Message,
			Timestamp:   ts,
		}

		data, err := json.Marshal(msg)
		if err != nil {
			continue
		}

		_ = s.writer.WriteMessages(stream.Context(), kafka.Message{
			Key:   []byte(entry.ServiceName),
			Value: data,
		})
		count++
	}
	return stream.SendAndClose(&pb.LogResponse{Success: true})
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	kafkaBroker := getEnv("KAFKA_BROKER", "localhost:9092")
	kafkaTopic := getEnv("KAFKA_TOPIC", "logs")
	grpcPort := getEnv("GRPC_PORT", "50051")

	writer := &kafka.Writer{
		Addr:         kafka.TCP(kafkaBroker),
		Topic:        kafkaTopic,
		Balancer:     &kafka.LeastBytes{},
		BatchSize:    100,
		BatchTimeout: 10 * time.Millisecond,
		RequiredAcks: kafka.RequireOne,
	}
	defer writer.Close()

	lis, err := net.Listen("tcp", ":"+grpcPort)
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterLogServiceServer(grpcServer, &logServer{writer: writer})
	reflection.Register(grpcServer)

	log.Printf("gRPC server listening on :%s (kafka: %s, topic: %s)", grpcPort, kafkaBroker, kafkaTopic)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
