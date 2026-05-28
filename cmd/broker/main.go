package main

import (
	"context"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/pavel-polunin/message-broker/internal/broker"
	"github.com/pavel-polunin/message-broker/internal/grpcserver"
	"github.com/pavel-polunin/message-broker/internal/httpserver"
	"github.com/pavel-polunin/message-broker/internal/storage"
	pb "github.com/pavel-polunin/message-broker/proto/gen"
)

var (
	walPath  = flag.String("wal", "broker.wal", "путь к файлу WAL")
	grpcAddr = flag.String("grpc", ":50051", "адрес gRPC-сервера")
	httpAddr = flag.String("http", ":8080", "адрес HTTP-сервера мониторинга")
)

func main() {
	flag.Parse()

	wal, err := storage.Open(*walPath)
	if err != nil {
		log.Fatalf("WAL: %v", err)
	}
	defer wal.Close()

	b, err := broker.New(wal)
	if err != nil {
		log.Fatalf("broker: %v", err)
	}

	// gRPC
	lis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Fatalf("listen gRPC: %v", err)
	}
	grpcSrv := grpc.NewServer()
	pb.RegisterMessageBrokerServiceServer(grpcSrv, grpcserver.New(b))

	go func() {
		log.Printf("gRPC listening on %s", *grpcAddr)
		if err := grpcSrv.Serve(lis); err != nil {
			log.Printf("gRPC: %v", err)
		}
	}()

	// HTTP мониторинг
	httpSrv := &http.Server{
		Addr:         *httpAddr,
		Handler:      httpserver.New(b).Handler(),
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}
	go func() {
		log.Printf("HTTP monitoring on %s", *httpAddr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("HTTP: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	log.Println("Завершение работы...")
	grpcSrv.GracefulStop()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(ctx); err != nil {
		log.Printf("HTTP shutdown: %v", err)
	}
}
