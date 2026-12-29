package otlp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	_ "google.golang.org/grpc/encoding/gzip" // Register gzip compressor for OTLP/gRPC
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	maxGRPCMsgBytes = 64 << 20 // 64 MiB max OTLP gRPC frame

	otlpTraceExportMethod   = "/opentelemetry.proto.collector.trace.v1.TraceService/Export"
	otlpLogsExportMethod    = "/opentelemetry.proto.collector.logs.v1.LogsService/Export"
	otlpMetricsExportMethod = "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export"
)

type traceServiceServer interface {
	Export(context.Context, *tracepb.TracesData) (*emptypb.Empty, error)
}

type logsServiceServer interface {
	Export(context.Context, *logspb.LogsData) (*emptypb.Empty, error)
}

type metricsServiceServer interface {
	Export(context.Context, *metricspb.MetricsData) (*emptypb.Empty, error)
}

type traceGRPCServer struct {
	rec *Receiver
}

func (s *traceGRPCServer) Export(ctx context.Context, req *tracepb.TracesData) (*emptypb.Empty, error) {
	_, httpCode, err := s.rec.ingestTraces(ctx, req)
	if err != nil {
		return nil, toGRPCError(httpCode, err)
	}
	return &emptypb.Empty{}, nil
}

type logsGRPCServer struct {
	rec *Receiver
}

func (s *logsGRPCServer) Export(ctx context.Context, req *logspb.LogsData) (*emptypb.Empty, error) {
	_, httpCode, err := s.rec.ingestLogs(ctx, req)
	if err != nil {
		return nil, toGRPCError(httpCode, err)
	}
	return &emptypb.Empty{}, nil
}

type metricsGRPCServer struct {
	rec *Receiver
}

func (s *metricsGRPCServer) Export(ctx context.Context, req *metricspb.MetricsData) (*emptypb.Empty, error) {
	_, httpCode, err := s.rec.ingestMetrics(ctx, req)
	if err != nil {
		return nil, toGRPCError(httpCode, err)
	}
	return &emptypb.Empty{}, nil
}

var traceServiceDesc = grpc.ServiceDesc{
	ServiceName: "opentelemetry.proto.collector.trace.v1.TraceService",
	HandlerType: (*traceServiceServer)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Export",
		Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			in := new(tracepb.TracesData)
			if err := dec(in); err != nil {
				return nil, err
			}
			if interceptor == nil {
				return srv.(traceServiceServer).Export(ctx, in)
			}
			info := &grpc.UnaryServerInfo{Server: srv, FullMethod: otlpTraceExportMethod}
			handler := func(ctx context.Context, req any) (any, error) {
				return srv.(traceServiceServer).Export(ctx, req.(*tracepb.TracesData))
			}
			return interceptor(ctx, in, info, handler)
		},
	}},
	Streams:  []grpc.StreamDesc{},
	Metadata: "opentelemetry/proto/collector/trace/v1/trace_service.proto",
}

var logsServiceDesc = grpc.ServiceDesc{
	ServiceName: "opentelemetry.proto.collector.logs.v1.LogsService",
	HandlerType: (*logsServiceServer)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Export",
		Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			in := new(logspb.LogsData)
			if err := dec(in); err != nil {
				return nil, err
			}
			if interceptor == nil {
				return srv.(logsServiceServer).Export(ctx, in)
			}
			info := &grpc.UnaryServerInfo{Server: srv, FullMethod: otlpLogsExportMethod}
			handler := func(ctx context.Context, req any) (any, error) {
				return srv.(logsServiceServer).Export(ctx, req.(*logspb.LogsData))
			}
			return interceptor(ctx, in, info, handler)
		},
	}},
	Streams:  []grpc.StreamDesc{},
	Metadata: "opentelemetry/proto/collector/logs/v1/logs_service.proto",
}

var metricsServiceDesc = grpc.ServiceDesc{
	ServiceName: "opentelemetry.proto.collector.metrics.v1.MetricsService",
	HandlerType: (*metricsServiceServer)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Export",
		Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			in := new(metricspb.MetricsData)
			if err := dec(in); err != nil {
				return nil, err
			}
			if interceptor == nil {
				return srv.(metricsServiceServer).Export(ctx, in)
			}
			info := &grpc.UnaryServerInfo{Server: srv, FullMethod: otlpMetricsExportMethod}
			handler := func(ctx context.Context, req any) (any, error) {
				return srv.(metricsServiceServer).Export(ctx, req.(*metricspb.MetricsData))
			}
			return interceptor(ctx, in, info, handler)
		},
	}},
	Streams:  []grpc.StreamDesc{},
	Metadata: "opentelemetry/proto/collector/metrics/v1/metrics_service.proto",
}

func toGRPCError(httpCode int, err error) error {
	if httpCode == http.StatusBadRequest {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	return status.Error(codes.Internal, err.Error())
}

// HTTPHandler builds a dedicated OTLP/HTTP handler serving /v1/traces, /v1/logs, and /v1/metrics.
func (rec *Receiver) HTTPHandler() http.Handler {
	mux := http.NewServeMux()
	wrapCORS := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Content-Encoding, Authorization")
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			if r.Method != http.MethodPost {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			h(w, r)
		}
	}

	mux.HandleFunc("/v1/traces", wrapCORS(rec.HandleTracesHTTP))
	mux.HandleFunc("/v1/logs", wrapCORS(rec.HandleLogsHTTP))
	mux.HandleFunc("/v1/metrics", wrapCORS(rec.HandleMetricsHTTP))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok","protocol":"otlp"}`))
	})
	return mux
}

// ServerGroup manages standalone OTLP/gRPC (:4317) and OTLP/HTTP (:4318) listeners.
type ServerGroup struct {
	grpcAddr string
	httpAddr string
	grpcSrv  *grpc.Server
	httpSrv  *http.Server
	grpcLis  net.Listener
	httpLis  net.Listener

	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
	stopWatch chan struct{}
}

// GRPCAddr returns the bound TCP address (e.g. "127.0.0.1:4317" or resolved ":0" ephemeral port).
func (sg *ServerGroup) GRPCAddr() string {
	return sg.grpcAddr
}

// HTTPAddr returns the bound TCP address (e.g. "127.0.0.1:4318" or resolved ":0" ephemeral port).
func (sg *ServerGroup) HTTPAddr() string {
	return sg.httpAddr
}

// StartListeners binds and serves OTLP/gRPC (grpcAddr, e.g. ":4317") and/or OTLP/HTTP (httpAddr, e.g. ":4318").
func (rec *Receiver) StartListeners(ctx context.Context, grpcAddr, httpAddr string) (*ServerGroup, error) {
	if grpcAddr == "" && httpAddr == "" {
		return nil, fmt.Errorf("at least one of grpcAddr or httpAddr must be specified")
	}

	sg := &ServerGroup{
		stopWatch: make(chan struct{}),
	}

	if grpcAddr != "" {
		lis, err := net.Listen("tcp", grpcAddr)
		if err != nil {
			return nil, fmt.Errorf("listen OTLP/gRPC %s: %w", grpcAddr, err)
		}
		sg.grpcLis = lis
		sg.grpcAddr = lis.Addr().String()
		sg.grpcSrv = grpc.NewServer(
			grpc.MaxRecvMsgSize(maxGRPCMsgBytes),
			grpc.MaxSendMsgSize(maxGRPCMsgBytes),
		)
		sg.grpcSrv.RegisterService(&traceServiceDesc, &traceGRPCServer{rec: rec})
		sg.grpcSrv.RegisterService(&logsServiceDesc, &logsGRPCServer{rec: rec})
		sg.grpcSrv.RegisterService(&metricsServiceDesc, &metricsGRPCServer{rec: rec})
	}

	if httpAddr != "" {
		lis, err := net.Listen("tcp", httpAddr)
		if err != nil {
			if sg.grpcLis != nil {
				_ = sg.grpcLis.Close()
			}
			return nil, fmt.Errorf("listen OTLP/HTTP %s: %w", httpAddr, err)
		}
		sg.httpLis = lis
		sg.httpAddr = lis.Addr().String()
		sg.httpSrv = &http.Server{
			Handler:           rec.HTTPHandler(),
			ReadHeaderTimeout: 10 * time.Second,
		}
	}

	if sg.grpcSrv != nil {
		sg.wg.Add(1)
		go func() {
			defer sg.wg.Done()
			_ = sg.grpcSrv.Serve(sg.grpcLis)
		}()
	}

	if sg.httpSrv != nil {
		sg.wg.Add(1)
		go func() {
			defer sg.wg.Done()
			err := sg.httpSrv.Serve(sg.httpLis)
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				return
			}
		}()
	}

	if ctx != nil {
		go func() {
			select {
			case <-ctx.Done():
				shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				_ = sg.Close(shutCtx)
			case <-sg.stopWatch:
			}
		}()
	}

	return sg, nil
}

// Close gracefully drains and stops both OTLP/HTTP and OTLP/gRPC servers.
func (sg *ServerGroup) Close(ctx context.Context) error {
	if sg == nil {
		return nil
	}
	sg.closeOnce.Do(func() {
		close(sg.stopWatch)
		if ctx == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
		}

		var errs []error
		if sg.httpSrv != nil {
			if err := sg.httpSrv.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errs = append(errs, err)
			}
		}

		if sg.grpcSrv != nil {
			stopped := make(chan struct{})
			go func() {
				sg.grpcSrv.GracefulStop()
				close(stopped)
			}()
			select {
			case <-stopped:
			case <-ctx.Done():
				sg.grpcSrv.Stop()
				<-stopped
			}
		}

		sg.wg.Wait()
		sg.closeErr = errors.Join(errs...)
	})
	return sg.closeErr
}
