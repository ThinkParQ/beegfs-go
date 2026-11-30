package server

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"path"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thinkparq/beegfs-go/common/beegfs/beegrpc"
	"github.com/thinkparq/beegfs-go/common/logger"
	"github.com/thinkparq/beegfs-go/common/registry"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/rst/sync/internal/beeremote"
	"github.com/thinkparq/beegfs-go/rst/sync/internal/workmgr"
	"github.com/thinkparq/protobuf/go/flex"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type Config struct {
	Address     string `mapstructure:"address"`
	TlsCertFile string `mapstructure:"tls-cert-file"`
	TlsKeyFile  string `mapstructure:"tls-key-file"`
	TlsDisable  bool   `mapstructure:"tls-disable"`
}

var _ flex.WorkerNodeServer = &WorkerNodeServer{}

type WorkerNodeServer struct {
	flex.UnimplementedWorkerNodeServer
	log *logger.Logger
	wg  *sync.WaitGroup
	Config
	grpcServer *grpc.Server
	workMgr    *workmgr.Manager
	registry   *registry.ComponentRegistry
	startTime  time.Time
	// Set by Drain() and never cleared. While set the server keeps serving so in-flight work can
	// finish and Remote can still update or cancel it, but refuses to create any new work.
	draining atomic.Bool
}

// New() creates a new WorkerNodeServer that can be used with ListenAndServe(). When authSecret is
// not nil every call to the server must carry it. Rejected calls are logged, at most once a minute.
func New(log *logger.Logger, config Config, workMgr *workmgr.Manager, buildInfo *flex.BuildInfo, features map[string]*flex.Feature, authSecret []byte) (*WorkerNodeServer, error) {

	log = log.With(zap.String("component", path.Base(reflect.TypeFor[WorkerNodeServer]().PkgPath())))

	s := WorkerNodeServer{
		log:       log,
		wg:        new(sync.WaitGroup),
		Config:    config,
		workMgr:   workMgr,
		registry:  registry.NewComponentRegistry(buildInfo, features),
		startTime: time.Now(),
	}

	var grpcServerOpts []grpc.ServerOption
	if !s.TlsDisable && s.TlsCertFile != "" && s.TlsKeyFile != "" {
		creds, err := credentials.NewServerTLSFromFile(s.TlsCertFile, s.TlsKeyFile)
		if err != nil {
			return nil, err
		}
		grpcServerOpts = append(grpcServerOpts, grpc.Creds(creds))
	} else {
		s.log.Warn("not using TLS because it was explicitly disabled or a certificate and/or key were not specified")
	}
	grpcServerOpts = append(grpcServerOpts, beegrpc.AuthServerOptions(authSecret, s.log.Logger)...)
	s.grpcServer = grpc.NewServer(grpcServerOpts...)
	flex.RegisterWorkerNodeServer(s.grpcServer, &s)

	return &s, nil
}

// ListenAndServe should be called against a WorkerNodeServer initialized with New(). It spawns a
// new goroutine to handle serving requests until an an error occurs or Stop() is called against the
// WorkerNodeServer. It accepts an errChan where any errors will be returned if the gRPC server
// terminates early unexpectedly.
func (s *WorkerNodeServer) ListenAndServe(errChan chan<- error) {
	go func() {
		s.log.Info("listening on local network address", zap.Any("address", s.Address))
		lis, err := net.Listen("tcp", s.Address)
		if err != nil {
			errChan <- fmt.Errorf("worker node server: error listening on the specified address %s: %w", s.Address, err)
			return
		}
		s.log.Info("serving gRPC requests")
		err = s.grpcServer.Serve(lis)
		if err != nil {
			errChan <- fmt.Errorf("worker node server: error serving gRPC requests: %w", err)
		}
	}()
}

// Drain reports this node as draining and returns immediately. The server keeps listening, so Remote
// can still update or cancel the work already assigned here, and learns the node is draining from its
// responses instead of discovering it by failing to connect.
//
// Draining demotes this node rather than closing it: Remote stops treating it as somewhere work can
// run now and only falls back to it once every online node in its pool has declined a request. A
// request accepted then cannot run before the restart, but it is journaled and replayed afterwards,
// which beats failing a job that has nowhere else to go. Requests are refused outright only once the
// work manager stops accepting them, see Manager.admitRPC.
//
// Drain should be called before stopping the work manager. It does not wait for the work already
// underway to finish; that is the caller's responsibility, as is calling Stop() once it has. Draining
// is permanent for the lifetime of the server, so Drain is idempotent and calling it more than once
// is a no-op.
func (s *WorkerNodeServer) Drain() {
	if !s.draining.CompareAndSwap(false, true) {
		return
	}
	s.log.Info("draining: finishing the work already assigned to this node, and accepting new requests only when Remote has nowhere else to place them")
}

// Stop should be called to gracefully terminate the server. It will stop the
// server then wait for outstanding RPCs to complete before returning.
func (s *WorkerNodeServer) Stop() {
	s.log.Info("attempting to stop gRPC server")
	s.grpcServer.GracefulStop()
	s.wg.Wait()
}

func (s *WorkerNodeServer) UpdateConfig(ctx context.Context, request *flex.UpdateConfigRequest) (*flex.UpdateConfigResponse, error) {
	s.log.Info("attempting to apply new configuration")
	err := s.workMgr.UpdateConfig(ctx, request.GetRsts(), request.GetBeeRemote(), request.GetNodeId(), request.GetStateRoot())
	if errors.Is(err, beeremote.ErrUnavailable) {
		// The node could not reach remote to check its features. Remote connects to its sync nodes
		// before its own server listens, so this is expected while it starts. Answering with
		// Unavailable makes remote retry the connection instead of treating it as unrecoverable.
		s.log.Warn("unable to reach remote to check its features, waiting for remote to retry", zap.Error(err))
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	if err != nil {
		s.log.Error("error applying new configuration", zap.Error(err))
		return flex.UpdateConfigResponse_builder{
			Result:  flex.UpdateConfigResponse_FAILURE,
			Message: err.Error(),
		}.Build(), nil
	}
	// A target this node cannot set up does not refuse the configuration. The node runs the rest,
	// and answers PARTIAL with the targets it could not set up.
	if unbuilt := s.workMgr.UnbuiltRSTs(); len(unbuilt) > 0 {
		failed := make([]string, 0, len(unbuilt))
		for _, id := range slices.Sorted(maps.Keys(unbuilt)) {
			failed = append(failed, fmt.Sprintf("remote target %d cannot be set up on this node: %s", id, unbuilt[id]))
			s.log.Error("unable to set up a remote storage target on this node, its work fails until it can be set up", zap.Uint32("rstID", id), zap.Error(unbuilt[id]))
		}
		return &flex.UpdateConfigResponse{
			Result:  flex.UpdateConfigResponse_PARTIAL,
			Message: strings.Join(failed, "; "),
		}, nil
	}
	s.log.Info("successfully applied new configuration")
	return flex.UpdateConfigResponse_builder{
		Result:  flex.UpdateConfigResponse_SUCCESS,
		Message: "successfully applied updated configuration",
	}.Build(), nil

}

// verifyReplyMargin is how much of the caller's deadline the node keeps for its answer. Without it,
// a store that never answers would use up the whole deadline, and Remote would see only that
// the RPC timed out, not why.
const verifyReplyMargin = time.Second

// VerifyBackend checks that this node reaches the store of the backend in the request, and that the
// store accepts its credentials (see rst.VerifyBackend). It reads and changes no state of the node,
// so it also runs while the node is paused after rejecting a configuration. A failed check is an
// answer, not an RPC error, so Remote can tell it from a node it could not reach.
func (s *WorkerNodeServer) VerifyBackend(ctx context.Context, request *flex.VerifyBackendRequest) (*flex.VerifyBackendResponse, error) {
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) > 2*verifyReplyMargin {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-verifyReplyMargin))
		defer cancel()
	}
	note, err := rst.VerifyBackend(ctx, request.GetBackend())
	if err != nil {
		s.log.Warn("unable to verify a remote storage backend", zap.String("backend", request.GetBackend().GetName()), zap.Error(err))
		return &flex.VerifyBackendResponse{Ok: false, Message: err.Error()}, nil
	}
	return &flex.VerifyBackendResponse{Ok: true, Message: note}, nil
}

func (s *WorkerNodeServer) BulkUpdateWork(ctx context.Context, request *flex.BulkUpdateWorkRequest) (*flex.BulkUpdateWorkResponse, error) {
	s.log.Debug("attempting to update existing work requests", zap.Any("request", request))
	// TODO: https://github.com/ThinkParQ/bee-remote/issues/56
	// Allow bulk updates to work requests.
	if request.GetNewState() != flex.BulkUpdateWorkRequest_UNCHANGED {
		return flex.BulkUpdateWorkResponse_builder{
			Success: false,
			Message: "unable to update work requests, new state is unknown: %s" + request.GetNewState().String(),
		}.Build(), nil
	}
	return flex.BulkUpdateWorkResponse_builder{
		Success: true,
		Message: "",
	}.Build(), nil
}

func (s *WorkerNodeServer) SubmitWork(ctx context.Context, request *flex.SubmitWorkRequest) (*flex.SubmitWorkResponse, error) {
	s.log.Debug("received work request", zap.Any("request", request))
	// Draining alone is no longer a rejection: Remote offers a draining node work only after every
	// online node has declined, and journaling it here so it runs after the restart beats failing
	// the job outright. Once the manager starts shutting down there is no longer a journal to record
	// it in, so reject then. The work manager returns ErrStopping before it touches its stores, so
	// the rejection is unambiguous: nothing was created here, and Remote is free to assign the
	// request elsewhere.
	work, err := s.workMgr.SubmitWorkRequest(request.GetRequest())
	if errors.Is(err, workmgr.ErrStopping) {
		s.log.Debug("rejecting work request because this node is shutting down", zap.Any("request", request))
		return flex.SubmitWorkResponse_builder{Status: flex.SubmitWorkResponse_DRAINING}.Build(), nil
	}
	if err != nil {
		return nil, err
	}
	return flex.SubmitWorkResponse_builder{Work: work, Status: flex.SubmitWorkResponse_ACCEPTED}.Build(), nil
}

func (s *WorkerNodeServer) UpdateWork(ctx context.Context, request *flex.UpdateWorkRequest) (*flex.UpdateWorkResponse, error) {
	s.log.Debug("attempting to update existing work request", zap.Any("request", request))
	work, err := s.workMgr.UpdateWork(request)
	if err != nil {
		if work != nil {
			// The manager returned a work result alongside the error (e.g., work is COMPLETED and
			// cannot be cancelled). Return the result without a gRPC error so the caller (Remote)
			// can see the actual work state instead of only seeing a generic gRPC error.
			s.log.Debug("returning work result despite error from work manager",
				zap.Error(err),
				zap.String("state", work.GetStatus().GetState().String()))
			return flex.UpdateWorkResponse_builder{Work: work}.Build(), nil
		}
		return nil, err
	}
	return flex.UpdateWorkResponse_builder{Work: work}.Build(), nil
}

func (s *WorkerNodeServer) Heartbeat(ctx context.Context, request *flex.HeartbeatRequest) (*flex.HeartbeatResponse, error) {
	s.log.Debug("processing heartbeat request", zap.Any("request", request))

	// Draining takes precedence over readiness. The work manager is still ready to service the work
	// it already holds, but reporting READY would invite Remote to send more.
	draining := s.draining.Load()
	ready := s.workMgr.IsReady()
	state := flex.HeartbeatResponse_NOT_READY
	if draining {
		state = flex.HeartbeatResponse_DRAINING
	} else if ready {
		state = flex.HeartbeatResponse_READY
	}

	// IsReady is deprecated in favor of State but is still populated for Remote nodes predating it.
	// Those nodes have no way to represent draining, so it is reported as not ready: they will place
	// this node offline and stop assigning it work, which is the safe approximation.
	return flex.HeartbeatResponse_builder{
		//lint:ignore SA1019 still populated for Remote nodes predating State, see above.
		IsReady:    ready && !draining,
		State:      state,
		NumWorkers: uint32(s.workMgr.NumWorkers()),
	}.Build(), nil
}

func (s *WorkerNodeServer) GetCapabilities(ctx context.Context, request *flex.GetCapabilitiesRequest) (*flex.GetCapabilitiesResponse, error) {
	return &flex.GetCapabilitiesResponse{
		BuildInfo:      s.registry.GetBuildInfo(),
		Features:       s.registry.GetCapabilities(),
		StartTimestamp: timestamppb.New(s.startTime),
	}, nil
}
