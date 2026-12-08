package beeremote

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"runtime"
	"strings"

	"github.com/thinkparq/beegfs-go/common/beegfs/beegrpc"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/ctl/pkg/config"
	"github.com/thinkparq/beegfs-go/rst/internal/mgmtdaddr"
	"github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type grpcProvider struct {
	conn   *grpc.ClientConn
	client beeremote.BeeRemoteClient
	nodeId string
}

var _ Provider = &grpcProvider{}

const (
	syncMgmtdTLSCertFile = "/etc/beegfs/.beegfs-sync-mgmtd-tls-cert"
)

// legacySyncAuthFile is where earlier versions wrote the raw auth secret Remote pushed to them.
// Remote no longer pushes it, so RemoveLegacyAuthFile deletes any copy left behind. It is a
// variable only so tests can point it at a temporary directory.
var legacySyncAuthFile = "/etc/beegfs/.beegfs-sync-auth-file"

// RemoveLegacyAuthFile runs once at Sync start, after the auth state is known. It deletes the copy
// of the auth secret earlier versions wrote, if any. A file that does not exist is not an error.
//
// inUse is the auth file Sync read its secret from, or empty when ConnAuth is off. The legacy file
// is kept when it is the same file as inUse. An operator may point auth.auth-file at it, because
// that is where the secret used to live. Deleting it would make the next start fail.
func RemoveLegacyAuthFile(inUse string) error {
	if inUse != "" {
		legacy, legacyErr := os.Stat(legacySyncAuthFile)
		used, usedErr := os.Stat(inUse)
		if legacyErr == nil && usedErr == nil && os.SameFile(legacy, used) {
			return nil
		}
	}
	if err := os.Remove(legacySyncAuthFile); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// newClientConn opens a connection to the remote cfg names, with cfg's TLS and proxy settings. It
// has no other side effects, so it can also open a short-lived connection to check a remote before
// the node switches to it.
func newClientConn(cfg Config) (*grpc.ClientConn, error) {
	var cert []byte
	var err error
	if !cfg.TlsDisable && cfg.TlsCertFile != "" {
		cert, err = os.ReadFile(cfg.TlsCertFile)
		if err != nil {
			return nil, fmt.Errorf("reading certificate file failed: %w", err)
		}
	}
	conn, err := beegrpc.NewClientConn(
		cfg.dynamic.GetAddress(),
		beegrpc.WithTLSCaCert(cert),
		beegrpc.WithTLSDisableVerification(cfg.TLSDisableVerification),
		beegrpc.WithTLSDisable(cfg.TlsDisable),
		beegrpc.WithProxy(cfg.UseProxy),
		beegrpc.WithAuthSecret(cfg.authSecret),
	)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnableToConnect, err)
	}
	return conn, nil
}

func (c *grpcProvider) init(cfg Config) error {
	conn, err := newClientConn(cfg)
	if err != nil {
		return err
	}

	c.conn = conn
	c.client = beeremote.NewBeeRemoteClient(c.conn)
	c.nodeId = cfg.nodeId

	if !cfg.dynamic.MgmtdTlsDisable && len(cfg.dynamic.MgmtdTlsCert) > 0 {
		if err := os.WriteFile(syncMgmtdTLSCertFile, cfg.dynamic.MgmtdTlsCert, 0600); err != nil {
			return fmt.Errorf("unable to update management certificate: %w", err)
		}
	}

	err = config.InitViperFromExternal(
		config.GlobalConfig{
			Mount:                       cfg.mountPath,
			MgmtdAddress:                mgmtdaddr.Resolve(cfg.dynamic.MgmtdAddress, cfg.clientFound, cfg.mountPath, cfg.log),
			AllowUnverifiedMount:        true,
			MgmtdTLSCertFile:            syncMgmtdTLSCertFile,
			MgmtdTLSDisableVerification: cfg.dynamic.MgmtdTlsDisableVerification,
			MgmtdTLSDisable:             cfg.dynamic.MgmtdTlsDisable,
			MgmtdUseProxy:               cfg.dynamic.MgmtdUseProxy,
			AuthFile:                    cfg.authFile,
			AuthDisable:                 cfg.authSecret == nil,
			RemoteAddress:               cfg.dynamic.Address,
			NumWorkers:                  runtime.GOMAXPROCS(0),
			ConnTimeoutMs:               500,
		},
	)
	if errors.Is(err, config.ErrViperAlreadyInit) {
		return fmt.Errorf("updating BeeGFS network configuration after it was initially set is not currently supported (hint: all nodes must be restarted)")
	}
	return nil
}

func (c *grpcProvider) disconnect() error {
	return c.conn.Close()
}

func (c *grpcProvider) updateWork(ctx context.Context, workResult *flex.Work) error {
	_, err := c.client.UpdateWork(ctx, beeremote.UpdateWorkRequest_builder{Work: workResult}.Build())
	if err != nil {
		if st, ok := status.FromError(err); ok {
			// TLS misconfiguration can cause a confusing error message so we handle it explicitly.
			// Note this is just a hint to the user, other error conditions may have the same
			// message so we don't adjust behavior (i.e., treat it as fatal).
			if strings.Contains(st.Message(), "error reading server preface: EOF") {
				return fmt.Errorf("%w (hint: check TLS is configured correctly on the client and server)", err)
			}
		}
		return err
	}

	return nil
}

// classifyRPCError turns a failed call to remote into the error its callers act on. Unavailable and
// DeadlineExceeded wrap ErrUnavailable, so callers retry them. Canceled wraps context.Canceled, so
// the caller can check its own ctx to tell its cancellation from a connection a failed config
// update closed. Any other error is returned as is: remote decided the call, and asking again gets
// the same answer.
func classifyRPCError(err error) error {
	st, ok := status.FromError(err)
	if ok {
		// TLS misconfiguration can cause a confusing error message so we handle it explicitly.
		// Note this is just a hint to the user, other error conditions may have the same
		// message so we don't adjust behavior (i.e., treat it as fatal).
		if strings.Contains(st.Message(), "error reading server preface: EOF") {
			err = fmt.Errorf("%w (hint: check TLS is configured correctly on the client and server)", err)
		}
	}
	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded:
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	case codes.Canceled:
		return fmt.Errorf("%w: %w", context.Canceled, err)
	case codes.Unauthenticated:
		return fmt.Errorf("%w (hint: the BeeGFS clients of Remote and this Sync node must use the same connAuthFile)", err)
	}
	return err
}

// submitJob sends jobRequest to remote. It returns the job remote answered with, and remote's
// answer as the matching rst sentinel. A refusal can come back with a job, for example the job that
// blocked the request, or the job a replayed reservation already reached.
func (c *grpcProvider) submitJob(ctx context.Context, jobRequest *beeremote.JobRequest) (*beeremote.Job, error) {
	resp, err := c.client.SubmitJob(ctx, &beeremote.SubmitJobRequest{
		Request:      jobRequest,
		OriginNodeId: c.nodeId,
	})
	if err != nil {
		return nil, classifyRPCError(err)
	}

	job := resp.GetResult().GetJob()
	switch resp.GetStatus() {
	case beeremote.SubmitJobResponse_ALREADY_COMPLETE:
		return job, rst.ErrJobAlreadyComplete
	case beeremote.SubmitJobResponse_ALREADY_OFFLOADED:
		return job, rst.ErrJobAlreadyOffloaded
	case beeremote.SubmitJobResponse_EXISTING:
		return job, rst.ErrJobAlreadyExists
	case beeremote.SubmitJobResponse_BLOCKED_BY_ACTIVE_JOB:
		return job, rst.ErrJobBlockedByActiveJob
	case beeremote.SubmitJobResponse_NOT_ALLOWED:
		return job, rst.ErrJobNotAllowed
	case beeremote.SubmitJobResponse_FAILED_PRECONDITION:
		return job, rst.ErrJobFailedPrecondition
	case beeremote.SubmitJobResponse_NOT_RESERVED:
		return job, rst.ErrJobNotReserved
	case beeremote.SubmitJobResponse_RESERVATION_MISSING:
		return job, rst.ErrReservationMissing
	}

	// A job request remote accepted always names the job that now owns it. Remote reporting no job
	// means the request is neither refused nor running, so report it rather than letting the
	// builder count it as submitted.
	if job == nil {
		return nil, fmt.Errorf("request was accepted for %s but did not return a job (this is probably a bug)", jobRequest.GetPath())
	}
	return job, nil
}
