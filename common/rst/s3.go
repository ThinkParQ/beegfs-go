package rst

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsConfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	doublestar "github.com/bmatcuk/doublestar/v4"
	"github.com/thinkparq/beegfs-go/common/beegfs"
	"github.com/thinkparq/beegfs-go/common/filesystem"
	"github.com/thinkparq/beegfs-go/ctl/pkg/ctl/entry"

	"github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// s3ApiClient is the low-level s3 transport layer used by S3Client. Provider specific wrappers can
// customize SDK calls here without reimplementing the higher-level RST behavior.
type s3ApiClient interface {
	ListObjectsV2(ctx context.Context, params *s3.ListObjectsV2Input, optFns ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
	ListObjectsV2Pages(ctx context.Context, params *s3.ListObjectsV2Input, pageFn func(*s3.ListObjectsV2Output) (bool, error)) error
	RestoreObject(ctx context.Context, params *s3.RestoreObjectInput, optFns ...func(*s3.Options)) (*s3.RestoreObjectOutput, error)
	HeadObject(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	CreateMultipartUpload(ctx context.Context, params *s3.CreateMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error)
	AbortMultipartUpload(ctx context.Context, params *s3.AbortMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error)
	CompleteMultipartUpload(ctx context.Context, params *s3.CompleteMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error)
	PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	UploadPart(ctx context.Context, params *s3.UploadPartInput, optFns ...func(*s3.Options)) (*s3.UploadPartOutput, error)
	GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	DeleteObject(ctx context.Context, params *s3.DeleteObjectInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
}

// defaultS3ApiClient is the default s3ApiClient backed by the AWS SDK's s3 client.
type defaultS3ApiClient struct {
	client *s3.Client
}

var _ s3ApiClient = &defaultS3ApiClient{}

func (d *defaultS3ApiClient) ListObjectsV2(ctx context.Context, params *s3.ListObjectsV2Input, optFns ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	return d.client.ListObjectsV2(ctx, params, optFns...)
}

func (d *defaultS3ApiClient) ListObjectsV2Pages(ctx context.Context, params *s3.ListObjectsV2Input, pageFn func(*s3.ListObjectsV2Output) (bool, error)) error {
	paginator := s3.NewListObjectsV2Paginator(d.client, params)
	for paginator.HasMorePages() {
		output, err := paginator.NextPage(ctx)
		if err != nil {
			return err
		}
		cont, err := pageFn(output)
		if err != nil {
			return err
		}
		if !cont {
			return nil
		}
	}
	return nil
}

func (d *defaultS3ApiClient) RestoreObject(ctx context.Context, params *s3.RestoreObjectInput, optFns ...func(*s3.Options)) (*s3.RestoreObjectOutput, error) {
	return d.client.RestoreObject(ctx, params, optFns...)
}

func (d *defaultS3ApiClient) HeadObject(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	return d.client.HeadObject(ctx, params, optFns...)
}

func (d *defaultS3ApiClient) CreateMultipartUpload(ctx context.Context, params *s3.CreateMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
	return d.client.CreateMultipartUpload(ctx, params, optFns...)
}

func (d *defaultS3ApiClient) AbortMultipartUpload(ctx context.Context, params *s3.AbortMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	return d.client.AbortMultipartUpload(ctx, params, optFns...)
}

func (d *defaultS3ApiClient) CompleteMultipartUpload(ctx context.Context, params *s3.CompleteMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	return d.client.CompleteMultipartUpload(ctx, params, optFns...)
}

func (d *defaultS3ApiClient) PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	return d.client.PutObject(ctx, params, optFns...)
}

func (d *defaultS3ApiClient) UploadPart(ctx context.Context, params *s3.UploadPartInput, optFns ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
	return d.client.UploadPart(ctx, params, optFns...)
}

func (d *defaultS3ApiClient) GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	return d.client.GetObject(ctx, params, optFns...)
}

func (d *defaultS3ApiClient) DeleteObject(ctx context.Context, params *s3.DeleteObjectInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	return d.client.DeleteObject(ctx, params, optFns...)
}

type S3StorageClass struct {
	retrievalTier types.Tier
	archival      bool
	retentionDays int32         // defines how long the retrieved object will be available in days.
	checkTime     time.Duration // defines retry time after initiating the restore.
	recheckTime   time.Duration // defines retry time when restore was previously initiated.
	autoRestore   bool          // defines whether archived objects should be permitted to be restored.
}

// S3Client implements the shared Provider behavior for s3 compatible backends and uses s3ApiClient
// to perform the low-level s3 operations.
type S3Client struct {
	config *flex.RemoteStorageTarget
	// s3Config holds provider-specific S3 options used by this client. This allows providers such
	// as xtreemstore to reuse the S3 implementation while keeping their own top-level RST type.
	s3Config                       *flex.RemoteStorageTarget_S3
	apiClient                      s3ApiClient
	mountPoint                     filesystem.Provider
	storageClasses                 map[types.StorageClass]S3StorageClass
	isListStartAfterKeySupported   *bool
	isListStartAfterKeySupportedMu sync.Mutex
	// isContentLocked reports whether the file at a path holds the content lock. It is
	// IsContentLocked outside tests.
	isContentLocked isContentLockedFn
}

var _ Provider = &S3Client{}

// newS3 builds the provider of an S3 target.
func newS3(ctx context.Context, rstConfig *flex.RemoteStorageTarget, mountPoint filesystem.Provider) (Provider, error) {
	if !rstConfig.HasS3() {
		return nil, ErrConfigRSTTypeIsUnknown
	}

	s3Client, err := newS3WithOptions(ctx, rstConfig, rstConfig.GetS3(), mountPoint)
	if err != nil {
		return nil, err
	}

	return s3Client, nil
}

type s3ProviderOption func(*s3ProviderBuildCfg)
type s3ProviderBuildCfg struct {
	apiClient       func(base s3ApiClient) s3ApiClient
	s3Options       []func(*s3.Options)
	isContentLocked isContentLockedFn
}

func defaultS3ProviderBuildCfg() s3ProviderBuildCfg {
	return s3ProviderBuildCfg{
		apiClient:       func(base s3ApiClient) s3ApiClient { return base },
		isContentLocked: IsContentLocked,
	}
}

// withContentLockCheck replaces the check the client uses to learn whether a file holds the
// content lock. Tests use it, because the default check needs a BeeGFS mount.
func withContentLockCheck(fn isContentLockedFn) s3ProviderOption {
	return func(cfg *s3ProviderBuildCfg) {
		if fn != nil {
			cfg.isContentLocked = fn
		}
	}
}

func withS3ApiClient(fn func(s3ApiClient) s3ApiClient) s3ProviderOption {
	return func(cfg *s3ProviderBuildCfg) {
		if fn != nil {
			cfg.apiClient = fn
		}
	}
}

const s3ClientMinMaxIdleConns = 200

// s3ClientMaxIdleConnsPerHost overrides the AWS SDK's default MaxIdleConnsPerHost. Every S3 client
// shares one connection pool (see sharedS3HTTPClient), so this caps the idle connections kept to
// one endpoint across all RSTs that use it. The concurrency that fills the pool comes from the
// request build controller and the workers, which are per process, not per RST. So the cap scales
// with GOMAXPROCS, using the multiplier the request build controller uses for its own concurrency,
// instead of being a second, unrelated constant. It caps only idle connections: a burst may open
// more, and the extra ones are closed when they become idle.
func s3ClientMaxIdleConnsPerHost() int {
	return max(s3ClientMinMaxIdleConns, 2*int(requestBuildControllerWorkerMultiplier)*runtime.GOMAXPROCS(0))
}

// sharedS3HTTPClient returns the one HTTP client every S3 client uses, so all RSTs share one
// connection pool. Without it, every provider has a pool of its own. A change to an RST builds a
// new provider, so it would drop that RST's warm connections. A change to a backend would drop them
// for every RST that names it.
//
// Sharing is safe for every RST, whatever endpoint or credentials it has:
//   - http.Transport keys idle connections by scheme, host, port and proxy. RSTs on different
//     endpoints never share a connection.
//   - Credentials are not tied to a connection. The SDK signs each request (SigV4).
//   - Nothing an RST configures changes the transport. Only the environment does (see below).
//
// Two facts about the AWS SDK shape how the client is built and handed over:
//   - The SDK derives transport settings from the environment, not from the RST. AWS_CA_BUNDLE adds
//     root CAs in config.LoadDefaultConfig. AWS_DEFAULTS_MODE sets connect and TLS handshake
//     timeouts in s3.New (resolveHTTPClient). So the shared client is built once through those same
//     two steps, and gets what each RST's client would have got.
//   - When AWS_DEFAULTS_MODE names a mode other than the default "legacy", s3.New copies an
//     *awshttp.BuildableClient it is given, because the defaults-mode step calls its With* methods.
//     Each copy builds its own transport, so passing the shared client through aws.Config would
//     share nothing in those modes. s3.New runs the caller's option functions after that step, so
//     newS3AWSClient assigns the shared client in one, where nothing copies it.
//
// The environment is read on first use, and a client built from it is kept, so a later change to
// the environment needs a restart. A failed build is not kept: the next call tries again. A build
// fails on a broken environment, such as an AWS_CA_BUNDLE that cannot be read. Without the retry,
// every S3 provider on the host would stay unbuildable until a restart, even after the file is
// restored (see ClientStore.UpdateConfig, which builds unbuilt providers again). One mode differs
// from what each RST's client would have got. With AWS_DEFAULTS_MODE=auto, the SDK compares the
// client's region with the region the host runs in. A match gives the "in-region" timeouts (1.1 s).
// The shared client is built without a region, so it falls back to "standard" (3.1 s) for all RSTs.
func sharedS3HTTPClient() (s3.HTTPClient, error) {
	sharedS3HTTPClientMu.Lock()
	defer sharedS3HTTPClientMu.Unlock()
	if sharedS3HTTPClientBuilt != nil {
		return sharedS3HTTPClientBuilt, nil
	}
	client, err := buildSharedS3HTTPClient()
	if err != nil {
		return nil, err
	}
	sharedS3HTTPClientBuilt = client
	return client, nil
}

var (
	// sharedS3HTTPClientMu guards sharedS3HTTPClientBuilt.
	sharedS3HTTPClientMu sync.Mutex
	// sharedS3HTTPClientBuilt is the client sharedS3HTTPClient returns once a build succeeded.
	sharedS3HTTPClientBuilt s3.HTTPClient
)

// buildSharedS3HTTPClient builds the client sharedS3HTTPClient keeps. See sharedS3HTTPClient.
func buildSharedS3HTTPClient() (s3.HTTPClient, error) {
	maxIdleConnsPerHost := s3ClientMaxIdleConnsPerHost()
	buildable := awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
		// No limit across endpoints. A site with many endpoints keeps the warm connections of each.
		tr.MaxIdleConns = 0
		tr.MaxIdleConnsPerHost = maxIdleConnsPerHost
	})
	awsCfg, err := awsConfig.LoadDefaultConfig(context.Background(), awsConfig.WithHTTPClient(buildable))
	if err != nil {
		return nil, fmt.Errorf("unable to load the AWS SDK configuration for the shared HTTP client: %w", err)
	}
	return s3.NewFromConfig(awsCfg).Options().HTTPClient, nil
}

// newS3AWSClient builds the AWS SDK client for s3Config: its endpoint, region and static keys, on
// the shared HTTP client (see sharedS3HTTPClient). A provider, a backend verify and bucket
// management all build their client here, so a verify tests the same connection a provider would
// use. s3Config may have no bucket, as a backend has none. options run last, after the client's
// own settings.
//
// It refuses to build a client without a region. The SDK needs one to sign requests. Given an
// empty one, the SDK reads AWS_REGION or the shared config file of the host instead. Remote and
// each sync node could then sign with a different region. Region is a required setting, so only a
// configuration that fails its checks lacks one, and the refusal makes that target unavailable.
func newS3AWSClient(ctx context.Context, s3Config *flex.RemoteStorageTarget_S3, options ...func(*s3.Options)) (*s3.Client, error) {
	region := s3Config.GetRegion()
	if region == "" {
		return nil, errors.New("the S3 configuration sets no region (hint: set --region; a store that ignores regions accepts any valid name, such as us-east-1)")
	}
	httpClient, err := sharedS3HTTPClient()
	if err != nil {
		return nil, err
	}

	awsCfg, err := awsConfig.LoadDefaultConfig(
		ctx,
		awsConfig.WithBaseEndpoint(s3Config.GetEndpointUrl()),
		awsConfig.WithRegion(region),
		awsConfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(
				s3Config.GetAccessKey(),
				s3Config.GetSecretKey(),
				"", // session token
			),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("unable to load config for RST client: %w", err)
	}

	// AWS recommends virtual-hosted style (bucketName.s3.amazonaws.com); path-style (/bucketName/)
	// was deprecated for new regions in 2020. So, check whether the provided endpoint url starts
	// with the bucket as part of the hostname. Otherwise, use the path-style. With no bucket, as
	// for a backend, this always picks path-style.
	// https://docs.aws.amazon.com/AmazonS3/latest/userguide/VirtualHosting.html
	endpointUrl, err := url.Parse(s3Config.GetEndpointUrl())
	if err != nil {
		return nil, fmt.Errorf("unable to parse s3 end-point: %w", err)
	}
	bucket := s3Config.GetBucket()
	usePathStyle := !s3VirtualHosted(endpointUrl.Hostname(), bucket)
	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		// Assigned here, after s3.New resolved its own client, so the SDK does not copy it. See
		// sharedS3HTTPClient.
		o.HTTPClient = httpClient
		o.UsePathStyle = usePathStyle
		for _, optFn := range options {
			optFn(o)
		}
	}), nil
}

// s3VirtualHosted reports whether newS3AWSClient addresses bucket in virtual-hosted style on host.
// That is the case when the host starts with the bucket as its own label, as in
// archive.s3.example.com for bucket archive. With no bucket it is never the case. Host names ignore
// case, so Archive.S3.example.com matches too. S3 bucket names are lowercase.
func s3VirtualHosted(host string, bucket string) bool {
	return bucket != "" && strings.HasPrefix(strings.ToLower(host), bucket+".")
}

// newS3WithOptions constructs an S3Client. withS3ApiClient is applied before the client is
// created, so shared wrapper state can rely on apiClient already being populated. It returns the
// concrete *S3Client (rather than a Provider) so providers that extend the s3 implementation, such
// as xtreemstore, can reach shared s3 state like the configured storage classes.
func newS3WithOptions(ctx context.Context, rstConfig *flex.RemoteStorageTarget, s3Config *flex.RemoteStorageTarget_S3, mountPoint filesystem.Provider, opts ...s3ProviderOption) (*S3Client, error) {
	if s3Config == nil {
		return nil, fmt.Errorf("s3 configuration must be specified")
	}

	buildCfg := defaultS3ProviderBuildCfg()
	for _, opt := range opts {
		if opt != nil {
			opt(&buildCfg)
		}
	}

	awsClient, err := newS3AWSClient(ctx, s3Config, buildCfg.s3Options...)
	if err != nil {
		return nil, err
	}

	apiClient := buildCfg.apiClient(&defaultS3ApiClient{client: awsClient})
	if apiClient == nil {
		return nil, fmt.Errorf("s3 api client wrapper returned nil")
	}
	s3Client := &S3Client{
		config:                         rstConfig,
		s3Config:                       s3Config,
		apiClient:                      apiClient,
		mountPoint:                     mountPoint,
		storageClasses:                 make(map[types.StorageClass]S3StorageClass),
		isListStartAfterKeySupportedMu: sync.Mutex{},
		isContentLocked:                buildCfg.isContentLocked,
	}

	for _, class := range s3Config.StorageClass {
		parsed, err := parseS3StorageClass(class)
		if err != nil {
			return nil, err
		}
		s3Client.storageClasses[types.StorageClass(class.GetName())] = parsed
	}

	return s3Client, nil
}

// parseS3StorageClass checks one storage class entry on its own and returns it parsed. The provider
// calls it for every class it is built with. s3StorageClasses.ValidateEntries calls it for a
// backend's classes (see KeyedList.ValidateEntries). Rules:
//   - The class needs a name, and must be archival.
//   - retention-days 0 means 1 day. A negative value is refused.
//   - check-time and recheck-time are required, and must be at least one second.
//
// Errors name each field the way the CLI and its output do, such as check-time, because admins
// configure targets through the CLI. The TOML file, read once on the first start, spells them in
// camelCase.
func parseS3StorageClass(class *flex.RemoteStorageTarget_S3_StorageClass) (S3StorageClass, error) {
	name := types.StorageClass(class.GetName())
	if name == "" {
		return S3StorageClass{}, fmt.Errorf("storage class must specify a valid storage class name")
	}

	archive := class.GetArchival()
	if archive == nil {
		return S3StorageClass{}, fmt.Errorf("storage class, %s, is not archival. Currently all storage class definitions must be archival", name)
	}

	retentionDays := archive.GetRetentionDays()
	if retentionDays == 0 {
		retentionDays = 1
	} else if retentionDays < 1 {
		return S3StorageClass{}, fmt.Errorf("storage class, %s, has invalid retention-days: %d", name, retentionDays)
	}
	checkTime, err := parseArchivalDelay(name, "check-time", archive.GetCheckTime())
	if err != nil {
		return S3StorageClass{}, err
	}
	recheckTime, err := parseArchivalDelay(name, "recheck-time", archive.GetRecheckTime())
	if err != nil {
		return S3StorageClass{}, err
	}

	return S3StorageClass{
		retrievalTier: types.Tier(archive.GetRetrievalTier()),
		archival:      true,
		retentionDays: retentionDays,
		checkTime:     checkTime,
		recheckTime:   recheckTime,
		autoRestore:   archive.GetAutoRestore(),
	}, nil
}

// parseArchivalDelay parses the delay called field of the storage class name. It is required, and
// must be at least one second.
func parseArchivalDelay(name types.StorageClass, field string, value string) (time.Duration, error) {
	if value == "" {
		return 0, fmt.Errorf("storage class, %s, must specify %s", name, field)
	}
	return parseDelay(fmt.Sprintf("storage class, %s", name), field, value)
}

// parseDelay parses the delay called field of owner, such as "storage class, GLACIER" or "bulk
// operation, efficient-retrieve". A delay must be at least one second. Each error starts with
// owner, so it names the entry the way the CLI does.
func parseDelay(owner string, field string, value string) (time.Duration, error) {
	delay, err := time.ParseDuration(strings.ToLower(value))
	if err != nil {
		return 0, fmt.Errorf("%s, has invalid %s: %w", owner, field, err)
	}
	if delay < time.Second {
		return 0, fmt.Errorf("%s, must specify %s >= '1s'", owner, field)
	}
	return delay, nil
}

func (s *S3Client) checkStartAfterSupport(ctx context.Context) error {
	s.isListStartAfterKeySupportedMu.Lock()
	defer s.isListStartAfterKeySupportedMu.Unlock()
	if s.isListStartAfterKeySupported != nil {
		return nil
	}

	input := &s3.ListObjectsV2Input{
		Bucket:     aws.String(s.s3Config.Bucket),
		StartAfter: aws.String("-"),
		MaxKeys:    aws.Int32(0),
	}

	if _, err := s.apiClient.ListObjectsV2(ctx, input); err != nil {
		if apiErr, ok := errors.AsType[smithy.APIError](err); ok && apiErr.ErrorCode() == "InvalidArgument" && strings.Contains(strings.ToLower(apiErr.ErrorMessage()), "startafter") {
			s.isListStartAfterKeySupported = new(bool)
			*s.isListStartAfterKeySupported = false
			return nil
		}
		return fmt.Errorf("unable to determine bucket's StartAfter option support: %w", err)
	}
	s.isListStartAfterKeySupported = new(bool)
	*s.isListStartAfterKeySupported = true
	return nil
}

func (r *S3Client) GetJobRequest(cfg *flex.JobRequestCfg) *beeremote.JobRequest {
	operation := flex.SyncJob_UPLOAD
	if cfg.Download {
		operation = flex.SyncJob_DOWNLOAD
	}

	return &beeremote.JobRequest{
		Path:                cfg.Path,
		RemoteStorageTarget: cfg.RemoteStorageTarget,
		StubLocal:           cfg.StubLocal,
		RestorePolicy:       cfg.RestorePolicy,
		CooldownSecs:        cfg.CooldownSecs,
		Priority:            cfg.GetPriority(),
		Force:               cfg.Force,
		Type: &beeremote.JobRequest_Sync{
			Sync: &flex.SyncJob{
				Operation:    operation,
				Overwrite:    cfg.Overwrite,
				RemotePath:   cfg.RemotePath,
				Flatten:      cfg.Flatten,
				LockedInfo:   cfg.LockedInfo,
				Metadata:     cfg.Metadata,
				Tagging:      cfg.Tagging,
				StorageClass: cfg.StorageClass,
				AllowRestore: cfg.AllowRestore,
			},
		},
		Update: cfg.Update,
	}
}

func (r *S3Client) getJobRequestCfg(request *beeremote.JobRequest) *flex.JobRequestCfg {
	sync := request.GetSync()
	return &flex.JobRequestCfg{
		RemoteStorageTarget: r.config.Id,
		Path:                request.Path,
		RemotePath:          sync.RemotePath,
		Download:            sync.Operation == flex.SyncJob_DOWNLOAD,
		StubLocal:           request.StubLocal,
		RestorePolicy:       request.RestorePolicy,
		CooldownSecs:        request.CooldownSecs,
		Overwrite:           sync.Overwrite,
		Flatten:             sync.Flatten,
		Priority:            &request.Priority,
		Force:               request.Force,
		LockedInfo:          sync.LockedInfo,
		Update:              request.Update,
		Metadata:            sync.Metadata,
		Tagging:             sync.Tagging,
		StorageClass:        sync.StorageClass,
		AllowRestore:        sync.AllowRestore,
	}
}

func (r *S3Client) GenerateWorkRequests(workCtx context.Context, lastSyncedJob *beeremote.Job, job *beeremote.Job, availableWorkers int) (requests []*flex.WorkRequest, err error) {
	request := job.GetRequest()
	if !request.HasSync() {
		return nil, ErrReqAndRSTTypeMismatch
	}
	sync := request.GetSync()

	if job.GetExternalId() != "" {
		return nil, ErrJobAlreadyHasExternalID
	}

	ctx, cancel, _ := WithCancellationDelay(workCtx, time.Minute)
	defer cancel()

	var undoAppliedPlan undoFn
	defer func() {
		if err == nil {
			return
		}

		if !IsErrJobTerminalSentinel(err) {
			if undoErr := undoAppliedPlan.run(ctx); undoErr != nil {
				err = fmt.Errorf("%w: failed to undo changes: %w", err, undoErr)
			} else {
				err = fmt.Errorf("%w: %w", ErrJobFailedPrecondition, err)
			}
		}
	}()

	if sync.RemotePath == "" {
		var remotePath string
		inMountPath := request.Path
		if sync.Operation == flex.SyncJob_DOWNLOAD {
			// Attempt to get the last successful job's remote path since one was not specified.
			// This should only be done for a download operation when a previous sync job was
			// successful to avoid using an unintended failed job request.
			remotePath = r.getRemotePathFromLastSyncedJob(lastSyncedJob)
		}
		if remotePath == "" {
			remotePath = r.SanitizeRemotePath(inMountPath)
		}
		sync.SetRemotePath(remotePath)
	}

	// Reject a caller-supplied key that isn't already in provider-normal form rather than
	// silently rewriting it: the object would land under a key the caller never asked for,
	// and a mismatch here is what made slash-prefixed keys unreachable by any walk.
	//
	// A remote path equal to the in-mount path almost always comes from a CLI older than this
	// server. Those CLIs filled in the in-mount path as the default key for uploads, so the hint
	// points the user at the version mismatch rather than at a flag they never passed.
	if sanitized := r.SanitizeRemotePath(sync.RemotePath); sanitized != sync.RemotePath {
		hint := fmt.Sprintf("use %q instead", sanitized)
		if sync.RemotePath == request.Path {
			hint = "check that this version of the beegfs CLI is compatible with this version of beegfs-remote"
		}
		err = fmt.Errorf("invalid remote path %q: s3 keys must not begin with '/' (hint: %s)", sync.RemotePath, hint)
		return
	}

	if !IsFileLocked(sync.LockedInfo) {
		// The file access lock was not previously acquired which means the file state information
		// has not been determine and by extension, work request in unprepared.
		if _, undoAppliedPlan, err = r.prepareJobRequest(ctx, request, sync); err != nil {
			return
		}
	}

	job.SetExternalId(sync.LockedInfo.ExternalId)

	switch sync.Operation {
	case flex.SyncJob_UPLOAD:
		requests, err = r.generateSyncJobWorkRequest_Upload(job, availableWorkers)
	case flex.SyncJob_DOWNLOAD:
		requests, err = r.generateSyncJobWorkRequest_Download(job, availableWorkers)
	default:
		err = ErrUnsupportedOpForRST
	}
	return
}

// getRemotePathFromLastSyncedJob returns the remote path from last successfully synced job.
// Unsuccessful jobs may have unintended paths and will not be returned.
func (r *S3Client) getRemotePathFromLastSyncedJob(lastSyncedJob *beeremote.Job) string {
	if lastSyncedJob == nil {
		return ""
	}

	state := lastSyncedJob.GetStatus().GetState()
	if state == beeremote.Job_COMPLETED || state == beeremote.Job_OFFLOADED {
		return lastSyncedJob.GetRequest().GetSync().GetRemotePath()
	}
	return ""
}

// prepareJobRequest acquires the file access lock (if it isn't already held), plans and applies
// any local file state changes needed for the sync operation, updates the file's RST
// configuration if requested, and generates an external ID for the job. It is only called the
// first time GenerateWorkRequests runs for a given job; callers should skip it once
// sync.LockedInfo indicates the lock was already acquired by an earlier call.
func (r *S3Client) prepareJobRequest(ctx context.Context, request *beeremote.JobRequest, sync *flex.SyncJob) (planApplied bool, undoAppliedPlan undoFn, err error) {
	cfg := r.getJobRequestCfg(request)

	var pathState PathState
	pathState, err = r.getLockedInfo(ctx, cfg)
	if err != nil {
		return
	}
	sync.SetLockedInfo(pathState.LockedInfo)
	cfg.SetLockedInfo(pathState.LockedInfo)

	var applyPlan applyPlanFn
	if applyPlan, _, err = PlanFileStateForWorkRequests(r.mountPoint, cfg); err != nil {
		return
	}

	planApplied, undoAppliedPlan, err = applyPlan(ctx, &pathState)
	if err != nil {
		return
	}

	var externalId string
	if externalId, err = r.GenerateExternalId(ctx, cfg); err != nil {
		return
	}
	sync.LockedInfo.SetExternalId(externalId)
	return
}

// ExecuteJobBuilderRequest is not implemented and should never be called.
func (r *S3Client) ExecuteJobBuilderRequest(shutdownCtx context.Context, workCtx context.Context, log *zap.Logger, workRequest *flex.WorkRequest, remote RemoteJobCalls, workerSaturation []func() float64) *SchedulingResult {
	return &SchedulingResult{Err: ErrUnsupportedOpForRST}
}

func (r *S3Client) IncludeRequestInBulkOperation(ctx context.Context, request *beeremote.JobRequest) (include bool, operation string) {
	return false, ""
}

func (r *S3Client) OpenBulkOperation(ctx context.Context, stateMountPath string, operation string) (clientBulkOperation, error) {
	return nil, ErrUnsupportedOpForRST
}

func (r *S3Client) IsWorkRequestReady(shutdownCtx context.Context, workCtx context.Context, request *flex.WorkRequest) (ready bool, delay time.Duration, err error) {
	if !request.HasSync() {
		return false, 0, ErrReqAndRSTTypeMismatch
	}
	if shutdownCtx.Err() != nil {
		return false, 0, nil
	}

	sync := request.GetSync()
	lockedInfo := sync.GetLockedInfo()
	if sync.Operation == flex.SyncJob_DOWNLOAD && lockedInfo.IsArchived {

		_, _, archiveStatus, err := r.getObjectMetadata(workCtx, sync.RemotePath, true)
		if err != nil {
			if shutdownCtx.Err() != nil {
				return false, 0, nil
			}
			return false, 0, err
		}

		if archiveStatus != nil && archiveStatus.IsArchived && ((sync.AllowRestore != nil && sync.GetAllowRestore()) || (sync.AllowRestore == nil && archiveStatus.Info.autoRestore)) {
			if !archiveStatus.RestoreInProgress {
				restoreRequest := &types.RestoreRequest{
					Days: aws.Int32(archiveStatus.Info.retentionDays),
				}
				if archiveStatus.Info.retrievalTier != "" {
					restoreRequest.Tier = archiveStatus.Info.retrievalTier
				}

				restoreObjectInput := &s3.RestoreObjectInput{
					Bucket:         aws.String(r.s3Config.Bucket),
					Key:            aws.String(sync.RemotePath),
					RestoreRequest: restoreRequest,
				}

				// Multiple workers may attempt to restore the same object concurrently. In that
				// case, a RestoreAlreadyInProgress error can occur and should be ignored. If the
				// restore has already completed, subsequent requests will succeed with HTTP 200 OK.
				if _, err := r.apiClient.RestoreObject(workCtx, restoreObjectInput); err != nil {
					if shutdownCtx.Err() != nil {
						return false, 0, nil
					}
					if apiErr, ok := errors.AsType[smithy.APIError](err); !ok || apiErr.ErrorCode() != "RestoreAlreadyInProgress" {
						return false, 0, err
					}
				}
				return false, archiveStatus.Info.checkTime, nil
			}
			return false, archiveStatus.Info.recheckTime, nil
		}
	}

	return true, 0, nil
}

func (r *S3Client) ExecuteWorkRequestPart(shutdownCtx context.Context, workCtx context.Context, request *flex.WorkRequest, part *flex.Work_Part) *SchedulingResult {
	if !request.HasSync() {
		return &SchedulingResult{Err: ErrReqAndRSTTypeMismatch}
	}
	sync := request.GetSync()

	var result *SchedulingResult
	switch sync.Operation {
	case flex.SyncJob_UPLOAD:
		result = r.upload(shutdownCtx, workCtx, request.Path, sync.RemotePath, request.ExternalId, part, sync.LockedInfo.Mtime.AsTime(), sync.Metadata, sync.Tagging, sync.StorageClass)
	case flex.SyncJob_DOWNLOAD:
		result = r.download(shutdownCtx, workCtx, request.Path, sync.RemotePath, part)
	}
	if result != nil {
		return result
	}

	part.Completed = true
	return nil
}

func (r *S3Client) CompleteWorkRequests(ctx context.Context, job *beeremote.Job, workResults []*flex.Work, abort bool) error {
	request := job.GetRequest()
	if !request.HasSync() {
		return ErrReqAndRSTTypeMismatch
	}

	sync := request.GetSync()
	switch sync.Operation {
	case flex.SyncJob_UPLOAD:
		return r.completeSyncWorkRequests_Upload(ctx, job, workResults, abort)
	case flex.SyncJob_DOWNLOAD:
		return r.completeSyncWorkRequests_Download(ctx, job, workResults, abort)
	default:
		return ErrUnsupportedOpForRST
	}
}

func (r *S3Client) CompleteJobBuilderRequest(ctx context.Context, job *beeremote.Job, workResults []*flex.Work, cancelRequest CancelRequestFn, abort bool) error {
	return ErrUnsupportedOpForRST
}

func (r *S3Client) GetConfig() *flex.RemoteStorageTarget {
	return proto.Clone(r.config).(*flex.RemoteStorageTarget)
}

// maxListPageSize is the maximum number of objects returned by a single
// ListObjectsV2 request. Using the maximum page size minimizes the number of
// billable LIST requests required when walking objects in S3.
const maxListPageSize = 1000

// GetWalk streams StreamPathResult entries for each object whose key matches the prefix; glob
// patterns in the prefix are supported. Provide resumeToken to continue a previous walk (empty
// string starts fresh).
func (r *S3Client) GetWalk(ctx context.Context, prefix string, chanSize int, resumeToken string) (walk <-chan *filesystem.StreamPathResult, stopWalk func(), err error) {
	prefix = r.SanitizeRemotePath(prefix)
	prefixWithoutPattern := filesystem.StripGlobPattern(prefix)
	isKey := prefix == prefixWithoutPattern
	// All s3 api calls must use unescapedPrefixWithoutPattern to avoid sending escaped path
	// characters that are otherwise handled by doublestar.
	unescapedPrefixWithoutPattern := filesystem.Unescape(prefixWithoutPattern)

	resumeTokenInfo, err := decodeResumeToken(resumeToken)
	if err != nil {
		return nil, func() {}, err
	}

	// Check if ListObjectV2 StartAfter input is supported. This will only run once unless it fails
	// which would most likely be the result of an unavailable remote target.
	if r.isListStartAfterKeySupported == nil {
		if err := r.checkStartAfterSupport(ctx); err != nil {
			return nil, func() {}, err
		}
	}

	stopWalkCh := make(chan struct{}, 1)
	stopWalk = func() {
		select {
		case stopWalkCh <- struct{}{}:
		default:
		}
	}

	walkChan := make(chan *filesystem.StreamPathResult, chanSize)
	send := func(path string, err error) bool {
		result := &filesystem.StreamPathResult{
			Path:        path,
			ResumeToken: resumeToken,
			Err:         err,
		}

		if ctx.Err() == nil {
			select {
			case <-ctx.Done():
				return false
			case <-stopWalkCh:
				return false
			case walkChan <- result:
				return true
			}
		} else {
			return false
		}
	}

	go func() {
		defer close(walkChan)

		prefixWalk := func() (keysFound bool) {
			input := &s3.ListObjectsV2Input{
				Bucket:  aws.String(r.s3Config.Bucket),
				Prefix:  aws.String(unescapedPrefixWithoutPattern),
				MaxKeys: aws.Int32(int32(maxListPageSize)),
			}
			if r.isListStartAfterKeySupported != nil && *r.isListStartAfterKeySupported && resumeTokenInfo.StartAfter != "" {
				input.StartAfter = aws.String(resumeTokenInfo.StartAfter)
			} else if resumeTokenInfo.ContinuationToken != "" {
				input.ContinuationToken = aws.String(resumeTokenInfo.ContinuationToken)
			}

			continuationFindStart := false
			if resumeTokenInfo.ContinuationStartKey != "" {
				continuationFindStart = true
			}

			lastKeySent := resumeTokenInfo.StartAfter
			var key string
			pageFn := func(output *s3.ListObjectsV2Output) (bool, error) {
				keysFound = true

				// When resuming with s3ResumeToken ContinuationToken and ContinuationStartKey,
				// search for ContinuationStartKey on the page. If it does not exist and there's a
				// key that's lexically greater than start with it; otherwise, try again on the next
				// page.
				if continuationFindStart {
					filteredContents := output.Contents[:0]
					nextGreaterKeyIndex := -1
					for index, content := range output.Contents {
						key := *content.Key
						if key == resumeTokenInfo.ContinuationStartKey {
							filteredContents = append(filteredContents, output.Contents[index:]...)
							break
						}
						if nextGreaterKeyIndex == -1 && key > resumeTokenInfo.ContinuationStartKey {
							nextGreaterKeyIndex = index
						}
					}

					if len(filteredContents) == 0 {
						if nextGreaterKeyIndex == -1 {
							// There were no greater keys on the current page. So check the next page.
							return true, nil
						}
						continuationFindStart = false
						filteredContents = append(filteredContents, output.Contents[nextGreaterKeyIndex:]...)
					}
					continuationFindStart = false
					output.Contents = filteredContents
				}

				for _, content := range output.Contents {
					key = aws.ToString(content.Key)
					if !isKey {
						if match := doublestar.MatchUnvalidated(prefix, key); !match {
							continue
						}
					}

					// Update resumeToken
					var rt s3ResumeToken
					if r.isListStartAfterKeySupported != nil && *r.isListStartAfterKeySupported {
						rt = s3ResumeToken{StartAfter: lastKeySent}
					} else {
						rt = s3ResumeToken{ContinuationToken: aws.ToString(output.ContinuationToken), ContinuationStartKey: key}
					}

					var encodeErr error
					if resumeToken, encodeErr = rt.encode(); encodeErr != nil {
						send("", encodeErr)
						return false, nil
					}

					if !send(key, nil) {
						return false, nil
					}
					lastKeySent = key
				}

				return true, nil
			}

			if err := r.apiClient.ListObjectsV2Pages(ctx, input, pageFn); err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					send("", fmt.Errorf("prefix walk was cancelled: %w", err))
				} else {
					send("", fmt.Errorf("prefix walk failed: %w", err))
				}
				return
			}
			return
		}

		if isKey {
			if _, err := r.headObject(ctx, unescapedPrefixWithoutPattern); err != nil {
				if apiErr, ok := errors.AsType[smithy.APIError](err); ok && apiErr.ErrorCode() == "NotFound" {
					// Try walking as a prefix since there was no key. If not a valid prefix
					// fallback to the original error.
					if !prefixWalk() {
						send("", fmt.Errorf("key not found: %s", unescapedPrefixWithoutPattern))
					}
				} else {
					send("", fmt.Errorf("query failed: %w", err))
				}
				return
			}

			send(unescapedPrefixWithoutPattern, nil)
			return
		}

		prefixWalk()
	}()

	return walkChan, stopWalk, nil
}

// s3ResumeToken holds pagination state so a walk can be resumed. When the list-object api supports
// starting after a specific key then StartAfter will be populated; otherwise, ContinuationToken and
// ContinuationStartKey will be.
type s3ResumeToken struct {
	StartAfter           string
	ContinuationToken    string
	ContinuationStartKey string
}

func (r s3ResumeToken) encode() (string, error) {
	var buffer bytes.Buffer
	encoder := gob.NewEncoder(&buffer)
	if err := encoder.Encode(r); err != nil {
		return "", fmt.Errorf("failed to encode s3 resume token: %w", err)
	}
	return base64.StdEncoding.EncodeToString(buffer.Bytes()), nil
}

func decodeResumeToken(s string) (s3ResumeToken, error) {
	if s == "" {
		return s3ResumeToken{}, nil
	}

	raw, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return s3ResumeToken{}, fmt.Errorf("failed to decode s3 resume token: %w", err)
	}

	var token s3ResumeToken
	reader := bytes.NewReader(raw)
	decoder := gob.NewDecoder(reader)
	if err = decoder.Decode(&token); err != nil {
		return token, fmt.Errorf("failed to decode s3 resume token: %w", err)
	}
	return token, nil
}

func (r *S3Client) GetRemotePathInfo(ctx context.Context, cfg *flex.JobRequestCfg) (int64, time.Time, bool, bool, error) {
	remoteSize, remoteMtime, archiveStatus, err := r.getObjectMetadata(ctx, cfg.RemotePath, cfg.Download)
	if archiveStatus == nil {
		return remoteSize, remoteMtime, false, false, err
	}

	isArchived := (*archiveStatus).IsArchived
	isArchiveRestoreAllowed := (cfg.AllowRestore != nil && *cfg.AllowRestore) || (cfg.AllowRestore == nil && archiveStatus.Info.autoRestore)

	return remoteSize, remoteMtime, isArchived, isArchiveRestoreAllowed, err
}

func (r *S3Client) GenerateExternalId(ctx context.Context, cfg *flex.JobRequestCfg) (string, error) {
	if !cfg.Download {
		if r.isWorkSplit(cfg.LockedInfo.Size) {
			return r.createUpload(ctx, cfg.RemotePath, cfg.LockedInfo.Mtime.AsTime(), cfg.Metadata, cfg.Tagging, cfg.StorageClass)
		}
	}
	return "", nil
}

func (r *S3Client) SanitizeRemotePath(remotePath string) string {
	// Valid s3 prefixes do not start with a '/' (e.g. myfolder/*/subdir?[a-z])
	return strings.TrimLeft(remotePath, "/")
}

func (r *S3Client) generateSyncJobWorkRequest_Upload(job *beeremote.Job, availableWorkers int) ([]*flex.WorkRequest, error) {
	request := job.GetRequest()
	sync := request.GetSync()
	lockedInfo := sync.LockedInfo
	job.SetStartMtime(lockedInfo.Mtime)

	filemode := fs.FileMode(lockedInfo.Mode)
	if filemode.Type()&fs.ModeSymlink != 0 {
		// TODO: https://github.com/ThinkParQ/bee-remote/issues/25
		// Support symbolic links.
		return nil, fmt.Errorf("unable to upload symlink: %w", ErrFileTypeUnsupported)
	}
	if !filemode.IsRegular() {
		return nil, fmt.Errorf("%w", ErrFileTypeUnsupported)
	}

	segCount, partsPerSegment := r.planSegments(lockedInfo.Size, availableWorkers)
	// The externalId may come from another process so verify its existence.
	if lockedInfo.ExternalId == "" && segCount*int64(partsPerSegment) > 1 {
		return nil, fmt.Errorf("upload of %d bytes was planned as %d segments of %d parts but no multipart upload was created (did the RST fast start max size change after the job was submitted?)",
			lockedInfo.Size, segCount, partsPerSegment)
	}
	workRequests := RecreateWorkRequests(job, generateSegments(lockedInfo.Size, segCount, partsPerSegment))
	return workRequests, nil
}

func (r *S3Client) generateSyncJobWorkRequest_Download(job *beeremote.Job, availableWorkers int) ([]*flex.WorkRequest, error) {
	request := job.GetRequest()
	sync := request.GetSync()
	lockedInfo := sync.LockedInfo
	job.SetStartMtime(lockedInfo.RemoteMtime)

	segCount, partsPerSegment := r.planSegments(lockedInfo.RemoteSize, availableWorkers)
	workRequests := RecreateWorkRequests(job, generateSegments(lockedInfo.RemoteSize, segCount, partsPerSegment))
	return workRequests, nil
}

func (r *S3Client) completeSyncWorkRequests_Upload(ctx context.Context, job *beeremote.Job, workResults []*flex.Work, abort bool) error {
	if !abort {
		switch GetWorkResultsState(workResults) {
		case flex.Work_CANCELLED, flex.Work_COMPLETED:
		default:
			return fmt.Errorf("unable to resolve failure")
		}
	}

	request := job.GetRequest()
	sync := request.GetSync()

	stat, err := r.mountPoint.Lstat(request.Path)
	if err != nil {
		// An abort still has to release what was started at the provider so a missing or unreadable
		// entry must not stop it here.
		if !abort {
			return fmt.Errorf("unable to complete job requests: %w", err)
		}
	} else {
		job.SetStopMtime(timestamppb.New(stat.ModTime()))
	}

	// It's critical that a context cancellation doesn't prevent the following from completing so
	// add a grace period to complete.
	ctx, cancel, _ := WithCancellationDelay(ctx, time.Minute)
	defer cancel()

	if abort {
		// An abort never touches the local file. It only releases the multipart upload. A job that
		// was never scheduled, such as a refused claim, has no job external ID yet. Its upload ID is
		// then only in the locked info the builder planned.
		externalId := job.ExternalId
		if externalId == "" {
			externalId = sync.GetLockedInfo().GetExternalId()
		}
		if externalId == "" {
			return nil
		}
		return r.abortUpload(ctx, externalId, sync.RemotePath)
	}

	if job.ExternalId != "" {
		// TODO: https://github.com/thinkparq/gobee/issues/29
		// There could be lots of parts. Look for ways to optimize this. Like if we could
		// determine the total number of parts and make an appropriately sized slice up front.
		// Or if we could just pass the RST method the unmodified map since it potentially has
		// to iterate over the slice to convert it to the type it expects anyway. The drawback
		// with the latter approach is the RST package would import a BeeRemote package and the
		// goal has been to break this out into a standalone package to reuse for BeeSync.
		partsToFinish := make([]*flex.Work_Part, 0)
		for _, r := range workResults {
			partsToFinish = append(partsToFinish, r.Parts...)
		}
		// If there was an error finishing the upload we should return that and not worry
		// about checking if the file was modified.
		if err := r.finishUpload(ctx, job.ExternalId, sync.RemotePath, partsToFinish); err != nil {
			return err
		}
	}

	start := job.GetStartMtime().AsTime()
	stop := job.GetStopMtime().AsTime()
	if !start.Equal(stop) {
		return fmt.Errorf("successfully completed all work requests but the file appears to have been modified (mtime at job start: %s / mtime at job completion: %s)",
			start.Format(time.RFC3339), stop.Format(time.RFC3339))
	}

	if request.StubLocal {
		err = CreateOffloadedDataFile(ctx, r.mountPoint, request.Path, sync.RemotePath, request.RemoteStorageTarget, true, restorePolicyToDataState(request.GetRestorePolicy()))
		if err != nil {
			return fmt.Errorf("upload successful but failed to create stub file: %w", err)
		}
		job.GetStatus().SetState(beeremote.Job_OFFLOADED)
	}

	return nil
}

func (r *S3Client) completeSyncWorkRequests_Download(ctx context.Context, job *beeremote.Job, workResults []*flex.Work, abort bool) error {
	if !abort {
		switch GetWorkResultsState(workResults) {
		case flex.Work_CANCELLED, flex.Work_COMPLETED:
		default:
			return fmt.Errorf("unable to resolve failure")
		}
	}

	// It's critical that a context cancellation doesn't prevent the following from completing so
	// add a grace period to complete.
	ctx, cancel, _ := WithCancellationDelay(ctx, time.Minute)
	defer cancel()

	if abort {
		return r.abortDownload(ctx, job, workResults)
	}

	request := job.GetRequest()
	sync := request.GetSync()

	_, mtime, _, err := r.getObjectMetadata(ctx, sync.RemotePath, false)
	if err != nil {
		return fmt.Errorf("unable to verify the remote object has not changed: %w", err)
	}
	job.SetStopMtime(timestamppb.New(mtime))

	start := job.GetStartMtime().AsTime()
	stop := job.GetStopMtime().AsTime()
	if !start.Equal(stop) {
		return fmt.Errorf("successfully completed all work requests but the remote file or object appears to have been modified (mtime at job start: %s / mtime at job completion: %s)",
			start.Format(time.RFC3339), stop.Format(time.RFC3339))
	}

	if !request.StubLocal {
		// Clear offloaded data state when contents for a stub file were downloaded successfully.
		if IsFileOffloaded(sync.LockedInfo) {
			if err := entry.SetFileDataState(ctx, request.Path, beegfs.DataStateAvailable); err != nil {
				return fmt.Errorf("unable to clear offloaded data state: %w", err)
			}
		}

		// Reduce the file size if it's larger than the remote object. This situation means the original
		// file size was larger than needed so no additional space was preallocated. This must happen
		// before Chtimes below since resizing the file updates its mtime.
		if sync.LockedInfo.Size > sync.LockedInfo.RemoteSize {
			if err := r.mountPoint.CreateOrResizeFile(request.Path, sync.LockedInfo.RemoteSize, true); err != nil {
				return fmt.Errorf("failed to reduce downloaded file to the remote object's size: %w", err)
			}
		}
	}

	// Update the downloaded file's access and modification times so they accurately reflect the beegfs-mtime.
	if err := r.mountPoint.Chtimes(request.Path, mtime, mtime); err != nil {
		return fmt.Errorf("failed to update download's mtime: %w", err)
	}

	return nil
}

// abortDownload undoes a download's plan from the locked info the job was planned with. Cancel and
// fail both call it, and so does a refused claim, so it must be safe to run more than once. Two
// checks come first:
//   - A job with a stop mtime needs nothing. Every abort that finishes records one, so a repeat
//     returns here without looking at the lock, which a newer job on the path may hold by then.
//   - A file without the content lock is left alone. The lock is what shows the file is still the
//     job's. Remote releases it after the job ends, and a user can clear it by hand.
//
// It then decides from the job's work results:
//   - No part started: the file still holds what the plan left. A stub is restored, a file the plan
//     created is removed, and an existing file gets back its size and mtime.
//   - Every part completed: the transfer finished, so there is nothing to undo.
//   - Some part started but not every part completed: the file is replaced with a stub for the
//     requested object. Part of the file holds downloaded data, so its old contents can't be
//     restored, and a stub leaves the file offloaded so a later download can fetch it.
//
// A part from a sync that predates the Started field counts as started.
func (r *S3Client) abortDownload(ctx context.Context, job *beeremote.Job, workResults []*flex.Work) (err error) {
	request := job.GetRequest()
	sync := request.GetSync()
	lockedInfo := sync.GetLockedInfo()
	if lockedInfo == nil || job.StopMtime != nil {
		// No locked info means the request was never planned, so it changed nothing. A stop mtime
		// means an earlier abort finished. A download's completion also records one, but only once
		// every part completed, and such an abort has nothing to undo either.
		return nil
	}

	// Mark the abort as finished for the check above. A job recorded before its file existed has
	// no mtime, so this leaves its stop mtime unset. The placeholder check below covers that case.
	defer func() {
		if err == nil {
			job.SetStopMtime(lockedInfo.Mtime)
		}
	}()

	// The job's lock tells its file apart from one a user put at the path after the lock was
	// released or cleared by hand.
	locked, lockedErr := r.isContentLocked(ctx, request.Path)
	if lockedErr != nil {
		return fmt.Errorf("unable to determine whether the file is still locked for this job: %w", lockedErr)
	}
	if !locked {
		// A missing file is never locked, so this also keeps the abort from recreating a file that
		// was removed.
		return
	}

	if workStarted := isWorkStarted(workResults); workStarted == nil || *workStarted {
		if !isWorkCompleted(workResults) {
			createErr := CreateOffloadedDataFile(ctx, r.mountPoint, request.Path, sync.RemotePath, request.RemoteStorageTarget, true, restorePolicyToDataState(request.GetRestorePolicy()))
			if createErr != nil {
				err = fmt.Errorf("failed to replace incomplete download with stub file: %w", createErr)
			}
		}
		return
	}

	if IsFileOffloaded(lockedInfo) {
		// A file that is still offloaded is the original stub, so only a file the plan restored
		// needs the stub written back.
		state, stateErr := entry.GetFileDataState(ctx, request.Path)
		if stateErr != nil {
			if !errors.Is(stateErr, fs.ErrNotExist) {
				err = fmt.Errorf("unable to determine whether the file is still a stub: %w", stateErr)
			}
			return
		}

		if !beegfs.IsDataStateOffloaded(state) {
			createErr := CreateOffloadedDataFile(ctx, r.mountPoint, request.Path, lockedInfo.StubUrlPath, lockedInfo.StubUrlRstId, true, restorePolicyToDataState(request.GetRestorePolicy()))
			if createErr != nil {
				err = fmt.Errorf("failed to restore original stub file: %w", createErr)
			}
		}
		return
	}

	if !FileExists(lockedInfo) {
		if lockedInfo.Mtime == nil {
			// The job was recorded before any file existed, so it never gets a stop mtime and a
			// later abort can't tell it already ran. Its file is the placeholder a bulk reservation
			// created, which is empty, or the file a plan created before a crash left the job
			// reserved, which is preallocated to the object's size. A file of any other size isn't
			// the job's, and is left alone.
			stat, statErr := r.mountPoint.Lstat(request.Path)
			if statErr != nil {
				if !errors.Is(statErr, fs.ErrNotExist) {
					err = fmt.Errorf("unable to check whether %s is the placeholder created for this job: %w", request.Path, statErr)
				}
				return
			}
			if !stat.Mode().IsRegular() || (stat.Size() != 0 && stat.Size() != lockedInfo.RemoteSize) {
				return
			}
		}
		if removeErr := r.mountPoint.Remove(request.Path); removeErr != nil && !errors.Is(removeErr, fs.ErrNotExist) {
			err = fmt.Errorf("failed to remove the file created for this job: %w", removeErr)
		}
		return
	}

	// The plan only grows a file that is smaller than the object. So the file is at the size the
	// plan left, or at its original size when an earlier abort already shrank it back. Any other
	// size means the file was written to, and shrinking it would discard that data.
	stat, statErr := r.mountPoint.Lstat(request.Path)
	if statErr != nil {
		return fmt.Errorf("unable to check the size of %s before restoring it: %w", request.Path, statErr)
	}
	plannedSize := max(lockedInfo.Size, lockedInfo.RemoteSize)
	if stat.Size() != plannedSize && stat.Size() != lockedInfo.Size {
		return fmt.Errorf("unable to restore %s: its size is %d but the job left it at %d, so it changed since the job was planned", request.Path, stat.Size(), plannedSize)
	}

	// The file holds what the plan left, so restore its size and mtime.
	if lockedInfo.Size < lockedInfo.RemoteSize {
		// The existing file was enlarged but no changes were made to original contents so we
		// can safely restore the contents by reducing the file to its original size.
		if createErr := r.mountPoint.CreateOrResizeFile(request.Path, lockedInfo.Size, true); createErr != nil {
			return fmt.Errorf("failed to restore original file size: %w", createErr)
		}
	}

	mtime := lockedInfo.Mtime.AsTime()
	if mtimeErr := r.mountPoint.Chtimes(request.Path, mtime, mtime); mtimeErr != nil {
		err = fmt.Errorf("failed to restore original mtime: %w", mtimeErr)
	}
	return
}

// isWorkCompleted reports whether workResults hold at least one part and every part completed.
func isWorkCompleted(workResults []*flex.Work) bool {
	parts := 0
	for _, result := range workResults {
		for _, part := range result.GetParts() {
			if !part.GetCompleted() {
				return false
			}
			parts++
		}
	}
	return parts > 0
}

// isWorkStarted returns true whenever a part indicates it was started or, in order to maintain
// backwards compatibility, when the part's optional Started field is nil.
func isWorkStarted(workResults []*flex.Work) *bool {
	for _, result := range workResults {
		for _, part := range result.GetParts() {
			if part == nil || part.Started == nil {
				// part.Started should only be nil when a sync download has been interrupted and
				// subsequently upgraded before resuming.
				return nil
			} else if *part.Started {
				return new(true)
			}
		}
	}
	return new(false)
}

func (r *S3Client) getLockedInfo(ctx context.Context, cfg *flex.JobRequestCfg) (PathState, error) {
	pathState, err := GetPathState(ctx, r.mountPoint, cfg.Path, PathStateWithLock)
	if err != nil {
		return pathState, fmt.Errorf("failed to get path state information: %w", err)
	}

	remoteSize, remoteMtime, isArchived, isArchiveRestoreAllowed, err := r.GetRemotePathInfo(ctx, cfg)
	if err != nil && (cfg.Download || !errors.Is(err, os.ErrNotExist)) {
		return pathState, fmt.Errorf("unable to retrieve remote path information: %w", err)
	}
	if cfg.Download && isArchived && !isArchiveRestoreAllowed {
		return pathState, fmt.Errorf("remote object is archived and restore is not permitted; rerun with --%s to continue", AllowRestoreFlag)
	}

	if !errors.Is(err, os.ErrNotExist) {
		pathState.LockedInfo.SetRemoteSize(remoteSize)
		pathState.LockedInfo.SetRemoteMtime(timestamppb.New(remoteMtime))
		pathState.LockedInfo.SetIsArchived(isArchived)
	}
	return pathState, nil
}

type s3ArchiveInfo struct {
	IsArchived        bool
	RestoreInProgress bool
	Info              S3StorageClass
}

// archiveStatus returns whether the resource is archived and is in the process of being restored in
// order to be accessible.
func (r *S3Client) archiveStatus(storageClass types.StorageClass, restoreMsg *string) *s3ArchiveInfo {

	var status *s3ArchiveInfo
	if class, ok := r.storageClasses[storageClass]; ok && class.archival {
		status = &s3ArchiveInfo{Info: r.storageClasses[storageClass]}
		if restoreMsg == nil {
			status.IsArchived = true
			status.RestoreInProgress = false
		} else if strings.Contains(*restoreMsg, `ongoing-request="false"`) {
			status.IsArchived = false
			status.RestoreInProgress = false
		} else {
			status.IsArchived = true
			status.RestoreInProgress = true
		}
	}

	return status
}

func (r *S3Client) headObject(ctx context.Context, key string) (*s3.HeadObjectOutput, error) {
	input := &s3.HeadObjectInput{
		Bucket: aws.String(r.s3Config.Bucket),
		Key:    aws.String(key),
	}
	return r.apiClient.HeadObject(ctx, input)
}

// getObjectMetadata returns the object's size in bytes, modification time if it exists.
func (r *S3Client) getObjectMetadata(ctx context.Context, key string, keyMustExist bool) (int64, time.Time, *s3ArchiveInfo, error) {
	if key == "" {
		if keyMustExist {
			return 0, time.Time{}, nil, fmt.Errorf("unable to retrieve object metadata! --%s must be specified", RemotePathFlag)
		}
		return 0, time.Time{}, nil, nil
	}

	resp, err := r.headObject(ctx, key)
	if err != nil {
		if apiErr, ok := errors.AsType[smithy.APIError](err); ok {
			if apiErr.ErrorCode() == "NotFound" || apiErr.ErrorCode() == "NoSuchKey" {
				return 0, time.Time{}, nil, os.ErrNotExist
			}
		}
		return 0, time.Time{}, nil, err
	}

	archivedStatus := r.archiveStatus(resp.StorageClass, resp.Restore)

	beegfsMtime, ok := resp.Metadata["beegfs-mtime"]
	if !ok {
		return *resp.ContentLength, *resp.LastModified, archivedStatus, nil
	}

	mtime, err := time.Parse(time.RFC3339, beegfsMtime)
	if err != nil {
		return *resp.ContentLength, *resp.LastModified, archivedStatus, fmt.Errorf("unable to parse remote object's beegfs-mtime")
	}

	return *resp.ContentLength, mtime, archivedStatus, nil
}

func (r *S3Client) createUpload(ctx context.Context, path string, mtime time.Time, metadata map[string]string, tagging *string, storageClass *string) (uploadID string, err error) {
	beegfsMtime := mtime.Format(time.RFC3339)
	if metadata == nil {
		metadata = map[string]string{"beegfs-mtime": beegfsMtime}
	} else if _, ok := metadata["beegfs-mtime"]; ok {
		return "", fmt.Errorf("'beegfs-mtime' is a reserved metadata key")
	} else {
		metadata["beegfs-mtime"] = beegfsMtime
	}

	createMultipartUploadInput := &s3.CreateMultipartUploadInput{
		Bucket:   aws.String(r.s3Config.Bucket),
		Key:      aws.String(path),
		Metadata: metadata,
		Tagging:  tagging,
		// Every part is uploaded with a SHA256 checksum and CompleteMultipartUpload sends those
		// checksums back, so the algorithm has to be declared when the upload is created.
		// Otherwise providers reject the completion with InvalidPart because they never recorded a
		// checksum for any part.
		ChecksumAlgorithm: types.ChecksumAlgorithmSha256,
	}
	if storageClass != nil && *storageClass != "" {
		createMultipartUploadInput.StorageClass = types.StorageClass(*storageClass)
	}

	result, err := r.apiClient.CreateMultipartUpload(ctx, createMultipartUploadInput)
	if err != nil {
		return "", err
	}
	return *result.UploadId, nil
}

// abortUpload aborts the multipart upload uploadID. Some S3 providers answer NoSuchUpload for an
// upload that was already aborted or completed. That answer counts as success, so a repeated abort
// or release is safe.
func (r *S3Client) abortUpload(ctx context.Context, uploadID string, remotePath string) error {
	abortMultipartUploadInput := &s3.AbortMultipartUploadInput{
		UploadId: aws.String(uploadID),
		Bucket:   aws.String(r.s3Config.Bucket),
		Key:      aws.String(remotePath),
	}

	_, err := r.apiClient.AbortMultipartUpload(ctx, abortMultipartUploadInput)
	if apiErr, ok := errors.AsType[smithy.APIError](err); ok && apiErr.ErrorCode() == "NoSuchUpload" {
		return nil
	}
	return err
}

// finishUpload will automatically sort parts by number if they are not already in order.
func (r *S3Client) finishUpload(ctx context.Context, uploadID string, remotePath string, parts []*flex.Work_Part) error {

	completedParts := make([]types.CompletedPart, len(parts))
	for i, part := range parts {
		completedParts[i] = types.CompletedPart{
			PartNumber:     aws.Int32(part.PartNumber),
			ETag:           aws.String(part.EntityTag),
			ChecksumSHA256: aws.String(part.ChecksumSha256),
		}
	}

	sort.Slice(completedParts, func(i, j int) bool {
		return *completedParts[i].PartNumber < *completedParts[j].PartNumber
	})

	completeMultipartUploadInput := &s3.CompleteMultipartUploadInput{
		Bucket:   aws.String(r.s3Config.Bucket),
		Key:      aws.String(remotePath),
		UploadId: aws.String(uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: completedParts,
		},
	}

	_, err := r.apiClient.CompleteMultipartUpload(ctx, completeMultipartUploadInput)
	return err
}

// upload attempts to upload the specified part of the provided file path. If an upload ID is
// provided it will treat the provided part as one part in a larger multi-part upload. If the upload
// ID is empty then it will not perform a multi-part upload and just do PutObject, but this also
// requires the provided part number to be "1". When not performing a multi-part upload it still
// honors the provided offset start/stop range and does not check to verify this range covers the
// entirety of the specified file. If the upload is successful the part will be updated directly
// with the results (such as the etag), otherwise a SchedulingResult describing how the part ended
// is returned. A nil result means the part uploaded successfully.
//
// S3 only accepts a part in its entirety, so an upload interrupted partway has nothing to credit
// the part with and simply uploads the same range again when the request is rescheduled.
func (r *S3Client) upload(
	shutdownCtx context.Context,
	workCtx context.Context,
	path string,
	remotePath string,
	uploadID string,
	part *flex.Work_Part,
	mtime time.Time,
	metadata map[string]string,
	tagging *string,
	storageClass *string,
) *SchedulingResult {

	filePart, sha256sum, err := r.mountPoint.ReadFilePart(path, part.OffsetStart, part.OffsetStop)

	if err != nil {
		// S3 allows uploading empty (zero byte) files. Only allow this if the offset start/stop are
		// actually zero and -1.
		if errors.Is(err, io.EOF) && part.OffsetStart == 0 && part.OffsetStop == -1 {
			filePart = bytes.NewReader([]byte{})
		} else {
			return &SchedulingResult{Err: err}
		}
	}
	part.ChecksumSha256 = sha256sum

	if uploadID == "" {
		// This should catch most issues where the user intended to perform a multi-part upload, but
		// did not generate an upload ID first or if multiple parts were generated inadvertently.
		if part.PartNumber != 1 {
			return &SchedulingResult{Err: fmt.Errorf("only multi-part uploads can have a part number other than 1 (did you intend to create a multi-part upload first?)")}
		}

		beegfsMtime := mtime.Format(time.RFC3339)
		if metadata == nil {
			metadata = map[string]string{"beegfs-mtime": beegfsMtime}
		} else if _, ok := metadata["beegfs-mtime"]; ok {
			return &SchedulingResult{Err: fmt.Errorf("'beegfs-mtime' is a reserved metadata key")}
		} else {
			metadata["beegfs-mtime"] = beegfsMtime
		}

		input := &s3.PutObjectInput{
			Bucket:         aws.String(r.s3Config.Bucket),
			Key:            aws.String(remotePath),
			Body:           filePart,
			ChecksumSHA256: aws.String(part.ChecksumSha256),
			// Could a local mtime match and allow for a continue/resume feature...
			//	- If there was a previous failure and the mtime still match then continue from the last byte write
			Metadata: metadata,
			Tagging:  tagging,
		}
		if storageClass != nil && *storageClass != "" {
			input.StorageClass = types.StorageClass(*storageClass)
		}

		part.SetStarted(true)
		resp, err := r.apiClient.PutObject(workCtx, input)

		if err != nil {
			if shutdownCtx.Err() != nil {
				return &SchedulingResult{Reschedule: true}
			}
			return &SchedulingResult{Err: err}
		}
		part.EntityTag = *resp.ETag
		return nil
	}

	uploadPartReq := &s3.UploadPartInput{
		Bucket:         aws.String(r.s3Config.Bucket),
		Key:            aws.String(remotePath),
		UploadId:       aws.String(uploadID),
		PartNumber:     aws.Int32(part.PartNumber),
		Body:           filePart,
		ChecksumSHA256: aws.String(part.ChecksumSha256),
	}

	part.SetStarted(true)
	resp, err := r.apiClient.UploadPart(workCtx, uploadPartReq)
	if err != nil {
		if shutdownCtx.Err() != nil {
			return &SchedulingResult{Reschedule: true}
		}
		return &SchedulingResult{Err: err}
	}
	part.EntityTag = *resp.ETag
	return nil
}

// download writes the requested range of the remote object into the given part of the local file. A
// nil result means the part downloaded successfully, otherwise the returned SchedulingResult
// describes how the part ended.
//
// If a shutdown interrupts the download partway without an error, the bytes already written are
// credited to the part so the rescheduled request resumes where this attempt left off.
func (r *S3Client) download(shutdownCtx context.Context, workCtx context.Context, path string, remotePath string, part *flex.Work_Part) (result *SchedulingResult) {
	if part.OffsetStop == -1 {
		if part.OffsetStart == 0 {
			// There are no bytes to write for the empty file. Resizing the file to match the remote
			// object already happened before any part ran, so the part is still marked started. The
			// file already reflects the remote object.
			part.SetStarted(true)
		} else {
			result = &SchedulingResult{Err: fmt.Errorf("the offset stop is %d however the offset start is %d not 0 (this is likely a bug)", part.OffsetStop, part.OffsetStart)}
		}
		return
	}

	filePart, err := r.mountPoint.WriteFilePart(path, part.OffsetStart, part.OffsetStop)
	if err != nil {
		result = &SchedulingResult{Err: err}
		return
	}

	offsetStartBefore := part.GetOffsetStart()
	defer func() {
		if closeErr := filePart.Close(); closeErr != nil {
			if result == nil {
				result = &SchedulingResult{Err: closeErr}
			} else {
				result = &SchedulingResult{Err: appendErrors(result.Err, closeErr)}
			}
		}
		if result != nil && result.Err != nil {
			// Any error should reset the offset to the known starting offset since we cannot
			// guarantee that data has been written.
			part.SetOffsetStart(offsetStartBefore)
		}
	}()

	getObjectInput := &s3.GetObjectInput{
		Bucket: aws.String(r.s3Config.Bucket),
		Key:    aws.String(remotePath),
		Range:  aws.String(fmt.Sprintf("bytes=%d-%d", part.OffsetStart, part.OffsetStop)),
	}

	resp, err := r.apiClient.GetObject(workCtx, getObjectInput)
	if err != nil {
		if shutdownCtx.Err() != nil {
			result = &SchedulingResult{Reschedule: true}
		} else {
			result = &SchedulingResult{Err: err}
		}
		return
	}
	defer resp.Body.Close()

	requestedBytes := part.OffsetStop - part.OffsetStart + 1
	copiedBytes, copyErr := io.Copy(filePart, resp.Body)
	if copiedBytes > 0 {
		part.SetStarted(true)
		part.SetOffsetStart(part.GetOffsetStart() + copiedBytes)
	}

	if copyErr != nil {
		if shutdownCtx.Err() != nil {
			result = &SchedulingResult{Reschedule: true}
		} else {
			result = &SchedulingResult{Err: copyErr}
		}
		return
	}

	if copiedBytes != requestedBytes {
		result = &SchedulingResult{Err: fmt.Errorf("%w (expected: %d, actual: %d)", ErrPartialPartDownload, requestedBytes, copiedBytes)}
	}
	return
}

const (

	// TODO: Consider whether the following constants should be exposed to the user configuration.

	// targetWorkRequestSegmentPartSize limits part size which behaves as a checkpoint. So when a
	// shutdown or crash occurs, the request will resume from the last completed part. The target
	// size will grow if maxWorkRequestSegments would be exceeded. 100MB is AWS's recommended size
	// before splitting into parts.
	targetWorkRequestSegmentPartSize = 100 * 1024 * 1024
	// 10000 is the maximum number of multipart upload parts in accordance with AWS's
	// recommendation and is commonly listed as the maximum for s3 cloud object storage.
	maxWorkRequestSegments    = 10000
	minWorkRequestSegmentSize = 5 * 1024 * 1024
)

// planSegments determines how to split a transfer of fileSize bytes into work request
// segments, and how many parts each segment is broken into. Segments are the unit of parallelism
// (each is handed to a worker), while parts are the unit of resumption (a segment restarts from its
// last completed part). It returns (1, 1) when segmentation is disabled (FastStartMaxSize <= 0) or
// the file is small enough to fast start. Note that a file at or below FastStartMaxSize is sent as a
// single part, so crossing that threshold by one byte jumps straight to multiple segments and parts.
//
// Segment count aims for FastStartMaxSize bytes per segment, but is bounded by
// minWorkRequestSegmentSize per segment, by availableWorkers (when > 0), and by
// maxWorkRequestSegments. Part count aims for targetWorkRequestSegmentPartSize bytes per part, but
// is bounded so segments*parts stays within maxWorkRequestSegments, which means parts grow larger
// than the target for very large transfers.
//
// For example, with FastStartMaxSize of 1GiB:
//
//	fileSize  availableWorkers  segments  parts   bytes/segment  bytes/part
//	100MiB    any               1         1       100MiB         100MiB
//	1GiB      any               1         1       1GiB           1GiB
//	1GiB+1    unlimited or 8    2         6       512MiB         ~85MiB
//	4GiB      unlimited or 8    4         11      1GiB           ~93MiB
//	100GiB    unlimited         100       11      1GiB           ~93MiB
//	100GiB    8                 8         128     12.5GiB        100MiB
//	1TiB      unlimited         1024      9       1GiB           ~114MiB
//	1TiB      8                 8         1250    128GiB         ~105MiB
//	10TiB     unlimited         10000     1       ~1GiB          ~1GiB
//	10TiB     8                 8         1250    1.25TiB        1GiB
//
// The last two rows show the maxWorkRequestSegments ceiling forcing parts well above the target
// size, which coarsens resumption granularity.
func (r *S3Client) planSegments(fileSize int64, availableWorkers int) (segments int64, parts int32) {
	segments, parts = 1, 1
	fastStartMaxSize := r.config.Policies.FastStartMaxSize
	if fastStartMaxSize <= 0 || fileSize <= fastStartMaxSize {
		return
	}

	// Determine work request segment count.
	targetSegments := (fileSize + fastStartMaxSize - 1) / fastStartMaxSize
	maxSegmentsBySize := fileSize / minWorkRequestSegmentSize
	maxSegmentsByWorker := int64(maxWorkRequestSegments)
	if availableWorkers > 0 {
		maxSegmentsByWorker = int64(availableWorkers)
	}
	segments = max(1, min(targetSegments, maxSegmentsBySize, maxSegmentsByWorker, maxWorkRequestSegments))

	// Determine work request segment part count.
	bytesPerSegment := fileSize / segments
	maxParts := maxWorkRequestSegments / segments
	targetParts := (bytesPerSegment + targetWorkRequestSegmentPartSize - 1) / targetWorkRequestSegmentPartSize
	parts = int32(max(1, min(targetParts, maxParts)))
	return
}

// isWorkSplit reports whether an upload of fileSize bytes may be split into more than one part.
func (r *S3Client) isWorkSplit(fileSize int64) bool {
	// It's safe to call planSegments with availableWorkers=0 since the exact segments and parts do
	// not need to be known, just whether there are more than one. The only time this assumption
	// will fail is when fastStartMaxSize has been reduced and fileSize results in one segment and
	// part. Job builder request submissions wait for a response even on graceful shutdowns so this
	// is not a problem. If FastStartMaxSize is reduced, generateSyncJobWorkRequest_Upload fails the
	// job instead of splitting it without a multipart upload.
	segments, parts := r.planSegments(fileSize, 0)
	return segments*int64(parts) > 1
}
