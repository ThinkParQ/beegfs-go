package rst

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-go/common/filesystem"
	"github.com/thinkparq/protobuf/go/flex"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// replyWithRegion returns a smithy reply error with status code and, when region is not "", the
// x-amz-bucket-region header.
func replyWithRegion(code int, region string) *smithyhttp.ResponseError {
	header := http.Header{}
	if region != "" {
		header.Set("X-Amz-Bucket-Region", region)
	}
	return &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: code, Header: header}},
		Err:      errors.New("store refused the request"),
	}
}

func TestBucketRegionHint(t *testing.T) {
	cause := errors.New("store refused the request")
	for name, tc := range map[string]struct {
		err      error
		wantHint bool
	}{
		"a 301 that names another region":         {err: &awshttp.ResponseError{ResponseError: replyWithRegion(301, "eu-west-1")}, wantHint: true},
		"a bare smithy reply that names another":  {err: replyWithRegion(400, "eu-west-1"), wantHint: true},
		"a wrapped reply that names another":      {err: fmt.Errorf("head bucket: %w", &awshttp.ResponseError{ResponseError: replyWithRegion(301, "eu-west-1")}), wantHint: true},
		"the header names the signed region":      {err: &awshttp.ResponseError{ResponseError: replyWithRegion(403, "us-east-1")}},
		"no header":                               {err: &awshttp.ResponseError{ResponseError: replyWithRegion(404, "")}},
		"a blank header":                          {err: &awshttp.ResponseError{ResponseError: replyWithRegion(301, "   ")}},
		"an aws reply without its smithy reply":   {err: &awshttp.ResponseError{}},
		"a smithy reply without a response":       {err: &smithyhttp.ResponseError{Err: cause}},
		"a response without its http response":    {err: &smithyhttp.ResponseError{Response: &smithyhttp.Response{}, Err: cause}},
		"a connection error has no reply to read": {err: cause},
		"no error": {err: nil},
	} {
		t.Run(name, func(t *testing.T) {
			got := bucketRegionHint(tc.err, "archive", "us-east-1")
			if !tc.wantHint {
				assert.Equal(t, tc.err, got, "the error is returned unchanged")
				return
			}
			assert.ErrorContains(t, got, "bucket archive is in eu-west-1, but the target signs requests for us-east-1 (hint: set --region=eu-west-1)")
			assert.ErrorIs(t, got, tc.err, "the original error is still in the chain")
		})
	}
}

// TestCheckBucketRegionHint runs CheckBucket through the real SDK against a store that refuses a
// bucket in another region, as AWS does, so the test also shows the SDK's error carries the header.
func TestCheckBucketRegionHint(t *testing.T) {
	for name, tc := range map[string]struct {
		status   int
		region   string
		wantHint bool
	}{
		"a bucket in another region names it":  {status: http.StatusMovedPermanently, region: "eu-west-1", wantHint: true},
		"a missing bucket names nothing extra": {status: http.StatusNotFound},
		"a bucket in the signed region passes": {status: http.StatusOK, region: "us-east-1"},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodHead, r.Method)
				if tc.region != "" {
					w.Header().Set("X-Amz-Bucket-Region", tc.region)
				}
				w.WriteHeader(tc.status)
			}))
			defer server.Close()

			s3 := s3Connection()
			s3.SetEndpointUrl(server.URL)
			s3.SetBucket("archive")
			target := &flex.RemoteStorageTarget{Id: 1, Type: &flex.RemoteStorageTarget_S3_{S3: s3}}
			err := newS3Buckets(plainS3Part).CheckBucket(context.Background(), target)
			switch {
			case tc.status == http.StatusOK:
				require.NoError(t, err)
			case tc.wantHint:
				require.ErrorContains(t, err, "hint: set --region=eu-west-1")
			default:
				require.Error(t, err)
				assert.NotContains(t, err.Error(), "hint: set --region")
				assert.ErrorIs(t, err, ErrBucketNotFound)
			}
		})
	}
}

func TestOverlayInheritsUnavailable(t *testing.T) {
	since := timestamppb.Now()
	backend := &flex.RemoteStorageTarget{Name: "site", Type: &flex.RemoteStorageTarget_S3_{S3: s3Connection()},
		Unavailable: &flex.RSTUnavailable{Message: "maintenance", Since: since}}
	target := &flex.RemoteStorageTarget{Id: 1, Backend: "site", Type: &flex.RemoteStorageTarget_S3_{S3: &flex.RemoteStorageTarget_S3{Bucket: "b"}}}

	effective, err := Overlay(backend, target)
	require.NoError(t, err)
	assert.Equal(t, "backend site: maintenance", effective.GetUnavailable().GetMessage())
	assert.True(t, effective.GetUnavailable().GetSince().AsTime().Equal(since.AsTime()))
	assert.False(t, target.HasUnavailable(), "the target's definition is not changed")

	target.SetUnavailable(&flex.RSTUnavailable{Message: "own note"})
	effective, err = Overlay(backend, target)
	require.NoError(t, err)
	assert.Equal(t, "own note", effective.GetUnavailable().GetMessage(), "a target's own state wins")

	backend.ClearUnavailable()
	target.ClearUnavailable()
	effective, err = Overlay(backend, target)
	require.NoError(t, err)
	assert.False(t, effective.HasUnavailable())
}

func TestBackendUnavailable(t *testing.T) {
	backend := &flex.RemoteStorageTarget{Name: "site", Type: &flex.RemoteStorageTarget_S3_{S3: s3Connection()}}
	_, unavailable := BackendUnavailable(backend)
	assert.False(t, unavailable)

	backend.SetUnavailable(&flex.RSTUnavailable{Message: "maintenance"})
	reason, unavailable := BackendUnavailable(backend)
	assert.True(t, unavailable)
	assert.Equal(t, "maintenance", reason)

	backend.GetS3().SetRegion("")
	reason, unavailable = BackendUnavailable(backend)
	assert.True(t, unavailable)
	assert.Contains(t, reason, "cannot be set up: ", "a backend that fails its checks wins over an admin's note")
	assert.Contains(t, reason, "must set region")
}

func TestCheckStoredTarget(t *testing.T) {
	ctx := context.Background()
	mp := filesystem.NewMockFS()
	backend := &flex.RemoteStorageTarget{Name: "site", Type: &flex.RemoteStorageTarget_S3_{S3: s3Connection()}}
	definition := &flex.RemoteStorageTarget{Id: 1, Name: "t", Backend: "site", Type: &flex.RemoteStorageTarget_S3_{S3: &flex.RemoteStorageTarget_S3{Bucket: "b"}}}
	effective, err := Overlay(backend, definition)
	require.NoError(t, err)
	effective.SetBackend("")
	require.NoError(t, CheckStoredTarget(ctx, definition, backend, effective, mp, DefaultStateRoot))

	broken := &flex.RemoteStorageTarget{Name: "site", Type: &flex.RemoteStorageTarget_S3_{S3: s3Connection()}}
	broken.GetS3().SetRegion("")
	err = CheckStoredTarget(ctx, definition, broken, effective, mp, DefaultStateRoot)
	require.ErrorContains(t, err, "backend site: ", "a broken backend is named, because fixing it fixes every target")

	standalone := &flex.RemoteStorageTarget{Id: 2, Name: "u", Type: &flex.RemoteStorageTarget_S3_{S3: &flex.RemoteStorageTarget_S3{
		EndpointUrl: "https://s3.example.com", Bucket: "b", AccessKey: "k", SecretKey: "s"}}}
	err = CheckStoredTarget(ctx, standalone, nil, standalone, mp, DefaultStateRoot)
	require.ErrorContains(t, err, "region", "a target without a backend sets its whole connection")
}

// TestVerifyTarget runs the verify against a fake store: ListBuckets for the connection, then
// HeadBucket for the bucket.
func TestVerifyTarget(t *testing.T) {
	ctx := context.Background()
	mp := filesystem.NewMockFS()
	bucketStatus := http.StatusOK
	requests := []string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.Method+" "+r.URL.Path)
		if r.URL.Path == "/" {
			w.WriteHeader(http.StatusOK)
			fmt.Fprint(w, s3ListBucketsBody)
			return
		}
		w.WriteHeader(bucketStatus)
	}))
	defer server.Close()
	s3 := s3Connection()
	s3.SetEndpointUrl(server.URL)
	s3.SetBucket("b")
	target := &flex.RemoteStorageTarget{Id: 1, Name: "t", Type: &flex.RemoteStorageTarget_S3_{S3: s3}}

	_, err := VerifyTarget(ctx, target, nil, target, mp, DefaultStateRoot, true)
	require.NoError(t, err)
	assert.Equal(t, []string{"GET /", "HEAD /b"}, requests, "the connection, then the bucket")

	requests = nil
	_, err = VerifyTarget(ctx, target, nil, target, mp, DefaultStateRoot, false)
	require.NoError(t, err)
	assert.Equal(t, []string{"GET /"}, requests, "a create checks no bucket, because its bucket step does")

	bucketStatus = http.StatusNotFound
	_, err = VerifyTarget(ctx, target, nil, target, mp, DefaultStateRoot, true)
	require.ErrorIs(t, err, ErrBucketNotFound)

	requests = nil
	noRegion := &flex.RemoteStorageTarget{Id: 1, Name: "t", Type: &flex.RemoteStorageTarget_S3_{S3: &flex.RemoteStorageTarget_S3{
		EndpointUrl: server.URL, Bucket: "b", AccessKey: "k", SecretKey: "s"}}}
	_, err = VerifyTarget(ctx, noRegion, nil, noRegion, mp, DefaultStateRoot, true)
	require.ErrorContains(t, err, "region")
	assert.Empty(t, requests, "a target that fails its checks is never sent to the store")
}

func TestUnavailableError(t *testing.T) {
	err := fmt.Errorf("rejecting job because %w", &UnavailableError{ID: 3, Name: "archive", Reason: "maintenance"})
	assert.ErrorIs(t, err, ErrRSTUnavailable)
	assert.Equal(t, "rejecting job because remote target 3 (archive) is unavailable: maintenance", err.Error())
	st, ok := status.FromError(err)
	require.True(t, ok, "the gRPC status is found through the wrap")
	assert.Equal(t, codes.FailedPrecondition, st.Code())
	assert.Equal(t, "remote target 3", TargetLabel(3, ""))
}

func TestMarkUnavailable(t *testing.T) {
	config := &flex.RemoteStorageTarget{Id: 1, Type: &flex.RemoteStorageTarget_S3_{S3: s3Connection()}}
	marked := MarkUnavailable(config, "not verified: down")
	assert.Equal(t, "not verified: down", marked.GetUnavailable().GetMessage())
	assert.True(t, marked.GetUnavailable().HasSince())
	assert.False(t, config.HasUnavailable(), "the caller's config is not changed")
}
