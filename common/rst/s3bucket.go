package rst

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
)

// regionWithoutLocationConstraint is the region CreateBucket sends no LocationConstraint for (see
// the CreateBucket fact below). It is not a default region: every S3 target sets its own.
const regionWithoutLocationConstraint = "us-east-1"

// This file implements BucketManager for S3 and every type that embeds an S3 part, such as
// xtreemstore (see bucket.go).
//
// Facts about S3 that it relies on:
//   - ListBuckets returns the buckets of every region of the account. A client for one region
//     cannot use a bucket of another, so buckets whose reported region differs from the store's
//     are left out. A store that reports no region shows every bucket.
//   - CreateBucket takes the bucket's region as LocationConstraint. Without one, AWS creates the
//     bucket in us-east-1. AWS rejects us-east-1 itself as a LocationConstraint
//     (InvalidLocationConstraint), because that region existed before the parameter did. So
//     CreateBucket sends no LocationConstraint for us-east-1 (regionWithoutLocationConstraint),
//     and sends the region otherwise.
//   - Some S3-compatible stores check a LocationConstraint against their own location names, such
//     as zonegroups. Such a store may still accept a region it does not know in a request's
//     signature. A target with that region then works for every request but CreateBucket, which
//     fails with the store's error. Using us-east-1 as the region, or creating the bucket outside
//     BeeGFS and adopting it, avoids the LocationConstraint.
//   - In us-east-1, CreateBucket of a bucket the caller already owns succeeds (200 OK) instead of
//     answering BucketAlreadyOwnedByYou. So CreateBucket checks with HeadBucket first, or a create
//     would quietly apply its settings to an existing bucket.
//   - HeadBucket answers 404 (NotFound) for a missing bucket, and 403 for a bucket the caller may
//     not use, such as one another account owns.
//   - Versioning cannot be turned off once enabled, only suspended.
//   - PutBucketTagging replaces the whole tag set, so a change reads the set first. An empty set
//     cannot be written; DeleteBucketTagging removes it instead.
//   - DeleteBucket refuses a bucket that holds objects, old versions or delete markers
//     (BucketNotEmpty).

// s3BucketAPI is the part of the S3 client that bucket management uses. *s3.Client implements it.
// Tests implement it in memory.
type s3BucketAPI interface {
	ListBuckets(context.Context, *s3.ListBucketsInput, ...func(*s3.Options)) (*s3.ListBucketsOutput, error)
	HeadBucket(context.Context, *s3.HeadBucketInput, ...func(*s3.Options)) (*s3.HeadBucketOutput, error)
	CreateBucket(context.Context, *s3.CreateBucketInput, ...func(*s3.Options)) (*s3.CreateBucketOutput, error)
	DeleteBucket(context.Context, *s3.DeleteBucketInput, ...func(*s3.Options)) (*s3.DeleteBucketOutput, error)
	PutBucketVersioning(context.Context, *s3.PutBucketVersioningInput, ...func(*s3.Options)) (*s3.PutBucketVersioningOutput, error)
	GetBucketTagging(context.Context, *s3.GetBucketTaggingInput, ...func(*s3.Options)) (*s3.GetBucketTaggingOutput, error)
	PutBucketTagging(context.Context, *s3.PutBucketTaggingInput, ...func(*s3.Options)) (*s3.PutBucketTaggingOutput, error)
	DeleteBucketTagging(context.Context, *s3.DeleteBucketTaggingInput, ...func(*s3.Options)) (*s3.DeleteBucketTaggingOutput, error)
}

// s3Buckets manages the buckets of an S3 store. part finds the S3 part of a config, as it does for
// s3TargetType. api builds the client for an S3 part. It is newS3AWSClient, and tests replace it.
type s3Buckets struct {
	part s3PartFunc
	api  func(ctx context.Context, s3Config *flex.RemoteStorageTarget_S3) (s3BucketAPI, error)
}

var _ BucketManager = s3Buckets{}

func newS3Buckets(part s3PartFunc) s3Buckets {
	return s3Buckets{part: part, api: func(ctx context.Context, s3Config *flex.RemoteStorageTarget_S3) (s3BucketAPI, error) {
		return newS3AWSClient(ctx, s3Config)
	}}
}

// bucketClient returns the client for store's S3 part, and the part. A part that names no bucket
// is an error, because every method that calls it works on that bucket.
func (b s3Buckets) bucketClient(ctx context.Context, store *flex.RemoteStorageTarget) (s3BucketAPI, *flex.RemoteStorageTarget_S3, error) {
	s3Config := b.part(store, false)
	if s3Config.GetBucket() == "" {
		return nil, nil, errors.New("the target names no bucket")
	}
	api, err := b.api(ctx, s3Config)
	return api, s3Config, err
}

// UsesBucket compares the store as well as the bucket name, because two stores can each have a
// bucket of the same name. target may be of any type that holds an S3 part, not only store's type.
// An xtreemstore target can keep its objects in the store of an S3 target, for example. The rules:
//   - A target of a type without an S3 part never uses the bucket.
//   - A target whose bucket has another name never uses it.
//   - Otherwise the target uses the bucket when s3StoreOf gives the same store for target and
//     store.
//   - When either endpoint cannot be parsed, the target is taken to use the bucket. A caller that
//     looks for unused buckets then leaves the bucket alone.
func (b s3Buckets) UsesBucket(store, target *flex.RemoteStorageTarget) bool {
	storeS3 := b.part(store, false)
	name := storeS3.GetBucket()
	targetS3, ok := s3PartOf(target)
	if !ok || targetS3.GetBucket() != name {
		return false
	}
	targetKey, targetErr := s3StoreOf(targetS3.GetEndpointUrl(), name)
	storeKey, storeErr := s3StoreOf(storeS3.GetEndpointUrl(), name)
	if targetErr != nil || storeErr != nil {
		return true
	}
	return targetKey == storeKey
}

// s3PartOf returns the S3 part of config, for config of any type that holds one: s3, and every type
// that extends s3TargetType. It returns false for any other type.
func s3PartOf(config *flex.RemoteStorageTarget) (*flex.RemoteStorageTarget_S3, bool) {
	t, ok := TargetTypeOf(config)
	if !ok {
		return nil, false
	}
	embedder, ok := t.(interface {
		s3Part(*flex.RemoteStorageTarget) *flex.RemoteStorageTarget_S3
	})
	if !ok {
		return nil, false
	}
	part := embedder.s3Part(config)
	return part, part != nil
}

// s3StoreOf returns a key for the store an S3 endpoint URL reaches. Two endpoints that reach the
// same store get the same key, even when they are written differently. bucket is the bucket the
// endpoint is used with. The key ignores what does not change
// the store:
//   - The case of the host.
//   - A default port, given or not: 80 for http and 443 for https.
//   - A trailing slash on the path.
//   - The bucket as the first label of the host. newS3AWSClient then uses virtual-hosted style, so
//     the rest of the host is the store (see s3VirtualHosted).
//
// The scheme stays part of the key only through its port, so http://h:443 and https://h are the
// same store. An endpoint without a host is an error.
func s3StoreOf(endpoint string, bucket string) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", err
	}
	host := strings.ToLower(u.Hostname())
	if host == "" {
		return "", fmt.Errorf("endpoint %q has no host", endpoint)
	}
	if s3VirtualHosted(host, bucket) {
		host = strings.TrimPrefix(host, bucket+".")
	}
	port := u.Port()
	if port == "" {
		switch strings.ToLower(u.Scheme) {
		case "http":
			port = "80"
		case "https":
			port = "443"
		}
	}
	return net.JoinHostPort(host, port) + strings.TrimRight(u.Path, "/"), nil
}

func (b s3Buckets) ListBuckets(ctx context.Context, store *flex.RemoteStorageTarget) ([]string, error) {
	s3Config := b.part(store, false)
	api, err := b.api(ctx, s3Config)
	if err != nil {
		return nil, err
	}
	storeRegion := s3Config.GetRegion()
	buckets := []string{}
	input := &s3.ListBucketsInput{}
	for {
		out, err := api.ListBuckets(ctx, input)
		if err != nil {
			return nil, fmt.Errorf("unable to list buckets: %w", err)
		}
		for _, bucket := range out.Buckets {
			if region := aws.ToString(bucket.BucketRegion); region != "" && region != storeRegion {
				continue
			}
			buckets = append(buckets, aws.ToString(bucket.Name))
		}
		if aws.ToString(out.ContinuationToken) == "" {
			break
		}
		input.ContinuationToken = out.ContinuationToken
	}
	slices.Sort(buckets)
	return buckets, nil
}

func (b s3Buckets) CheckBucket(ctx context.Context, store *flex.RemoteStorageTarget) error {
	api, s3Config, err := b.bucketClient(ctx, store)
	if err != nil {
		return err
	}
	name := s3Config.GetBucket()
	if _, err := api.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(name)}); err != nil {
		return bucketError(bucketRegionHint(err, name, s3Config.GetRegion()), "unable to use bucket %q", name)
	}
	return nil
}

// bucketRegionHint names the region to set when a store refused a request to bucket because it was
// signed for the wrong region. A store that checks the region refuses such a request. AWS refuses
// it for every bucket outside the signed region, with a 301 or AuthorizationHeaderMalformed, and
// its reply carries the bucket's real region in the x-amz-bucket-region header. Its inputs:
//   - err: the error of the refused request.
//   - bucket: the bucket's name, for the message.
//   - signedRegion: the region the client signed the request for.
//
// It returns err unchanged unless all of these hold:
//   - err is a reply from the store, as an awshttp.ResponseError or a smithyhttp.ResponseError. A
//     connection error has no reply to read.
//   - The reply and its HTTP response are both present. Each is a pointer the SDK may leave nil,
//     so each is checked before it is read.
//   - The x-amz-bucket-region header is present and not blank.
//   - That region differs from signedRegion. A match means the region is not the problem.
//
// Then it wraps err with a hint that names the region, so errors.Is and the store's error code
// still find the original error. It never contacts the store and never changes a configuration.
func bucketRegionHint(err error, bucket string, signedRegion string) error {
	response := replyOf(err)
	if response == nil {
		return err
	}
	region := strings.TrimSpace(response.Header.Get("X-Amz-Bucket-Region"))
	if region == "" || region == signedRegion {
		return err
	}
	return fmt.Errorf("bucket %s is in %s, but the target signs requests for %s (hint: set --region=%s): %w", bucket, region, signedRegion, region, err)
}

// replyOf returns the HTTP response of the store's reply in err, or nil when err holds none. The
// SDK wraps a reply in an awshttp.ResponseError, which embeds a smithyhttp.ResponseError. Either
// may be found alone in a chain, and any pointer on the way may be nil.
func replyOf(err error) *http.Response {
	var smithyReply *smithyhttp.ResponseError
	var awsReply *awshttp.ResponseError
	switch {
	case errors.As(err, &awsReply) && awsReply != nil:
		smithyReply = awsReply.ResponseError
	case errors.As(err, &smithyReply):
	}
	if smithyReply == nil || smithyReply.Response == nil {
		return nil
	}
	return smithyReply.Response.Response
}

// readBucketTags returns the tags of the bucket called name. Two answers mean an empty set:
//   - NoSuchTagSet, from a bucket without tags.
//   - NotImplemented, from a store without bucket tagging. Such a store cannot hold tags.
func readBucketTags(ctx context.Context, api s3BucketAPI, name string) (map[string]string, error) {
	out, err := api.GetBucketTagging(ctx, &s3.GetBucketTaggingInput{Bucket: aws.String(name)})
	if code := errorCode(err); code == "NoSuchTagSet" || code == "NotImplemented" {
		return map[string]string{}, nil
	}
	if err != nil {
		return nil, bucketError(err, "unable to read the tags of bucket %q", name)
	}
	tags := make(map[string]string, len(out.TagSet))
	for _, tag := range out.TagSet {
		tags[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
	}
	return tags, nil
}

func (b s3Buckets) CreateBucket(ctx context.Context, store *flex.RemoteStorageTarget) error {
	api, s3Config, err := b.bucketClient(ctx, store)
	if err != nil {
		return err
	}
	name, region := s3Config.GetBucket(), s3Config.GetRegion()
	// HeadBucket succeeds only when the bucket exists and the caller may use it. A bucket someone
	// else owns answers 403, and is left to CreateBucket to refuse.
	if _, err := api.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(name)}); err == nil {
		return fmt.Errorf("unable to create bucket %q: %w", name, ErrBucketExists)
	}
	input := &s3.CreateBucketInput{Bucket: aws.String(name)}
	if region != regionWithoutLocationConstraint {
		input.CreateBucketConfiguration = &types.CreateBucketConfiguration{LocationConstraint: types.BucketLocationConstraint(region)}
	}
	if _, err := api.CreateBucket(ctx, input); err != nil {
		return bucketError(err, "unable to create bucket %q", name)
	}
	return nil
}

func (b s3Buckets) UpdateBucket(ctx context.Context, store *flex.RemoteStorageTarget, changes BucketChanges) error {
	api, s3Config, err := b.bucketClient(ctx, store)
	if err != nil {
		return err
	}
	name := s3Config.GetBucket()
	switch changes.Versioning {
	case beeremote.BucketChanges_UNKNOWN:
	case beeremote.BucketChanges_ENABLED, beeremote.BucketChanges_SUSPENDED:
		status := types.BucketVersioningStatusEnabled
		if changes.Versioning == beeremote.BucketChanges_SUSPENDED {
			status = types.BucketVersioningStatusSuspended
		}
		if _, err := api.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
			Bucket:                  aws.String(name),
			VersioningConfiguration: &types.VersioningConfiguration{Status: status},
		}); err != nil {
			return bucketError(err, "unable to change the versioning of bucket %q", name)
		}
	default:
		return fmt.Errorf("versioning can only be enabled or suspended, not set to %s", changes.Versioning)
	}

	if !changes.RemovesTags() && len(changes.SetTags) == 0 {
		return nil
	}
	tags := map[string]string{}
	if !changes.ClearTags {
		if tags, err = readBucketTags(ctx, api, name); err != nil {
			return err
		}
	}
	for _, key := range changes.RemoveTags {
		delete(tags, key)
	}
	maps.Copy(tags, changes.SetTags)
	if len(tags) == 0 {
		if _, err := api.DeleteBucketTagging(ctx, &s3.DeleteBucketTaggingInput{Bucket: aws.String(name)}); err != nil {
			return bucketError(err, "unable to remove the tags of bucket %q", name)
		}
		return nil
	}
	tagSet := []types.Tag{}
	for _, key := range slices.Sorted(maps.Keys(tags)) {
		tagSet = append(tagSet, types.Tag{Key: aws.String(key), Value: aws.String(tags[key])})
	}
	if _, err := api.PutBucketTagging(ctx, &s3.PutBucketTaggingInput{Bucket: aws.String(name), Tagging: &types.Tagging{TagSet: tagSet}}); err != nil {
		return bucketError(err, "unable to change the tags of bucket %q", name)
	}
	return nil
}

func (b s3Buckets) DeleteBucket(ctx context.Context, store *flex.RemoteStorageTarget) error {
	api, s3Config, err := b.bucketClient(ctx, store)
	if err != nil {
		return err
	}
	name := s3Config.GetBucket()
	if _, err := api.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(name)}); err != nil {
		return bucketError(err, "unable to delete bucket %q", name)
	}
	return nil
}

// errorCode returns the S3 error code of err, or "" when err has none.
func errorCode(err error) string {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		return apiErr.ErrorCode()
	}
	return ""
}

// bucketError wraps err with a message, and with the bucket error that matches its S3 code, so
// Remote can answer with the right status:
//   - NoSuchBucket, or NotFound from HeadBucket: ErrBucketNotFound.
//   - BucketAlreadyExists or BucketAlreadyOwnedByYou: ErrBucketExists.
//   - BucketNotEmpty: ErrBucketNotEmpty.
func bucketError(err error, format string, args ...any) error {
	var kind error
	switch errorCode(err) {
	case "NoSuchBucket", "NotFound":
		kind = ErrBucketNotFound
	case "BucketAlreadyExists", "BucketAlreadyOwnedByYou":
		kind = ErrBucketExists
	case "BucketNotEmpty":
		kind = ErrBucketNotEmpty
	}
	message := fmt.Sprintf(format, args...)
	if kind != nil {
		return fmt.Errorf("%s: %w: %w", message, kind, err)
	}
	return fmt.Errorf("%s: %w", message, err)
}
