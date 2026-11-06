package rst

import (
	"context"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
)

// fakeS3Store is an S3 store in memory, with just enough behavior for bucket management. Its pages
// are small, so every loop in s3bucket.go runs more than once.
type fakeS3Store struct {
	buckets map[string]*fakeBucket
	// created records the LocationConstraint of each CreateBucket, "" for none.
	created map[string]string
	// legacyCreate makes CreateBucket of an existing bucket succeed, as AWS does in us-east-1.
	legacyCreate bool
	// taggingErr makes GetBucketTagging of a bucket answer with this code, such as AccessDenied
	// from a policy, or NotImplemented from a store without bucket tagging.
	taggingErr map[string]string
	// forbidden makes HeadBucket of a bucket answer 403, as for a bucket another account owns.
	forbidden map[string]bool
}

type fakeBucket struct {
	region     string
	created    time.Time
	versioning types.BucketVersioningStatus
	tags       map[string]string
	// objects is how many objects the bucket holds. DeleteBucket refuses a bucket that holds any.
	objects int
}

func newFakeS3Store() *fakeS3Store {
	return &fakeS3Store{buckets: map[string]*fakeBucket{}, forbidden: map[string]bool{}, created: map[string]string{}, taggingErr: map[string]string{}}
}

func apiError(code string) error { return &smithy.GenericAPIError{Code: code, Message: code} }

func (f *fakeS3Store) bucket(name *string) (*fakeBucket, error) {
	b, ok := f.buckets[aws.ToString(name)]
	if !ok {
		return nil, apiError("NoSuchBucket")
	}
	return b, nil
}

// page returns the slice of n items that starts at marker, the next marker, and whether more remain.
func page(marker *string, n int, max int32) (int, int, bool) {
	start, _ := strconv.Atoi(aws.ToString(marker))
	end := min(start+int(max), n)
	return start, end, end < n
}

func (f *fakeS3Store) ListBuckets(_ context.Context, in *s3.ListBucketsInput, _ ...func(*s3.Options)) (*s3.ListBucketsOutput, error) {
	out := &s3.ListBucketsOutput{}
	names := []string{}
	for name := range f.buckets {
		names = append(names, name)
	}
	slices.Sort(names)
	slices.Reverse(names) // The store's order must not matter.
	start, end, more := page(in.ContinuationToken, len(names), 2)
	for _, name := range names[start:end] {
		b := f.buckets[name]
		out.Buckets = append(out.Buckets, types.Bucket{Name: aws.String(name), CreationDate: aws.Time(b.created), BucketRegion: aws.String(b.region)})
	}
	if more {
		out.ContinuationToken = aws.String(strconv.Itoa(end))
	}
	return out, nil
}

func (f *fakeS3Store) HeadBucket(_ context.Context, in *s3.HeadBucketInput, _ ...func(*s3.Options)) (*s3.HeadBucketOutput, error) {
	if f.forbidden[aws.ToString(in.Bucket)] {
		return nil, apiError("Forbidden")
	}
	if _, ok := f.buckets[aws.ToString(in.Bucket)]; !ok {
		return nil, apiError("NotFound")
	}
	return &s3.HeadBucketOutput{}, nil
}

func (f *fakeS3Store) CreateBucket(_ context.Context, in *s3.CreateBucketInput, _ ...func(*s3.Options)) (*s3.CreateBucketOutput, error) {
	name := aws.ToString(in.Bucket)
	if _, ok := f.buckets[name]; ok {
		if f.legacyCreate {
			return &s3.CreateBucketOutput{}, nil
		}
		return nil, apiError("BucketAlreadyOwnedByYou")
	}
	region := ""
	if in.CreateBucketConfiguration != nil {
		region = string(in.CreateBucketConfiguration.LocationConstraint)
	}
	f.created[name] = region
	f.buckets[name] = &fakeBucket{region: region, tags: map[string]string{}}
	return &s3.CreateBucketOutput{}, nil
}

func (f *fakeS3Store) DeleteBucket(_ context.Context, in *s3.DeleteBucketInput, _ ...func(*s3.Options)) (*s3.DeleteBucketOutput, error) {
	b, err := f.bucket(in.Bucket)
	if err != nil {
		return nil, err
	}
	if b.objects > 0 {
		return nil, apiError("BucketNotEmpty")
	}
	delete(f.buckets, aws.ToString(in.Bucket))
	return &s3.DeleteBucketOutput{}, nil
}

func (f *fakeS3Store) PutBucketVersioning(_ context.Context, in *s3.PutBucketVersioningInput, _ ...func(*s3.Options)) (*s3.PutBucketVersioningOutput, error) {
	b, err := f.bucket(in.Bucket)
	if err != nil {
		return nil, err
	}
	b.versioning = in.VersioningConfiguration.Status
	return &s3.PutBucketVersioningOutput{}, nil
}

func (f *fakeS3Store) GetBucketTagging(_ context.Context, in *s3.GetBucketTaggingInput, _ ...func(*s3.Options)) (*s3.GetBucketTaggingOutput, error) {
	b, err := f.bucket(in.Bucket)
	if err != nil {
		return nil, err
	}
	if code := f.taggingErr[aws.ToString(in.Bucket)]; code != "" {
		return nil, apiError(code)
	}
	if len(b.tags) == 0 {
		return nil, apiError("NoSuchTagSet")
	}
	out := &s3.GetBucketTaggingOutput{}
	for k, v := range b.tags {
		out.TagSet = append(out.TagSet, types.Tag{Key: aws.String(k), Value: aws.String(v)})
	}
	return out, nil
}

func (f *fakeS3Store) PutBucketTagging(_ context.Context, in *s3.PutBucketTaggingInput, _ ...func(*s3.Options)) (*s3.PutBucketTaggingOutput, error) {
	b, err := f.bucket(in.Bucket)
	if err != nil {
		return nil, err
	}
	if len(in.Tagging.TagSet) == 0 {
		return nil, apiError("MalformedXML")
	}
	b.tags = map[string]string{}
	for _, tag := range in.Tagging.TagSet {
		b.tags[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
	}
	return &s3.PutBucketTaggingOutput{}, nil
}

func (f *fakeS3Store) DeleteBucketTagging(_ context.Context, in *s3.DeleteBucketTaggingInput, _ ...func(*s3.Options)) (*s3.DeleteBucketTaggingOutput, error) {
	b, err := f.bucket(in.Bucket)
	if err != nil {
		return nil, err
	}
	b.tags = map[string]string{}
	return &s3.DeleteBucketTaggingOutput{}, nil
}

// fakeBuckets returns an S3 bucket manager on store, and a function that returns the effective
// configuration of a target in region whose bucket is called name.
func fakeBuckets(store *fakeS3Store, region string) (s3Buckets, func(name string) *flex.RemoteStorageTarget) {
	b := s3Buckets{part: plainS3Part, api: func(context.Context, *flex.RemoteStorageTarget_S3) (s3BucketAPI, error) { return store, nil }}
	in := func(name string) *flex.RemoteStorageTarget {
		return &flex.RemoteStorageTarget{Id: 1, Type: &flex.RemoteStorageTarget_S3_{S3: &flex.RemoteStorageTarget_S3{
			EndpointUrl: "https://s3.example.com", Region: region, Bucket: name, AccessKey: "k", SecretKey: "s",
		}}}
	}
	return b, in
}

func TestS3BucketsCreate(t *testing.T) {
	ctx := context.Background()
	store := newFakeS3Store()
	b, eu := fakeBuckets(store, "eu-1")
	_, us := fakeBuckets(store, "us-east-1")

	require.NoError(t, b.CreateBucket(ctx, eu("eu")))
	require.NoError(t, b.CreateBucket(ctx, us("us")))
	assert.Equal(t, map[string]string{"eu": "eu-1", "us": ""}, store.created,
		"us-east-1 is never sent as a location, because AWS rejects it there")
	require.ErrorIs(t, b.CreateBucket(ctx, eu("eu")), ErrBucketExists)
	store.legacyCreate = true
	require.ErrorIs(t, b.CreateBucket(ctx, us("us")), ErrBucketExists,
		"a store that answers 200 for an existing bucket is still refused")
	require.ErrorContains(t, b.CreateBucket(ctx, eu("")), "names no bucket")
}

func TestS3BucketsCheck(t *testing.T) {
	ctx := context.Background()
	store := newFakeS3Store()
	b, in := fakeBuckets(store, "eu-1")
	require.NoError(t, b.CreateBucket(ctx, in("b")))
	require.NoError(t, b.CheckBucket(ctx, in("b")))

	err := b.CheckBucket(ctx, in("missing"))
	require.ErrorIs(t, err, ErrBucketNotFound)

	store.forbidden["theirs"] = true
	err = b.CheckBucket(ctx, in("theirs"))
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrBucketNotFound, "a bucket the store will not let us use is not reported as missing")
	assert.Empty(t, store.buckets["b"].tags, "a check changes nothing")
}

func TestS3BucketsList(t *testing.T) {
	ctx := context.Background()
	store := newFakeS3Store()
	b, in := fakeBuckets(store, "eu-1")
	for i, name := range []string{"c", "a", "b", "elsewhere", "unknown"} {
		region := "eu-1"
		switch name {
		case "elsewhere":
			region = "us-west-2"
		case "unknown":
			region = ""
		}
		store.buckets[name] = &fakeBucket{region: region, created: time.Unix(int64(i), 0), tags: map[string]string{}}
	}

	buckets, err := b.ListBuckets(ctx, in("ignored"))
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "c", "unknown"}, buckets, "a bucket of another region is left out, and pages are joined")

	store.buckets["east"] = &fakeBucket{region: "us-east-1", tags: map[string]string{}}
	_, east := fakeBuckets(store, "us-east-1")
	buckets, err = b.ListBuckets(ctx, east("ignored"))
	require.NoError(t, err)
	assert.Equal(t, []string{"east", "unknown"}, buckets, "a store filters on its own region")
}

func TestS3BucketsUpdate(t *testing.T) {
	ctx := context.Background()
	store := newFakeS3Store()
	b, in := fakeBuckets(store, "eu-1")
	require.NoError(t, b.CreateBucket(ctx, in("b")))

	require.NoError(t, b.UpdateBucket(ctx, in("b"), BucketChanges{Versioning: beeremote.BucketChanges_ENABLED, SetTags: map[string]string{"a": "1", "b": "2"}}))
	assert.Equal(t, types.BucketVersioningStatusEnabled, store.buckets["b"].versioning)
	assert.Equal(t, map[string]string{"a": "1", "b": "2"}, store.buckets["b"].tags)

	require.NoError(t, b.UpdateBucket(ctx, in("b"), BucketChanges{RemoveTags: []string{"a", "missing"}, SetTags: map[string]string{"c": "3"}}))
	assert.Equal(t, map[string]string{"b": "2", "c": "3"}, store.buckets["b"].tags, "a tag change keeps the tags it does not name")

	require.NoError(t, b.UpdateBucket(ctx, in("b"), BucketChanges{ClearTags: true, SetTags: map[string]string{"d": "4"}}))
	assert.Equal(t, map[string]string{"d": "4"}, store.buckets["b"].tags)

	require.NoError(t, b.UpdateBucket(ctx, in("b"), BucketChanges{RemoveTags: []string{"d"}}), "an empty tag set is removed, not written")
	assert.Empty(t, store.buckets["b"].tags)

	require.NoError(t, b.UpdateBucket(ctx, in("b"), BucketChanges{Versioning: beeremote.BucketChanges_SUSPENDED}))
	assert.Equal(t, types.BucketVersioningStatusSuspended, store.buckets["b"].versioning)

	require.Error(t, b.UpdateBucket(ctx, in("b"), BucketChanges{Versioning: beeremote.BucketChanges_UNVERSIONED}))
	require.ErrorIs(t, b.UpdateBucket(ctx, in("missing"), BucketChanges{Versioning: beeremote.BucketChanges_ENABLED}), ErrBucketNotFound)
}

// TestS3BucketsTagsThatCannotBeRead checks how a tag change treats a tag set it cannot read. A
// store without bucket tagging holds no tags, so the change starts from an empty set. A bucket
// whose tags the store refuses to show fails the change, because writing would drop its tags.
func TestS3BucketsTagsThatCannotBeRead(t *testing.T) {
	ctx := context.Background()
	store := newFakeS3Store()
	b, in := fakeBuckets(store, "eu-1")
	for _, name := range []string{"denied", "untaggable"} {
		require.NoError(t, b.CreateBucket(ctx, in(name)))
	}
	store.taggingErr["denied"] = "AccessDenied"
	store.taggingErr["untaggable"] = "NotImplemented"

	require.NoError(t, b.UpdateBucket(ctx, in("untaggable"), BucketChanges{SetTags: map[string]string{"a": "1"}}))
	require.ErrorContains(t, b.UpdateBucket(ctx, in("denied"), BucketChanges{SetTags: map[string]string{"a": "1"}}), "unable to read the tags")
	require.NoError(t, b.UpdateBucket(ctx, in("denied"), BucketChanges{ClearTags: true, SetTags: map[string]string{"a": "1"}}),
		"a change that replaces every tag does not read them")
}

// TestS3BucketsDelete checks the delete Remote uses to undo a failed create.
func TestS3BucketsDelete(t *testing.T) {
	ctx := context.Background()
	store := newFakeS3Store()
	b, in := fakeBuckets(store, "eu-1")
	bucketIn := in("b")
	require.NoError(t, b.CreateBucket(ctx, bucketIn))
	store.buckets["b"].objects = 1
	require.ErrorIs(t, b.DeleteBucket(ctx, bucketIn), ErrBucketNotEmpty)

	store.buckets["b"].objects = 0
	require.NoError(t, b.DeleteBucket(ctx, bucketIn))
	require.ErrorIs(t, b.CheckBucket(ctx, bucketIn), ErrBucketNotFound)
	require.ErrorIs(t, b.DeleteBucket(ctx, bucketIn), ErrBucketNotFound)
}

func TestS3BucketsUsesBucket(t *testing.T) {
	b, in := fakeBuckets(newFakeS3Store(), "eu-1")
	store := in("b")
	target := func(endpoint, bucket string) *flex.RemoteStorageTarget {
		return &flex.RemoteStorageTarget{Id: 2, Type: &flex.RemoteStorageTarget_S3_{S3: &flex.RemoteStorageTarget_S3{EndpointUrl: endpoint, Bucket: bucket}}}
	}
	assert.True(t, b.UsesBucket(store, target("https://s3.example.com", "b")))
	assert.False(t, b.UsesBucket(store, target("https://s3.example.com", "c")))
	assert.False(t, b.UsesBucket(store, target("https://other.example.com", "b")), "a target that overrides the endpoint uses another store")

	// Endpoints that are written differently but reach the same store.
	for _, endpoint := range []string{
		"https://s3.example.com/",
		"https://S3.Example.com",
		"https://s3.example.com:443",
		"https://b.s3.example.com",
		"https://B.S3.example.com",
	} {
		assert.True(t, b.UsesBucket(store, target(endpoint, "b")), endpoint)
	}
	// Endpoints that reach another store.
	for _, endpoint := range []string{
		"http://s3.example.com",
		"https://s3.example.com:9000",
		"https://s3.example.com/prefix",
		"https://c.s3.example.com",
	} {
		assert.False(t, b.UsesBucket(store, target(endpoint, "b")), endpoint)
	}
	assert.True(t, b.UsesBucket(store, target("://bad", "b")), "a target whose store cannot be known is taken to use the bucket")
	assert.False(t, b.UsesBucket(store, &flex.RemoteStorageTarget{Id: 3, Type: &flex.RemoteStorageTarget_Mock{Mock: "b"}}),
		"a type without an S3 part keeps no objects in an S3 bucket")

	xts, ok := TargetTypeByName("xtreemstore")
	require.True(t, ok)
	xtsTarget := func(endpoint, bucket string) *flex.RemoteStorageTarget {
		return &flex.RemoteStorageTarget{Type: &flex.RemoteStorageTarget_Xtreemstore{Xtreemstore: &flex.RemoteStorageTarget_XtreemStore{S3: &flex.RemoteStorageTarget_S3{EndpointUrl: endpoint, Bucket: bucket}}}}
	}
	xtsStore := xtsTarget("https://xts", "tape")
	assert.True(t, xts.Buckets().UsesBucket(xtsStore, xtsTarget("https://xts", "tape")), "xtreemstore manages buckets through its own S3 part")
	assert.True(t, xts.Buckets().UsesBucket(xtsStore, target("https://xts", "tape")), "an S3 target can use the store of an xtreemstore target")
	assert.True(t, b.UsesBucket(store, xtsTarget("https://s3.example.com", "b")), "an xtreemstore target can use the store of an S3 target")
	setting, ok := BucketSettingOf(xts)
	require.True(t, ok)
	assert.Equal(t, "bucket", setting.Key)
}
