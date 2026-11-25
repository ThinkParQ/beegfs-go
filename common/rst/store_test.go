package rst

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-go/common/filesystem"
	"github.com/thinkparq/protobuf/go/flex"
)

// ProviderMap is a fixed set of providers keyed by RST ID, for tests that run the job builder
// without a ClientStore. It never changes after it is built, so it needs no lock.
type ProviderMap map[uint32]Provider

func (m ProviderMap) Get(id uint32) (Provider, bool) {
	p, ok := m[id]
	return p, ok
}

func s3Config(id uint32, bucket string) *flex.RemoteStorageTarget {
	return &flex.RemoteStorageTarget{
		Id: id,
		Type: &flex.RemoteStorageTarget_S3_{
			S3: &flex.RemoteStorageTarget_S3{
				Bucket:      bucket,
				EndpointUrl: "https://url",
				Region:      "us-east-1",
			},
		},
	}
}

func TestUpdateConfig(t *testing.T) {
	ctx := context.Background()
	store := NewClientStore(filesystem.NewMockFS())

	require.NoError(t, store.UpdateConfig(ctx, []*flex.RemoteStorageTarget{s3Config(1, "a"), s3Config(2, "b")}, DefaultStateRoot))
	one, ok := store.Get(1)
	require.True(t, ok)
	two, ok := store.Get(2)
	require.True(t, ok)
	builder, ok := store.Get(JobBuilderRstId)
	require.True(t, ok)

	// s3Config sets no Policies, and New adds an empty one. So this also checks that the store
	// compares with the same default (NormalizeConfig), or every push would rebuild the provider.
	t.Run("an unchanged set keeps every provider", func(t *testing.T) {
		set := []*flex.RemoteStorageTarget{s3Config(1, "a"), s3Config(2, "b")}
		require.NoError(t, store.UpdateConfig(ctx, set, DefaultStateRoot))
		got, _ := store.Get(1)
		assert.Same(t, one, got)
		got, _ = store.Get(2)
		assert.Same(t, two, got)
		assert.Nil(t, set[0].Policies, "the caller's config must not be modified")
	})

	t.Run("a changed target is rebuilt, the others are kept", func(t *testing.T) {
		require.NoError(t, store.UpdateConfig(ctx, []*flex.RemoteStorageTarget{s3Config(1, "a"), s3Config(2, "b-changed")}, DefaultStateRoot))
		got, _ := store.Get(1)
		assert.Same(t, one, got)
		got, _ = store.Get(2)
		assert.NotSame(t, two, got)
		two = got
		assert.Equal(t, "b-changed", store.All()[1].GetS3().GetBucket())
	})

	t.Run("targets are added and removed", func(t *testing.T) {
		require.NoError(t, store.UpdateConfig(ctx, []*flex.RemoteStorageTarget{s3Config(2, "b-changed"), s3Config(3, "c")}, DefaultStateRoot))
		_, ok := store.Get(1)
		assert.False(t, ok)
		got, _ := store.Get(2)
		assert.Same(t, two, got)
		_, ok = store.Get(3)
		assert.True(t, ok)
		ids := []uint32{}
		for _, c := range store.All() {
			ids = append(ids, c.GetId())
		}
		assert.Equal(t, []uint32{2, 3}, ids)
	})

	t.Run("the job builder is kept and sees the current set", func(t *testing.T) {
		got, ok := store.Get(JobBuilderRstId)
		require.True(t, ok)
		assert.Same(t, builder, got)
		jb := got.(*JobBuilderClient)
		_, ok = jb.providers.Get(3)
		assert.True(t, ok)
		_, ok = jb.providers.Get(1)
		assert.False(t, ok)
	})

	t.Run("an invalid set leaves the store unchanged", func(t *testing.T) {
		before := store.All()
		assert.Error(t, store.UpdateConfig(ctx, []*flex.RemoteStorageTarget{s3Config(2, "x"), s3Config(2, "y")}, DefaultStateRoot))
		assert.Error(t, store.UpdateConfig(ctx, []*flex.RemoteStorageTarget{s3Config(JobBuilderRstId, "x")}, DefaultStateRoot))
		assert.Equal(t, before, store.All())
		got, _ := store.Get(2)
		assert.Same(t, two, got)
	})

	t.Run("a target that cannot be built is held unavailable, and the others are kept", func(t *testing.T) {
		noRegion := s3Config(4, "d")
		noRegion.GetS3().SetRegion("")
		set := []*flex.RemoteStorageTarget{s3Config(2, "b-changed"), s3Config(3, "c"), noRegion}
		require.NoError(t, store.UpdateConfig(ctx, set, DefaultStateRoot))
		got, _ := store.Get(2)
		assert.Same(t, two, got, "a working target is not disturbed")

		unbuilt, ok := store.Get(4)
		require.True(t, ok, "the target stays in the store, so a lookup says why it cannot be used")
		assert.Contains(t, store.Unbuilt(), uint32(4))
		err := store.CheckAvailable(4)
		assert.ErrorIs(t, err, ErrRSTUnavailable)
		var unavailableErr *UnavailableError
		require.ErrorAs(t, err, &unavailableErr)
		assert.Contains(t, unavailableErr.Reason, "cannot be set up: ")
		assert.Contains(t, unavailableErr.Reason, "sets no region")
		assert.ErrorContains(t, unbuilt.CompleteWorkRequests(ctx, nil, nil, false), "sets no region")
		assert.NoError(t, store.CheckAvailable(2))

		require.NoError(t, store.UpdateConfig(ctx, set, DefaultStateRoot))
		retried, _ := store.Get(4)
		assert.NotSame(t, unbuilt, retried, "a target that could not be built is built again, even unchanged")

		fixed := s3Config(4, "d")
		require.NoError(t, store.UpdateConfig(ctx, []*flex.RemoteStorageTarget{s3Config(2, "b-changed"), s3Config(3, "c"), fixed}, DefaultStateRoot))
		assert.Empty(t, store.Unbuilt())
		assert.NoError(t, store.CheckAvailable(4))
	})

	t.Run("a target marked unavailable is reported with its message", func(t *testing.T) {
		marked := MarkUnavailable(s3Config(4, "d"), "maintenance")
		require.NoError(t, store.UpdateConfig(ctx, []*flex.RemoteStorageTarget{s3Config(2, "b-changed"), s3Config(3, "c"), marked}, DefaultStateRoot))
		var unavailableErr *UnavailableError
		require.ErrorAs(t, store.CheckAvailable(4), &unavailableErr)
		assert.Equal(t, "maintenance", unavailableErr.Reason)
		assert.Equal(t, "remote target 4 is unavailable: maintenance", unavailableErr.Error())
		assert.NoError(t, store.CheckAvailable(JobBuilderRstId), "the job builder is never unavailable")
		assert.NoError(t, store.CheckAvailable(99), "an unknown ID is the caller's to handle")
	})

	t.Run("the state root cannot change", func(t *testing.T) {
		assert.ErrorIs(t, store.UpdateConfig(ctx, store.All(), "other-root"), ErrConfigUpdateNotAllowed)
	})
}

func TestClientStoreHolds(t *testing.T) {
	store := NewClientStore(filesystem.NewMockFS())
	set := []*flex.RemoteStorageTarget{s3Config(1, "a")}

	assert.False(t, store.Holds(set, DefaultStateRoot), "a store that was never configured holds nothing")
	require.NoError(t, store.UpdateConfig(context.Background(), set, DefaultStateRoot))
	assert.True(t, store.Holds(set, DefaultStateRoot), "the set it was given, compared normalized")
	assert.False(t, store.Holds([]*flex.RemoteStorageTarget{s3Config(1, "b")}, DefaultStateRoot), "a changed target")
	assert.False(t, store.Holds(nil, DefaultStateRoot), "a removed target")
	assert.False(t, store.Holds(set, "other-root"), "another state root")
}

func TestValidateTarget(t *testing.T) {
	ctx := context.Background()
	mp := filesystem.NewMockFS()
	named := func(config *flex.RemoteStorageTarget) *flex.RemoteStorageTarget {
		config.SetName("t")
		return config
	}
	config := named(s3Config(1, "a"))
	assert.NoError(t, ValidateTarget(ctx, config, mp, DefaultStateRoot))
	assert.Nil(t, config.Policies, "the caller's config must not be modified")
	assert.ErrorContains(t, ValidateTarget(ctx, named(s3Config(JobBuilderRstId, "a")), mp, DefaultStateRoot), "reserved for the job builder")
}
