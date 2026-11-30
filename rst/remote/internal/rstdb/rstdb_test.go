package rstdb

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-go/common/filesystem"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/protobuf/go/flex"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func s3Target(id uint32, bucket string) *flex.RemoteStorageTarget {
	return &flex.RemoteStorageTarget{
		Id:   id,
		Name: "t",
		Type: &flex.RemoteStorageTarget_S3_{S3: &flex.RemoteStorageTarget_S3{Bucket: bucket, EndpointUrl: "https://url", Region: "r", AccessKey: "k", SecretKey: "s"}},
	}
}

func xtreemstoreTarget(id uint32) *flex.RemoteStorageTarget {
	return &flex.RemoteStorageTarget{
		Id: id,
		Type: &flex.RemoteStorageTarget_Xtreemstore{Xtreemstore: &flex.RemoteStorageTarget_XtreemStore{
			S3: &flex.RemoteStorageTarget_S3{Bucket: "tape", EndpointUrl: "https://xts", Region: "r", AccessKey: "k", SecretKey: "s"},
			BulkOperations: []*flex.RemoteStorageTarget_XtreemStore_BulkOperation{
				{Operation: flex.RemoteStorageTarget_XtreemStore_BulkOperation_EFFICIENT_RETRIEVE, RetryDelay: proto.String("1h")},
			},
		}},
	}
}

func TestRoundTripAndReopen(t *testing.T) {
	path := t.TempDir()
	store, closeDB, err := Open(path, zap.NewNop())
	require.NoError(t, err)

	set, err := store.Load()
	require.NoError(t, err)
	assert.True(t, set.IsEmpty())
	next, ok := set.NextID()
	assert.True(t, ok)
	assert.Equal(t, uint32(1), next)

	deletedAt := time.Date(2026, 11, 3, 9, 12, 0, 0, time.UTC)
	_, err = store.Update(func(s *Set) error {
		s.Live[1] = s3Target(1, "a")
		s.Live[10] = xtreemstoreTarget(10)
		s.Deleted[7] = Deleted{Config: s3Target(7, "old"), Reason: "gone", DeletedAt: deletedAt}
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, closeDB())

	store, closeDB, err = Open(path, zap.NewNop())
	require.NoError(t, err)
	defer closeDB()
	set, err = store.Load()
	require.NoError(t, err)
	assert.True(t, proto.Equal(s3Target(1, "a"), set.Live[1]))
	assert.True(t, proto.Equal(xtreemstoreTarget(10), set.Live[10]), "a oneof with nested repeated fields must survive the round trip")
	assert.True(t, proto.Equal(s3Target(7, "old"), set.Deleted[7].Config))
	assert.Equal(t, "gone", set.Deleted[7].Reason)
	assert.True(t, deletedAt.Equal(set.Deleted[7].DeletedAt))
	next, ok = set.NextID()
	assert.True(t, ok)
	assert.Equal(t, uint32(11), next)
}

func TestNextIDCountsDeletedTargets(t *testing.T) {
	set := newSet()
	set.Live[3] = s3Target(3, "a")
	set.Deleted[9] = Deleted{Config: s3Target(9, "b")}
	next, ok := set.NextID()
	assert.True(t, ok)
	assert.Equal(t, uint32(10), next)
}

// TestNextIDDoesNotWrap checks a set whose highest ID is the highest possible one, for example after
// create --id 4294967295. One more would wrap to the job builder's reserved ID 0, so the lowest ID
// never used is assigned instead.
func TestNextIDDoesNotWrap(t *testing.T) {
	set := newSet()
	set.Live[math.MaxUint32] = s3Target(math.MaxUint32, "max")
	set.Live[1] = s3Target(1, "a")
	set.Deleted[2] = Deleted{Config: s3Target(2, "b")}
	next, ok := set.NextID()
	assert.True(t, ok)
	assert.Equal(t, uint32(3), next, "neither live nor deleted, so never used")
}

func TestFailedUpdateStoresNothing(t *testing.T) {
	store, closeDB, err := Open(t.TempDir(), zap.NewNop())
	require.NoError(t, err)
	defer closeDB()

	_, err = store.Update(func(s *Set) error {
		s.Live[1] = s3Target(1, "a")
		return nil
	})
	require.NoError(t, err)

	boom := errors.New("boom")
	_, err = store.Update(func(s *Set) error {
		s.Live[2] = s3Target(2, "b")
		delete(s.Live, 1)
		return boom
	})
	assert.ErrorIs(t, err, boom)

	set, err := store.Load()
	require.NoError(t, err)
	assert.Len(t, set.Live, 1)
	assert.Contains(t, set.Live, uint32(1))

	// The entry lock must have been released, so a later update still works.
	_, err = store.Update(func(s *Set) error { return nil })
	assert.NoError(t, err)
}

func TestInvalidSetIsRefused(t *testing.T) {
	store, closeDB, err := Open(t.TempDir(), zap.NewNop())
	require.NoError(t, err)
	defer closeDB()

	_, err = store.Update(func(s *Set) error {
		s.Live[1] = s3Target(2, "a")
		return nil
	})
	assert.Error(t, err, "a target stored under another ID")

	_, err = store.Update(func(s *Set) error {
		s.Live[1] = s3Target(1, "a")
		s.Deleted[1] = Deleted{Config: s3Target(1, "a")}
		return nil
	})
	assert.Error(t, err, "a target both live and deleted")

	set, err := store.Load()
	require.NoError(t, err)
	assert.True(t, set.IsEmpty())
}

// validTarget stands in for the verify Remote passes to LoadOrImport (rst.VerifyTarget). It runs
// the checks of that verify, and contacts no store.
func validTarget(target *flex.RemoteStorageTarget) error {
	return rst.CheckStoredTarget(context.Background(), target, nil, target, filesystem.NewMockFS(), rst.DefaultStateRoot)
}

func TestLoadOrImport(t *testing.T) {
	store, closeDB, err := Open(t.TempDir(), zap.NewNop())
	require.NoError(t, err)
	defer closeDB()

	set, err := store.LoadOrImport(nil, validTarget, zap.NewNop())
	require.NoError(t, err)
	assert.True(t, set.IsEmpty(), "nothing to import leaves the database empty")

	set, err = store.LoadOrImport([]*flex.RemoteStorageTarget{s3Target(1, "a"), s3Target(2, "b")}, validTarget, zap.NewNop())
	require.NoError(t, err)
	assert.Len(t, set.Live, 2)
	assert.NotNil(t, set.Live[1].GetPolicies(), "imported configs are normalized")

	_, err = store.Update(func(s *Set) error {
		s.Deleted[2] = Deleted{Config: s.Live[2], Reason: "gone"}
		delete(s.Live, 2)
		return nil
	})
	require.NoError(t, err)

	// The file still lists both targets, but the database wins once it holds any.
	set, err = store.LoadOrImport([]*flex.RemoteStorageTarget{s3Target(1, "a"), s3Target(2, "b"), s3Target(3, "c")}, validTarget, zap.NewNop())
	require.NoError(t, err)
	assert.Len(t, set.Live, 1)
	assert.Contains(t, set.Deleted, uint32(2))
}

func TestLoadOrImportRefusesAnInvalidFile(t *testing.T) {
	store, closeDB, err := Open(t.TempDir(), zap.NewNop())
	require.NoError(t, err)
	defer closeDB()

	_, err = store.LoadOrImport([]*flex.RemoteStorageTarget{s3Target(1, "a"), s3Target(1, "b")}, validTarget, zap.NewNop())
	assert.Error(t, err)
	_, err = store.LoadOrImport([]*flex.RemoteStorageTarget{s3Target(0, "a")}, validTarget, zap.NewNop())
	assert.Error(t, err)
	set, err := store.Load()
	require.NoError(t, err)
	assert.True(t, set.IsEmpty())
}

// TestLoadOrImportMarksTargetsThatFailVerify checks that a TOML target that fails its verify is
// still imported, marked unavailable with the reason, so one bad target never stops Remote. The
// other targets are imported as they are.
func TestLoadOrImportMarksTargetsThatFailVerify(t *testing.T) {
	noBucket := s3Target(2, "")
	badName := s3Target(3, "c")
	badName.SetName("two\nlines")
	withBackend := s3Target(4, "d")
	withBackend.SetBackend("site")
	badClass := s3Target(5, "e")
	badClass.GetS3().SetStorageClass([]*flex.RemoteStorageTarget_S3_StorageClass{{Name: "GLACIER", Archival: &flex.RemoteStorageTarget_S3_StorageClass_Archival{RetrievalTier: "Bulk"}}})
	noEndpoint := s3Target(6, "f")
	noEndpoint.GetS3().SetEndpointUrl("")
	noKeys := s3Target(7, "g")
	noKeys.GetS3().SetAccessKey("")
	noRegion := s3Target(8, "h")
	noRegion.GetS3().SetRegion("")

	for name, tc := range map[string]struct {
		target *flex.RemoteStorageTarget
		want   string
	}{
		"a required setting is missing":      {noBucket, "it must set bucket"},
		"the endpoint is missing":            {noEndpoint, "it must set endpoint-url"},
		"the keys are missing":               {noKeys, "it must set access-key"},
		"the region is missing":              {noRegion, "it must set region"},
		"the name holds a control character": {badName, "invalid remote storage target name"},
		"a backend is named":                 {withBackend, `it names backend "site"`},
		"the provider refuses an entry":      {badClass, "must specify check-time"},
	} {
		t.Run(name, func(t *testing.T) {
			store, closeDB, err := Open(t.TempDir(), zap.NewNop())
			require.NoError(t, err)
			defer closeDB()

			set, err := store.LoadOrImport([]*flex.RemoteStorageTarget{s3Target(1, "a"), tc.target}, validTarget, zap.NewNop())
			require.NoError(t, err, "one bad target never stops the import")
			require.Len(t, set.Live, 2)
			assert.False(t, set.Live[1].HasUnavailable(), "a target that passes is imported as it is")
			marked := set.Live[tc.target.GetId()].GetUnavailable()
			require.NotNil(t, marked)
			assert.Contains(t, marked.GetMessage(), notVerifiedAtImport)
			assert.Contains(t, marked.GetMessage(), tc.want)
			assert.True(t, marked.HasSince())

			// The mark is stored, and a later start verifies nothing again.
			calls := 0
			set, err = store.LoadOrImport([]*flex.RemoteStorageTarget{s3Target(1, "a")}, func(*flex.RemoteStorageTarget) error { calls++; return nil }, zap.NewNop())
			require.NoError(t, err)
			assert.Zero(t, calls)
			assert.True(t, set.Live[tc.target.GetId()].HasUnavailable())
		})
	}
}

// TestLoadOrImportAcceptsTargetsWithoutAName checks that a TOML target may leave its name out, as
// earlier versions allowed. Nothing looks a target up by its name.
func TestLoadOrImportAcceptsTargetsWithoutAName(t *testing.T) {
	store, closeDB, err := Open(t.TempDir(), zap.NewNop())
	require.NoError(t, err)
	defer closeDB()

	unnamed := s3Target(1, "a")
	unnamed.SetName("")
	set, err := store.LoadOrImport([]*flex.RemoteStorageTarget{unnamed}, validTarget, zap.NewNop())
	require.NoError(t, err)
	require.Contains(t, set.Live, uint32(1))
	assert.Empty(t, set.Live[1].GetName())
}

func s3Backend(name, backend string) *flex.RemoteStorageTarget {
	return &flex.RemoteStorageTarget{
		Name:    name,
		Backend: backend,
		Type:    &flex.RemoteStorageTarget_S3_{S3: &flex.RemoteStorageTarget_S3{Region: "r-" + name}},
	}
}

func TestBackendsRoundTripAndResolve(t *testing.T) {
	store, closeDB, err := Open(t.TempDir(), zap.NewNop())
	require.NoError(t, err)
	defer closeDB()

	child := s3Target(1, "a")
	child.SetBackend("site")
	child.SetS3(&flex.RemoteStorageTarget_S3{Bucket: "a"})
	site := s3Backend("site", "")
	site.GetS3().SetEndpointUrl("https://site")
	_, err = store.Update(func(s *Set) error {
		s.Backends["site"] = site
		s.Backends["unused"] = s3Backend("unused", "")
		s.Live[1] = child
		s.Live[2] = s3Target(2, "b")
		return nil
	})
	require.NoError(t, err)

	set, err := store.Load()
	require.NoError(t, err)
	assert.True(t, proto.Equal(child, set.Live[1]), "a target is stored as its definition")
	effective, err := set.Effective(1)
	require.NoError(t, err)
	assert.Equal(t, "https://site", effective.GetS3().GetEndpointUrl())
	assert.Equal(t, "r-site", effective.GetS3().GetRegion())

	assert.Equal(t, []uint32{1}, set.TargetsUsing("site"))
	assert.Empty(t, set.TargetsUsing("unused"))
}

func TestInvalidBackendsAreRefused(t *testing.T) {
	store, closeDB, err := Open(t.TempDir(), zap.NewNop())
	require.NoError(t, err)
	defer closeDB()

	for name, change := range map[string]func(s *Set){
		"a backend stored under another name": func(s *Set) { s.Backends["a"] = s3Backend("b", "") },
		"a backend with an ID": func(s *Set) {
			p := s3Backend("a", "")
			p.SetId(3)
			s.Backends["a"] = p
		},
		"a target naming a missing backend": func(s *Set) {
			c := s3Target(1, "a")
			c.SetBackend("missing")
			s.Live[1] = c
		},
		"a backend of another type": func(s *Set) {
			s.Backends["a"] = s3Backend("a", "")
			c := xtreemstoreTarget(1)
			c.SetBackend("a")
			s.Live[1] = c
		},
		"a backend naming a backend": func(s *Set) {
			s.Backends["a"] = s3Backend("a", "b")
			s.Backends["b"] = s3Backend("b", "")
		},
		"a deleted target naming a backend": func(s *Set) {
			s.Backends["a"] = s3Backend("a", "")
			c := s3Target(1, "a")
			c.SetBackend("a")
			s.Deleted[1] = Deleted{Config: c}
		},
	} {
		_, err := store.Update(func(s *Set) error { change(s); return nil })
		assert.Error(t, err, name)
	}

	set, err := store.Load()
	require.NoError(t, err)
	assert.True(t, set.IsEmpty())
}

// TestCheckedLive checks that every live target is returned, and that one that fails its check, or
// whose backend does not resolve, is returned unavailable with the reason. Nothing is stored.
func TestCheckedLive(t *testing.T) {
	child := s3Target(2, "b")
	child.SetBackend("site")
	child.GetS3().SetEndpointUrl("")
	orphan := s3Target(3, "c")
	orphan.SetBackend("gone")
	admin := s3Target(4, "d")
	admin.SetUnavailable(&flex.RSTUnavailable{Message: "maintenance"})
	set := Set{
		Live:     map[uint32]*flex.RemoteStorageTarget{1: s3Target(1, "a"), 2: child, 3: orphan, 4: admin},
		Backends: map[string]*flex.RemoteStorageTarget{"site": s3Backend("site", "")},
		Deleted:  map[uint32]Deleted{},
	}
	checked := []uint32{}
	check := func(definition, backend, effective *flex.RemoteStorageTarget) error {
		checked = append(checked, definition.GetId())
		if definition.GetId() == 4 {
			require.NotNil(t, effective)
			return errors.New("it must set region")
		}
		if definition.GetId() == 2 {
			assert.Equal(t, "site", backend.GetName(), "the check gets the backend the target names")
			assert.Empty(t, effective.GetBackend())
		}
		return nil
	}

	live, failures := set.CheckedLive(check)
	require.Len(t, live, 4)
	assert.Equal(t, []uint32{1, 2, 4}, checked, "a target whose backend does not resolve is not checked")
	assert.False(t, live[0].HasUnavailable())
	assert.False(t, live[1].HasUnavailable())
	assert.Equal(t, "", live[2].GetBackend(), "a target whose backend is gone is returned without it")
	assert.Contains(t, live[2].GetUnavailable().GetMessage(), `cannot be set up: `)
	assert.Contains(t, live[2].GetUnavailable().GetMessage(), `"gone"`)
	assert.Equal(t, "cannot be set up: it must set region", live[3].GetUnavailable().GetMessage(), "the reason replaces an admin's note")
	assert.False(t, live[3].GetUnavailable().HasSince(), "a computed reason carries no since, so every apply gives the same config")
	assert.Len(t, failures, 2)
	assert.Equal(t, "maintenance", set.Live[4].GetUnavailable().GetMessage(), "the stored definition is not changed")

	live, failures = set.CheckedLive(nil)
	assert.Len(t, failures, 1, "without a check only the resolve can fail")
	assert.Equal(t, "maintenance", live[3].GetUnavailable().GetMessage())
}
