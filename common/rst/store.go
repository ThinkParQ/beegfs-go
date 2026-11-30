package rst

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/thinkparq/beegfs-go/common/filesystem"
	"github.com/thinkparq/protobuf/go/flex"
	"google.golang.org/protobuf/proto"
)

const JobBuilderRstId = 0

// ProviderLookup finds the provider of an RST by its ID. The job builder takes one, so it can run
// against the live ClientStore in Remote and Sync, or against a fixed map in tests.
type ProviderLookup interface {
	Get(id uint32) (Provider, bool)
}

// ClientStore is a thread safe wrapper around a map of RST IDs to their clients. Remote and Sync
// each hold one, and Remote pushes every change of its RST configuration to it through
// UpdateConfig while the service runs.
type ClientStore struct {
	clients map[uint32]Provider
	// configs holds the configuration each provider in clients was built from, normalized by
	// NormalizeConfig. The store compares against these rather than asking a provider for its
	// config, because a provider may hold its config in another form, and the mock provider answers
	// GetConfig only when a test set an expectation for it. The job builder has no entry.
	configs map[uint32]*flex.RemoteStorageTarget
	// unbuilt holds the build error of every RST in clients that holds an unbuiltProvider. Each
	// UpdateConfig tries to build these again (see UpdateConfig).
	unbuilt    map[uint32]error
	mu         sync.RWMutex
	mountPoint filesystem.Provider
	// configured is set by the first successful UpdateConfig. From then on the state root is fixed.
	configured bool
	// stateRoot is the value the first UpdateConfig was given. UpdateConfig refuses any other, and
	// Holds compares against it.
	stateRoot string
}

var _ ProviderLookup = &ClientStore{}

func NewClientStore(mountPoint filesystem.Provider) *ClientStore {
	return &ClientStore{
		clients:    make(map[uint32]Provider),
		configs:    make(map[uint32]*flex.RemoteStorageTarget),
		unbuilt:    make(map[uint32]error),
		mountPoint: mountPoint,
	}
}

// Get looks up and returns the client for the associated RST if one exists, or false. Callers
// should not store the reference to the client as old clients are not invalidated when they are
// deleted or their configuration updated. Instead callers should always use Get() to obtain the
// latest client whenever they need to make a new series of requests to an RST. If a caller receives
// an error using a client it should not keep retrying with the old client but rather call Get()
// again to ensure it is working with the latest version. This ensures clients are thread-safe
// while minimizing the logic required in the ClientStore and caller.
func (s *ClientStore) Get(id uint32) (Provider, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c, ok := s.clients[id]
	return c, ok
}

// CheckAvailable returns an UnavailableError when the RST id may not take work, or nil. It is the
// one rule both Remote and Sync apply before they start work (see availability.go):
//   - An RST the store could not build is unavailable. The reason is the build error.
//   - Otherwise an RST whose configuration has unavailable set is unavailable, with its message.
//
// It reads the configuration the store holds, never the provider's. A provider may not answer
// GetConfig, as the mock provider does not without an expectation. An ID the store does not hold,
// and the job builder, are not unavailable. The caller handles an unknown ID on its own.
func (s *ClientStore) CheckAvailable(id uint32) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	config := s.configs[id]
	if err, ok := s.unbuilt[id]; ok {
		return &UnavailableError{ID: id, Name: config.GetName(), Reason: SetUpReason(err)}
	}
	if config.HasUnavailable() {
		return &UnavailableError{ID: id, Name: config.GetName(), Reason: config.GetUnavailable().GetMessage()}
	}
	return nil
}

// Unbuilt returns the build error of every RST whose provider the last UpdateConfig could not
// build, by ID. It is empty when every provider was built.
func (s *ClientStore) Unbuilt() map[uint32]error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	unbuilt := make(map[uint32]error, len(s.unbuilt))
	for id, err := range s.unbuilt {
		unbuilt[id] = err
	}
	return unbuilt
}

// All returns the configuration of every RST the store holds, sorted by ID. It leaves out the job
// builder, which is not configured by anyone. The configurations are shared with the store, so
// callers must not modify them.
func (s *ClientStore) All() []*flex.RemoteStorageTarget {
	s.mu.RLock()
	defer s.mu.RUnlock()
	configs := make([]*flex.RemoteStorageTarget, 0, len(s.configs))
	for _, c := range s.configs {
		configs = append(configs, c)
	}
	sort.Slice(configs, func(i, j int) bool { return configs[i].GetId() < configs[j].GetId() })
	return configs
}

// UpdateConfig replaces the set of RSTs the store holds with rstConfigs. Remote calls it on startup
// and after every change an admin makes. Sync calls it each time Remote pushes its configuration. A
// context is required because building a provider may reach out to an external service, and the
// caller may need to cancel that.
//
// rstConfigs is the whole set, not a change. The store compares it with what it holds:
//   - A provider whose configuration is unchanged is kept, so work running on it is not disturbed.
//   - A provider whose configuration changed is rebuilt. Work already running keeps the old
//     provider until it finishes, as the Get() contract allows.
//   - An RST whose provider could not be built is built again, even when its configuration is
//     unchanged. Its build may have failed on the host's environment, which may since be fixed.
//   - An RST missing from rstConfigs is dropped.
//   - The job builder (ID 0) is created on the first call and kept after that. It looks providers
//     up through the store, so it always sees the current set.
//
// One RST that fails to build does not fail the call. The store holds an unbuiltProvider for it,
// which reports the error, and CheckAvailable reports the RST as unavailable. Unbuilt returns the
// errors, so the caller can log or report them. Only an invalid set fails the call, and then the
// store keeps what it held:
//   - an RST with the job builder's ID,
//   - two RSTs with the same ID,
//   - a state root other than the one the store was first configured with.
//
// The state root cannot change after the first call, because open bulk operations keep their state
// under it. A different one returns ErrConfigUpdateNotAllowed.
func (s *ClientStore) UpdateConfig(ctx context.Context, rstConfigs []*flex.RemoteStorageTarget, stateRoot string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.configured && stateRoot != s.stateRoot {
		return fmt.Errorf("%w: the state root cannot change from %q to %q while bulk operations may be open", ErrConfigUpdateNotAllowed, s.stateRoot, stateRoot)
	}

	next := make(map[uint32]Provider, len(rstConfigs)+1)
	nextConfigs := make(map[uint32]*flex.RemoteStorageTarget, len(rstConfigs))
	nextUnbuilt := make(map[uint32]error)
	for _, config := range rstConfigs {
		config = NormalizeConfig(config)
		id := config.GetId()
		if id == JobBuilderRstId {
			return fmt.Errorf("remote storage target ID %d is reserved for the job builder", JobBuilderRstId)
		}
		if _, ok := next[id]; ok {
			return fmt.Errorf("found multiple remote storage targets with the same ID: %d", id)
		}
		nextConfigs[id] = config
		_, wasUnbuilt := s.unbuilt[id]
		if existing, ok := s.clients[id]; ok && !wasUnbuilt && proto.Equal(s.configs[id], config) {
			next[id] = existing
			nextConfigs[id] = s.configs[id]
			continue
		}
		// New keeps the config it is given, so the provider gets a copy of its own and the stored
		// copy cannot be changed through it.
		provider, err := New(ctx, proto.Clone(config).(*flex.RemoteStorageTarget), s.mountPoint, stateRoot)
		if err != nil {
			nextUnbuilt[id] = err
			provider = &unbuiltProvider{config: config, err: err}
		}
		next[id] = provider
	}

	if builder, ok := s.clients[JobBuilderRstId]; ok {
		next[JobBuilderRstId] = builder
	} else {
		next[JobBuilderRstId] = NewJobBuilderClient(ctx, s, s.mountPoint, stateRoot)
	}

	s.clients = next
	s.configs = nextConfigs
	s.unbuilt = nextUnbuilt
	s.stateRoot = stateRoot
	s.configured = true
	return nil
}

// Holds reports whether the store already holds exactly rstConfigs and stateRoot, compared the way
// UpdateConfig compares them. So it is true when UpdateConfig would change nothing. A store that was
// never configured holds nothing.
func (s *ClientStore) Holds(rstConfigs []*flex.RemoteStorageTarget, stateRoot string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.configured || stateRoot != s.stateRoot || len(rstConfigs) != len(s.configs) {
		return false
	}
	for _, config := range rstConfigs {
		held, ok := s.configs[config.GetId()]
		if !ok || !proto.Equal(held, NormalizeConfig(config)) {
			return false
		}
	}
	return true
}

// NormalizeConfig returns a copy of config with the defaults New would apply, so two configs that
// differ only in what New fills in compare equal. Today that is an empty Policies message when
// config has none. The copy also keeps a provider from sharing the caller's message.
func NormalizeConfig(config *flex.RemoteStorageTarget) *flex.RemoteStorageTarget {
	config = proto.Clone(config).(*flex.RemoteStorageTarget)
	if config.Policies == nil {
		config.SetPolicies(&flex.RemoteStorageTarget_Policies{})
	}
	return config
}

// ValidateTarget checks the effective configuration of a target. It is the effective half of
// CheckStoredTarget, which Remote runs on every stored target on every load and apply, and before
// every change it verifies. effective has every inherited value filled in (see Resolve), because
// the provider is built from it. It does not check who sets each value (CheckDefinitionSettings),
// because the effective configuration no longer says which values the target set and which it
// inherited. Remote checks that on the target's definition. Rules:
//   - Its type is a registered TargetType. Mock is refused: its provider panics on any call it was
//     not told to expect, so a Mock target would crash the first sync node that ran work for it.
//     Tests opt in with AllowMockTargetsForTesting.
//   - Its name passes CheckText, not CheckName (see CheckName). The name is optional, because
//     nothing looks a target up by it: jobs, stubs and every command name a target by its ID.
//   - Its ID is not the job builder's.
//   - A provider builds from it. New builds one, and it is discarded. No constructor contacts the
//     RST, so this is safe before the configuration is stored. effective is not modified.
func ValidateTarget(ctx context.Context, effective *flex.RemoteStorageTarget, mountPoint filesystem.Provider, stateRoot string) error {
	if err := CheckConfigurableType(effective); err != nil {
		return err
	}
	if err := CheckText("name", effective.GetName(), MaxNameLength); err != nil {
		return fmt.Errorf("invalid remote storage target name: %w", err)
	}
	if effective.GetId() == JobBuilderRstId {
		return fmt.Errorf("remote storage target ID %d is reserved for the job builder", JobBuilderRstId)
	}
	_, err := New(ctx, NormalizeConfig(effective), mountPoint, stateRoot)
	return err
}

// CheckStoredTarget checks a stored target without contacting its store. Remote runs it on every
// live target each time it loads or applies the set, and a failure makes the target unavailable
// with the error as its reason (see availability.go). Verify runs it first (see VerifyTarget). Its
// inputs:
//   - definition: the target as stored, with only the values it sets itself.
//   - backend: the definition of the backend the target names, or nil when it names none.
//   - effective: the definition resolved with backend (see Resolve).
//
// The checks, in order:
//   - The backend passes ValidateBackend. The error then names the backend, because fixing the
//     backend fixes every target that names it.
//   - The definition follows the owner rules (CheckTargetDefinition), such as every required
//     connection setting being set by the target or by its backend.
//   - The effective configuration passes ValidateTarget, which builds a provider and discards it.
func CheckStoredTarget(ctx context.Context, definition, backend, effective *flex.RemoteStorageTarget, mountPoint filesystem.Provider, stateRoot string) error {
	if backend != nil {
		if err := ValidateBackend(backend); err != nil {
			return fmt.Errorf("backend %s: %w", backend.GetName(), err)
		}
	}
	if err := CheckTargetDefinition(definition, false); err != nil {
		return err
	}
	return ValidateTarget(ctx, effective, mountPoint, stateRoot)
}

// VerifyTarget runs CheckStoredTarget, then ContactTarget. Remote runs it before it stores a target
// change, and during the TOML import. Its inputs are those of the two functions.
func VerifyTarget(ctx context.Context, definition, backend, effective *flex.RemoteStorageTarget, mountPoint filesystem.Provider, stateRoot string, bucketExists bool) (note string, err error) {
	if err := CheckStoredTarget(ctx, definition, backend, effective, mountPoint, stateRoot); err != nil {
		return "", err
	}
	return ContactTarget(ctx, effective, bucketExists)
}

// ContactTarget contacts the store of a target and runs no other check. A caller that has not run
// CheckStoredTarget calls VerifyTarget instead. Its inputs:
//   - effective: the target's effective configuration (see Resolve). The store is contacted
//     through the type's VerifyBackend, given effective.
//   - bucketExists: with it, the target's bucket must exist and accept the target's credentials
//     (BucketManager.CheckBucket). A modify and set-state available pass it. Without it, the
//     bucket is not checked. A create passes this, because the bucket step that follows creates
//     the bucket, or checks it with adopt.
//
// A type no client registered passes without any contact. Only a test can store one (see
// ValidateTarget). note is a detail about a check that passed, or "".
func ContactTarget(ctx context.Context, effective *flex.RemoteStorageTarget, bucketExists bool) (note string, err error) {
	t, ok := TargetTypeOf(effective)
	if !ok {
		return "", nil
	}
	if note, err = t.VerifyBackend(ctx, effective); err != nil {
		return "", err
	}
	if buckets := t.Buckets(); bucketExists && buckets != nil {
		if err := buckets.CheckBucket(ctx, effective); err != nil {
			return "", err
		}
	}
	return note, nil
}

// CheckConfigurableType returns an error unless config has a type a client can configure: a
// registered TargetType, or Mock when a test allowed it (see ValidateTarget). Remote refuses any
// other type before it stores a target, because no provider could ever be built for it.
func CheckConfigurableType(config *flex.RemoteStorageTarget) error {
	_, registered := TargetTypeOf(config)
	allowedMock := config.WhichType() == flex.RemoteStorageTarget_Mock_case && mockTargetsAllowed.Load()
	if !registered && !allowedMock {
		return fmt.Errorf("the %s target type cannot be configured, because no client supports it", TypeName(config))
	}
	return nil
}

// mockTargetsAllowed is set by AllowMockTargetsForTesting.
var mockTargetsAllowed atomic.Bool

// AllowMockTargetsForTesting lets ValidateTarget accept Mock targets until the returned function is
// called. Only tests call it.
func AllowMockTargetsForTesting() (restore func()) {
	mockTargetsAllowed.Store(true)
	return func() { mockTargetsAllowed.Store(false) }
}

// SetMockClientForTesting allows the caller to directly add mock client(s) to the internal map so
// expectations can be setup externally for testing. Any provider is accepted, so a test can also
// wrap a provider the store built.
func (s *ClientStore) SetMockClientForTesting(id uint32, client Provider) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clients[id] = client
}

// RemoveForTesting drops the client of id, as if its RST had been removed from the configuration.
func (s *ClientStore) RemoveForTesting(id uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.clients, id)
	delete(s.configs, id)
	delete(s.unbuilt, id)
}
