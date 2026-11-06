// Package rstdb stores the remote storage targets (RSTs) BeeGFS Remote serves. It is the source of
// truth for them: Remote builds its providers from it at startup and writes every change an admin
// makes to it before it applies the change.
//
// The whole set of targets is one MapStore entry under a single key. MapStore has no transaction
// across entries, so one entry is what makes each change atomic: a crash cannot leave half of an
// import or half of a delete behind. The set holds a few small records, and Remote already
// serializes every change, so per-target entries would buy nothing.
//
// The set keeps three kinds of records:
//   - Live targets, which Remote serves. A target with a backend is stored as its definition: only
//     the values it sets itself (see common/rst/backend.go). Remote builds its provider from the
//     effective configuration, which Effective returns.
//   - Backends, keyed by name. A backend is the connection to one remote store, which targets of
//     its type inherit from. It names no backend. It is not a target, so nothing outside this
//     database names it. What a backend must and must not set is checked by the job manager
//     (rst.ValidateBackend), not here. This package checks only the structure of the set.
//   - Deleted targets. Stubs and file metadata may still name a deleted target's ID, so Remote
//     keeps its configuration for its retired provider (see workermgr), and never gives its ID to
//     another target. A deleted target is stored with its effective configuration and no backend,
//     so its retired provider does not change when a backend changes or is deleted later.
package rstdb

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/thinkparq/beegfs-go/common/kvstore"
	"github.com/thinkparq/beegfs-go/common/logger"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/protobuf/go/flex"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

const (
	// setKey is the key of the one entry that holds the whole set.
	setKey = "rsts"
	// notVerifiedAtImport starts the unavailable message of a TOML target whose verify failed.
	notVerifiedAtImport = "not verified at import: "
)

// Set is the decoded set of targets.
type Set struct {
	Live     map[uint32]*flex.RemoteStorageTarget
	Backends map[string]*flex.RemoteStorageTarget
	Deleted  map[uint32]Deleted
}

// Deleted is the record of a deleted target.
type Deleted struct {
	// Config is the target's effective configuration when it was deleted. Remote builds its retired
	// provider from it.
	Config    *flex.RemoteStorageTarget
	Reason    string
	DeletedAt time.Time
}

func newSet() Set {
	return Set{
		Live:     make(map[uint32]*flex.RemoteStorageTarget),
		Backends: make(map[string]*flex.RemoteStorageTarget),
		Deleted:  make(map[uint32]Deleted),
	}
}

// IsEmpty reports whether the set has never held a target, live or deleted, or a backend.
func (s Set) IsEmpty() bool {
	return len(s.Live) == 0 && len(s.Backends) == 0 && len(s.Deleted) == 0
}

// Effective returns the effective configuration of the live target id: its definition with every
// value it inherits from its backends filled in.
func (s Set) Effective(id uint32) (*flex.RemoteStorageTarget, error) {
	config, ok := s.Live[id]
	if !ok {
		return nil, fmt.Errorf("remote storage target %d does not exist", id)
	}
	effective, err := rst.Resolve(config, s.Backends)
	if err != nil {
		return nil, fmt.Errorf("remote storage target %d: %w", id, err)
	}
	return effective, nil
}

// TargetCheck checks one live target without contacting its store (see rst.CheckStoredTarget). Its
// inputs are the target's definition, the definition of the backend it names, or nil when it names
// none, and its effective configuration.
type TargetCheck func(definition, backend, effective *flex.RemoteStorageTarget) error

// CheckedLive returns the effective configuration of every live target, sorted by ID. Remote builds
// its providers from these and sends them to worker nodes. It never fails, because one target that
// cannot be set up must not stop Remote from serving the others. A target is still returned, with
// unavailable set to the reason, when either holds:
//   - Its backend does not resolve. It is then returned as its definition, without the backend, so
//     no provider inherits from a backend that is not there.
//   - check returns an error. check may be nil, and then only the resolve is checked.
//
// The reason replaces any unavailable the target has, admin's note or stored mark, because the
// target cannot run either way. It carries no since: the same set must give the same configurations
// on every call, or every apply would rebuild every such provider. Nothing it adds is stored.
// failures holds each such target's error, by ID.
func (s Set) CheckedLive(check TargetCheck) (live []*flex.RemoteStorageTarget, failures map[uint32]error) {
	live = make([]*flex.RemoteStorageTarget, 0, len(s.Live))
	failures = make(map[uint32]error)
	for _, id := range slices.Sorted(maps.Keys(s.Live)) {
		definition := s.Live[id]
		effective, err := s.Effective(id)
		if err != nil {
			effective = proto.Clone(definition).(*flex.RemoteStorageTarget)
			effective.SetBackend("")
		} else if check != nil {
			err = check(definition, s.Backends[definition.GetBackend()], effective)
		}
		if err != nil {
			failures[id] = err
			effective = rst.NormalizeConfig(effective)
			effective.SetUnavailable(&flex.RSTUnavailable{Message: rst.SetUpReason(err)})
		}
		live = append(live, effective)
	}
	return live, failures
}

// TargetsUsing returns the live targets that name the backend called name, sorted. A backend names
// no backend, so these are every target the backend's values reach.
func (s Set) TargetsUsing(name string) []uint32 {
	ids := []uint32{}
	for id, config := range s.Live {
		if config.GetBackend() == name {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// NextID returns the ID for a new target when the admin gives none, or false when every ID is
// taken. A deleted target's ID is never assigned on its own, because stubs may still name it:
//   - Normally it is one more than the highest ID ever used, counting deleted targets.
//   - When the highest possible ID is taken, for example by an explicit --id, adding one would wrap
//     to the job builder's reserved ID. It is then the lowest ID that is neither live nor deleted.
//     Every ID ever used is one or the other, so that ID was never used.
func (s Set) NextID() (uint32, bool) {
	highest := uint32(rst.JobBuilderRstId)
	for id := range s.Live {
		highest = max(highest, id)
	}
	for id := range s.Deleted {
		highest = max(highest, id)
	}
	if highest < math.MaxUint32 {
		return highest + 1, true
	}
	for id := uint32(rst.JobBuilderRstId) + 1; id < math.MaxUint32; id++ {
		_, live := s.Live[id]
		_, deleted := s.Deleted[id]
		if !live && !deleted {
			return id, true
		}
	}
	return 0, false
}

// storedSet is the form the set takes on disk. MapStore encodes values with gob, and gob cannot
// encode a protobuf message that has a oneof, so each configuration is kept as its proto.Marshal
// bytes.
type storedSet struct {
	Live     map[uint32][]byte
	Backends map[string][]byte
	Deleted  map[uint32]storedDeleted
}

type storedDeleted struct {
	Config    []byte
	Reason    string
	DeletedAt time.Time
}

// Store is the database of targets.
type Store struct {
	db *kvstore.MapStore[storedSet]
}

// Open opens the database at path, creating it when it does not exist. The returned function closes
// it.
//
// Every write is synced to disk before Update returns. BadgerDB's default leaves a committed write
// in the page cache, which survives a crash of Remote but not a power loss or a kernel panic. A
// change is answered and pushed to the sync nodes once Update returns, so a lost write would undo a
// change everyone was told had happened. A lost delete record is the worst case: the deleted ID
// could be handed out again, and stubs and jobs that name it would point at the new target.
// Changes are rare and the set is small, so the sync costs nothing that matters.
func Open(path string, log *zap.Logger) (*Store, func() error, error) {
	opts := badger.DefaultOptions(path).
		WithLogger(logger.NewBadgerLoggerBridge("rstDB", log)).
		WithSyncWrites(true)
	db, closeDB, err := kvstore.NewMapStore[storedSet](opts)
	if err != nil {
		return nil, nil, fmt.Errorf("unable to open the remote storage target database: %w", err)
	}
	return &Store{db: db}, closeDB, nil
}

// Load returns the set as stored. A database that was never written returns an empty set.
func (s *Store) Load() (Set, error) {
	entry, err := s.db.GetEntry(setKey)
	if errors.Is(err, kvstore.ErrEntryNotInDB) {
		return newSet(), nil
	} else if err != nil {
		return Set{}, fmt.Errorf("unable to read the remote storage targets: %w", err)
	}
	return decode(entry.Value)
}

// Update reads the set, passes it to change, and stores the result when change returns no error.
// It returns the set as stored after the call. When change fails, nothing is stored and the error
// is returned. change may modify the set it is given.
func (s *Store) Update(change func(*Set) error) (Set, error) {
	_, entry, commit, err := s.db.CreateAndLockEntry(setKey, kvstore.WithAllowExisting(true))
	if err != nil && !errors.Is(err, kvstore.ErrEntryAlreadyExistsInDB) {
		return Set{}, fmt.Errorf("unable to lock the remote storage targets: %w", err)
	}

	// MapStore offers no way to release an entry without writing it, so a failed change commits
	// the value it read. The entry's value is only replaced once the new set is encoded.
	before := entry.Value
	set, err := decode(before)
	if err == nil {
		err = change(&set)
	}
	var encoded storedSet
	if err == nil {
		encoded, err = encode(set)
	}
	if err != nil {
		if commitErr := commit(); commitErr != nil {
			return Set{}, errors.Join(err, fmt.Errorf("unable to release the remote storage targets: %w", commitErr))
		}
		return Set{}, err
	}

	entry.Value = encoded
	if err := commit(); err != nil {
		return Set{}, fmt.Errorf("unable to store the remote storage targets: %w", err)
	}
	return set, nil
}

func decode(stored storedSet) (Set, error) {
	set := newSet()
	for id, b := range stored.Live {
		config := &flex.RemoteStorageTarget{}
		if err := proto.Unmarshal(b, config); err != nil {
			return Set{}, fmt.Errorf("unable to decode remote storage target %d: %w", id, err)
		}
		set.Live[id] = config
	}
	for name, b := range stored.Backends {
		config := &flex.RemoteStorageTarget{}
		if err := proto.Unmarshal(b, config); err != nil {
			return Set{}, fmt.Errorf("unable to decode remote storage backend %q: %w", name, err)
		}
		set.Backends[name] = config
	}
	for id, d := range stored.Deleted {
		config := &flex.RemoteStorageTarget{}
		if err := proto.Unmarshal(d.Config, config); err != nil {
			return Set{}, fmt.Errorf("unable to decode deleted remote storage target %d: %w", id, err)
		}
		set.Deleted[id] = Deleted{Config: config, Reason: d.Reason, DeletedAt: d.DeletedAt}
	}
	return set, nil
}

// encode returns the stored form of set. It refuses a set that breaks an invariant the rest of
// Remote relies on, so a bug in a change cannot store a set Remote cannot start from:
//   - Every live target is stored under its own ID.
//   - Every backend is stored under its own name, has no ID, and names no backend.
//   - The backend of every live target exists and has the same type.
//   - A deleted target has no backend, and is not also live.
func encode(set Set) (storedSet, error) {
	stored := storedSet{
		Live:     make(map[uint32][]byte, len(set.Live)),
		Backends: make(map[string][]byte, len(set.Backends)),
		Deleted:  make(map[uint32]storedDeleted, len(set.Deleted)),
	}
	for name, config := range set.Backends {
		if config.GetName() != name {
			return storedSet{}, fmt.Errorf("remote storage backend stored under name %q has name %q (this is likely a bug)", name, config.GetName())
		}
		if config.GetId() != 0 {
			return storedSet{}, fmt.Errorf("remote storage backend %q has ID %d, but backends have no ID (this is likely a bug)", name, config.GetId())
		}
		if config.GetBackend() != "" {
			return storedSet{}, fmt.Errorf("remote storage backend %q names backend %q, but a backend cannot have a backend (this is likely a bug)", name, config.GetBackend())
		}
		b, err := proto.Marshal(config)
		if err != nil {
			return storedSet{}, fmt.Errorf("unable to encode remote storage backend %q: %w", name, err)
		}
		stored.Backends[name] = b
	}
	for id, config := range set.Live {
		if config.GetId() != id {
			return storedSet{}, fmt.Errorf("remote storage target stored under ID %d has ID %d (this is likely a bug)", id, config.GetId())
		}
		if _, err := set.Effective(id); err != nil {
			return storedSet{}, err
		}
		b, err := proto.Marshal(config)
		if err != nil {
			return storedSet{}, fmt.Errorf("unable to encode remote storage target %d: %w", id, err)
		}
		stored.Live[id] = b
	}
	for id, d := range set.Deleted {
		if _, ok := set.Live[id]; ok {
			return storedSet{}, fmt.Errorf("remote storage target %d is both live and deleted (this is likely a bug)", id)
		}
		if d.Config.GetBackend() != "" {
			return storedSet{}, fmt.Errorf("deleted remote storage target %d names backend %q, but a deleted target keeps its effective configuration (this is likely a bug)", id, d.Config.GetBackend())
		}
		b, err := proto.Marshal(d.Config)
		if err != nil {
			return storedSet{}, fmt.Errorf("unable to encode deleted remote storage target %d: %w", id, err)
		}
		stored.Deleted[id] = storedDeleted{Config: b, Reason: d.Reason, DeletedAt: d.DeletedAt}
	}
	return stored, nil
}

// LoadOrImport returns the stored set. Remote calls it once at startup with the targets from its
// TOML file:
//   - When the database has never held a target, the TOML targets are verified, stored and
//     returned. This is the one time they are read.
//   - Otherwise the database wins. TOML targets are ignored with a warning, because an admin may
//     have changed or deleted them since the import, and the file must not undo that.
//
// verify is the verify Remote runs before it stores any target change (rst.VerifyTarget). It
// checks the target, then contacts its store. A TOML target has no backend, so its definition is
// also its effective configuration. The import stores every target, whatever verify says, because
// a target that cannot be verified must not stop Remote from starting. A target whose verify fails
// is stored with unavailable set to the error, and logged. An admin fixes it, then clears the mark
// with set-state, which verifies it again. The targets are verified in parallel, so a store that
// does not answer delays the start once, by verify's timeout, not once per target.
//
// Two rules refuse the whole import, because the set cannot store them. A TOML target must give
// its ID, because files may already name it, and two targets cannot share one.
func (s *Store) LoadOrImport(fromConfig []*flex.RemoteStorageTarget, verify func(target *flex.RemoteStorageTarget) error, log *zap.Logger) (Set, error) {
	if verify == nil {
		return Set{}, fmt.Errorf("no verify was given for the import (this is likely a bug)")
	}
	set, err := s.Load()
	if err != nil {
		return Set{}, err
	}
	if !set.IsEmpty() {
		if len(fromConfig) > 0 {
			log.Warn("ignoring the remote storage targets in the configuration file because they were already imported into the database (hint: manage them with 'beegfs remote target' and remove them from the file)", zap.Int("ignored", len(fromConfig)))
		}
		return set, nil
	}
	if len(fromConfig) == 0 {
		return set, nil
	}
	targets := make(map[uint32]*flex.RemoteStorageTarget, len(fromConfig))
	verifyErrs := make(map[uint32]error, len(fromConfig))
	for _, config := range fromConfig {
		id := config.GetId()
		if id == rst.JobBuilderRstId {
			return Set{}, fmt.Errorf("remote storage target ID %d is reserved for the job builder", id)
		}
		if _, ok := targets[id]; ok {
			return Set{}, fmt.Errorf("found multiple remote storage targets with the same ID: %d", id)
		}
		config = rst.NormalizeConfig(config)
		// The file defines no backends, so a target that names one cannot be stored with it: the
		// set refuses a target whose backend does not resolve. It is imported without the backend,
		// and marked unavailable, so it does not stop Remote and the admin sees why.
		if name := config.GetBackend(); name != "" {
			config.SetBackend("")
			verifyErrs[id] = fmt.Errorf("it names backend %q, but a target in the configuration file cannot name a backend (hint: create the backend, then give the target to it with 'beegfs remote target modify %d --backend=%s')", name, id, name)
		}
		targets[id] = config
	}

	// Verify contacts the store, so it runs before Update, which must not wait on a store.
	var mu sync.Mutex
	var wg sync.WaitGroup
	for id, config := range targets {
		if verifyErrs[id] != nil {
			continue
		}
		wg.Go(func() {
			err := verify(config)
			mu.Lock()
			verifyErrs[id] = err
			mu.Unlock()
		})
	}
	wg.Wait()

	imported, err := s.Update(func(set *Set) error {
		for id, config := range targets {
			if err := verifyErrs[id]; err != nil {
				config = rst.MarkUnavailable(config, notVerifiedAtImport+err.Error())
			}
			set.Live[id] = config
		}
		return nil
	})
	if err != nil {
		return Set{}, err
	}
	for _, id := range slices.Sorted(maps.Keys(imported.Live)) {
		name := imported.Live[id].GetName()
		if err := verifyErrs[id]; err != nil {
			log.Error("imported remote storage target from the configuration file, but it is unavailable because it could not be verified (hint: fix it with 'beegfs remote target modify', then run 'beegfs remote target set-state <id> available')", zap.Uint32("rstID", id), zap.String("name", name), zap.Error(err))
			continue
		}
		log.Info("imported remote storage target from the configuration file", zap.Uint32("rstID", id), zap.String("name", name))
	}
	return imported, nil
}
