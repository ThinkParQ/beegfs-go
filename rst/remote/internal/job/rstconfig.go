package job

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/rstdb"
	"github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// CreateRST, UpdateRST and DeleteRST change the RSTs this Remote serves. Each one runs the same
// steps, under rstConfigMu so changes never interleave:
//  1. Check the structure of the request against the stored set: IDs, names, types, the backend a
//     target names, a setting that both a target and its backend set (rst.CheckOwnerConflicts),
//     and the compare-and-swap of a modify. A mistake here is refused, because the set cannot
//     store it.
//  2. Verify the change (see rstverify.go): check the target without contacting its store
//     (rst.CheckStoredTarget), then contact the store. A failed verify refuses the change, unless
//     the caller allows Remote to store it marked unavailable. Marking a target unavailable is not
//     verified, so it works while the store is down.
//  3. Run the bucket step in the target's store, when the change has one (see rstbucket.go).
//     Today only create has one: it creates the target's bucket, or with adopt checks that it
//     exists.
//  4. Store the changed set in rstDB. The database is the source of truth, so a crash after this
//     step applies the change at the next start. When storing fails, the bucket step is undone.
//  5. Apply the stored set to the live providers and push it to every worker node
//     (workermgr.ApplyRSTs). Remote checks every live target again here (rstdb.Set.CheckedLive).
//     One that fails is applied unavailable, with the error as its reason, so a change that made a
//     target invalid never stops Remote from serving the others.
//
// Steps 2 and 3 contact the store. They run under rstConfigMu, so the set cannot change in between,
// but never inside the rstDB.Update callback, which holds the MapStore entry lock. The lock also
// keeps two creates of one bucket from racing. Without it, both could see "created" in a store that
// answers 200 for an existing bucket. One undo could then delete the bucket the other target was
// just stored with.
//
// AdoptRSTBuckets creates many targets with the same steps. Its bucket step only lists the store,
// so it has nothing to undo.
//
// They return gRPC status errors, so the server passes them to the caller as they are.
//
// The job manager owns these operations, rather than the worker manager, because two of the checks
// read the path DB: a modify that moves the target, and a delete dry run, count the target's
// unfinished jobs (countUnfinishedJobs).
//
// Every check about what a target does runs on its effective configuration (see rstdb), because
// that is what its provider is built from. CreateRSTBackend, UpdateRSTBackend and DeleteRSTBackend
// change backends with the same steps. Only a backend modify can change a target, so only its
// verify also checks targets (checkTargets). VerifyRSTBackend takes none of these steps and no
// lock.

// CreateRSTOptions holds the choices of a create beyond the target itself.
type CreateRSTOptions struct {
	// Force allows an explicit ID that belonged to a deleted target.
	Force bool
	// Adopt keeps the target's objects in a bucket that already exists, instead of creating one.
	Adopt bool
	// Bucket sets up a bucket the create makes. It must be empty with Adopt, and may not remove
	// tags, because a new bucket has none.
	Bucket rst.BucketChanges
	// AllowUnavailable stores the target marked unavailable when its verify fails (see unverified).
	// A type with buckets cannot use it, because its bucket step needs the store.
	AllowUnavailable bool
}

// CreateRST adds config as a new RST, and creates or adopts its bucket (createBucketStep). The
// rules for the ID and name:
//   - When config has no ID, the next ID that was never used is assigned, counting deleted RSTs,
//     so a deleted RST's ID is never handed out on its own.
//   - When config has no name, it is named rst.GenerateTargetName of its ID.
//   - A backend config names must exist and have the same type.
//
// An explicit ID that belonged to a deleted RST is refused unless opts.Force is set. Stubs, file
// metadata and jobs may still name that ID, and every one of them would then refer to the new RST.
// With force:
//   - The new RST replaces the delete record, so the deleted RST no longer shows in the list of
//     deleted RSTs.
//   - Its unfinished jobs are no longer cancelled. They continue on the new RST, the same way they
//     do after a forced modify that moves an RST.
//
// To revive a deleted RST in its old bucket, the caller gives its ID, Force and Adopt.
func (m *Manager) CreateRST(ctx context.Context, config *flex.RemoteStorageTarget, opts CreateRSTOptions) (*beeremote.CreateRSTResponse, error) {
	m.rstConfigMu.Lock()
	defer m.rstConfigMu.Unlock()

	// Step 1: check the request against the stored set. Every config writer holds rstConfigMu, so
	// the set cannot change before step 4, which still checks that the ID is free.
	config = rst.NormalizeConfig(config)
	set, err := m.loadRSTs()
	if err != nil {
		return nil, err
	}
	if err := m.checkCreateOptions(config, opts); err != nil {
		return nil, err
	}
	id := config.GetId()
	var replaced *rstdb.Deleted
	var reusedUnfinished int64
	if id == rst.JobBuilderRstId {
		next, ok := set.NextID()
		if !ok {
			return nil, status.Error(codes.ResourceExhausted, "every remote storage target ID is in use or belonged to a deleted target")
		}
		id = next
		config.SetId(id)
	} else if _, ok := set.Live[id]; ok {
		return nil, status.Errorf(codes.AlreadyExists, "remote storage target ID %d is already in use", id)
	} else if deleted, ok := set.Deleted[id]; ok {
		if !opts.Force {
			return nil, status.Errorf(codes.AlreadyExists, "ID %d belonged to deleted remote storage target %q, and stubs, file metadata and jobs may still name it (hint: use force to reuse the ID anyway, or omit the ID)", id, deleted.Config.GetName())
		}
		unfinished, err := m.countUnfinishedJobs(ctx, id)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "unable to count the unfinished jobs of the deleted target: %s", err)
		}
		replaced = &deleted
		reusedUnfinished = unfinished
	}
	// A type no client supports could never be set up, and a setting with two sources has no one
	// value, so allow_unavailable cannot store either.
	if err := rst.CheckConfigurableType(config); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := checkTargetOwners(config, ""); err != nil {
		return nil, err
	}
	if err := checkNewTargetName(config, ""); err != nil {
		return nil, err
	}
	if config.GetName() == "" {
		config.SetName(rst.GenerateTargetName(id))
	}
	effective, err := resolveTarget(config, &set)
	if err != nil {
		return nil, err
	}

	// Step 2: verify. The bucket is not checked here, because the bucket step makes it, or with
	// adopt checks it.
	label := rst.TargetLabel(id, config.GetName())
	note, verifyErr := m.verifyTarget(ctx, config, set.Backends[config.GetBackend()], effective, false)
	verifyError := ""
	if verifyErr != nil {
		if _, manages := m.bucketManagerOf(config); manages {
			return nil, status.Errorf(verifyCode(verifyErr), "%s was not created, because Remote could not verify it, and its bucket cannot be created or checked without reaching its store: %s", label, verifyErr)
		}
		if config, err = unverified(config, label, verifyErr, opts.AllowUnavailable); err != nil {
			return nil, err
		}
		verifyError = verifyErr.Error()
		if effective, err = resolveTarget(config, &set); err != nil {
			return nil, err
		}
	}

	// Step 3: the bucket step.
	bucket, undo, err := m.createBucketStep(ctx, effective, opts.Adopt, opts.Bucket)
	if err != nil {
		return nil, err
	}

	// Step 4: store the target, or undo the bucket step.
	set, err = m.updateRSTs(func(set *rstdb.Set) error {
		if _, ok := set.Live[id]; ok {
			return status.Errorf(codes.AlreadyExists, "remote storage target ID %d is already in use", id)
		}
		if _, ok := set.Deleted[id]; ok && replaced == nil {
			return status.Errorf(codes.AlreadyExists, "ID %d belonged to a deleted remote storage target", id)
		}
		delete(set.Deleted, id)
		set.Live[id] = config
		return nil
	})
	if err != nil {
		return nil, undoBucketStep(ctx, bucket, undo, err)
	}
	if replaced != nil {
		m.log.Warn("created remote storage target with the ID of a deleted one, its unfinished jobs continue on the new target", zap.Uint32("rstID", id), zap.String("name", config.GetName()), zap.String("deletedName", replaced.Config.GetName()), zap.Int64("unfinishedJobs", reusedUnfinished), zap.String("bucket", bucket.GetName()), zap.Stringer("bucketAction", bucket.GetAction()))
	} else {
		m.log.Info("created remote storage target", zap.Uint32("rstID", id), zap.String("name", config.GetName()), zap.String("bucket", bucket.GetName()), zap.Stringer("bucketAction", bucket.GetAction()))
	}

	// Step 5: apply.
	apply, err := m.applyRSTs(ctx, set)
	return &beeremote.CreateRSTResponse{Rst: config, Effective: m.appliedEffective(id, effective), Bucket: bucket, Apply: apply, ReusedUnfinishedJobs: reusedUnfinished, VerifyNote: note, VerifyError: verifyError}, err
}

// checkCreateOptions returns InvalidArgument when opts do not fit config's type or each other. It
// reads only the request, so CreateRST runs it before any other check. The rules:
//   - Adopt and bucket settings need a type that can manage buckets.
//   - Adopt uses a bucket as it is, so it takes no bucket settings.
//   - A new bucket has no tags, so a create cannot remove any.
//   - Adopt needs the bucket to adopt. Adopting every unused bucket of a backend is a separate
//     request (AdoptRSTBuckets), because it creates many targets.
func (m *Manager) checkCreateOptions(config *flex.RemoteStorageTarget, opts CreateRSTOptions) error {
	_, manages := m.bucketManagerOf(config)
	if !manages {
		if opts.Adopt || !opts.Bucket.IsEmpty() {
			return status.Errorf(codes.InvalidArgument, "remote storage target type %s has no bucket Remote can manage, so adopt and bucket settings do not apply", rst.TypeName(config))
		}
		return nil
	}
	if opts.Adopt && !opts.Bucket.IsEmpty() {
		return status.Error(codes.InvalidArgument, "adopt uses an existing bucket as it is, so it takes no bucket settings")
	}
	if opts.Bucket.RemovesTags() {
		return status.Error(codes.InvalidArgument, "a new bucket has no tags, so a create cannot remove any")
	}
	setting, _ := bucketSettingOf(config)
	if opts.Adopt && setting.Get(config) == "" && config.GetBackend() != "" {
		return status.Errorf(codes.InvalidArgument, "adopt needs the %s to adopt (hint: adopting every unused bucket of a backend is a separate request, AdoptRSTBuckets)", setting.Key)
	}
	return nil
}

// AdoptRSTBuckets creates one target for each unused bucket in the store of template's backend,
// and returns them with the buckets it skipped. template is a target definition that names a
// backend, and names no ID, no name and no bucket. Each new target is a copy of template, with:
//   - the bucket setting holding the bucket's real name
//   - the next ID that was never used (see CreateRST)
//   - the name rst.GenerateTargetName of that ID
//
// A bucket is unused when no live or deleted target uses it (unusedBuckets). Every new target is
// validated before any is stored. One that fails validation fails the whole request, and nothing
// is stored. With dryRun the targets are returned but not stored.
//
// No unused bucket fails with FailedPrecondition, unless dryRun is set. A dry run then returns an
// empty list, so a preview of a store that has nothing to adopt is not an error.
//
// rstConfigMu is held from the list to the store, so the buckets found unused stay unused until
// the targets that adopt them are stored.
func (m *Manager) AdoptRSTBuckets(ctx context.Context, template *flex.RemoteStorageTarget, dryRun bool) (*beeremote.AdoptRSTBucketsResponse, error) {
	template = rst.NormalizeConfig(template)
	buckets, manages := m.bucketManagerOf(template)
	setting, _ := bucketSettingOf(template)
	switch {
	case !manages:
		return nil, status.Errorf(codes.InvalidArgument, "remote storage target type %s has no buckets Remote can adopt", rst.TypeName(template))
	case template.GetId() != rst.JobBuilderRstId:
		return nil, status.Error(codes.InvalidArgument, "each adopted bucket gets the next free ID, so the template cannot name one")
	case template.GetName() != "":
		return nil, status.Error(codes.InvalidArgument, "each adopted bucket gets a generated name, so the template cannot name one")
	case setting.Get(template) != "":
		return nil, status.Errorf(codes.InvalidArgument, "the template names %s %q (hint: create a target with adopt to adopt one bucket)", setting.Key, setting.Get(template))
	}
	// Without a backend the owner rules count the bucket as missing, so this also refuses a
	// template that names no backend.
	hint := ""
	if template.GetBackend() == "" {
		hint = "adopting every unused bucket needs a backend, whose store holds the buckets"
	}
	if err := rst.CheckTargetDefinition(template, true); err != nil {
		return nil, invalidTemplate(err, hint)
	}

	m.rstConfigMu.Lock()
	defer m.rstConfigMu.Unlock()

	// Resolve the template, and find the unused buckets of its store.
	set, err := m.loadRSTs()
	if err != nil {
		return nil, err
	}
	store, err := rst.Resolve(template, set.Backends)
	if err != nil {
		return nil, invalidTemplate(err, "")
	}
	listCtx, cancel := context.WithTimeout(ctx, bucketRequestTimeout)
	defer cancel()
	unused, skipped, err := unusedBuckets(listCtx, set, buckets, setting, store)
	if err != nil {
		return nil, err
	}
	response := &beeremote.AdoptRSTBucketsResponse{Skipped: skipped}
	if len(unused) == 0 {
		if dryRun {
			return response, nil
		}
		return nil, status.Errorf(codes.FailedPrecondition, "backend %q has no unused bucket to adopt: %s", template.GetBackend(), describeSkipped(skipped))
	}

	// Build and validate every target before storing any. working tracks the IDs taken so far, so
	// NextID hands out consecutive IDs.
	working := rstdb.Set{Live: maps.Clone(set.Live), Backends: set.Backends, Deleted: set.Deleted}
	for _, name := range unused {
		config := proto.Clone(template).(*flex.RemoteStorageTarget)
		if err := setting.Set(config, name); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "unable to adopt bucket %q: %s", name, err)
		}
		id, ok := working.NextID()
		if !ok {
			return nil, status.Error(codes.ResourceExhausted, "every remote storage target ID is in use or belonged to a deleted target")
		}
		config.SetId(id)
		config.SetName(rst.GenerateTargetName(id))
		effective, err := m.checkAdoptedTarget(ctx, config, &working)
		if err != nil {
			return nil, err
		}
		working.Live[id] = config
		response.Adopted = append(response.Adopted, &beeremote.AdoptRSTBucketsResponse_Adopted{Rst: config, Effective: effective})
	}
	if dryRun {
		return response, nil
	}

	// Store every target at once.
	set, err = m.updateRSTs(func(set *rstdb.Set) error {
		for _, adopted := range response.Adopted {
			id := adopted.GetRst().GetId()
			_, live := set.Live[id]
			_, deleted := set.Deleted[id]
			if live || deleted {
				return status.Errorf(codes.Aborted, "remote storage target ID %d was taken while the buckets were adopted, retry the request", id)
			}
			set.Live[id] = adopted.GetRst()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, adopted := range response.Adopted {
		m.log.Info("created remote storage target for an adopted bucket", zap.Uint32("rstID", adopted.GetRst().GetId()), zap.String("name", adopted.GetRst().GetName()), zap.String("bucket", setting.Get(adopted.GetRst())))
	}

	// Apply once for every target.
	response.Apply, err = m.applyRSTs(ctx, set)
	return response, err
}

// UpdateRST replaces the definition of the RST config.Id names. config and expected are
// definitions: only the values the RST sets itself. expected is the definition the caller read
// before it made its change. The update is refused when the stored definition no longer matches it,
// because someone else changed the RST in between. The type of an RST cannot change. config may
// name another backend of the same type, or none.
//
// A change to where the RST keeps its objects (see rst.IdentityChanged) is refused while unfinished
// jobs use the RST, unless force is set. Those jobs may refer to remote paths the change moves. The
// old and new effective configurations are compared, so a change of backend counts too.
//
// The change is verified with the bucket (see needsVerify and unverified).
func (m *Manager) UpdateRST(ctx context.Context, config *flex.RemoteStorageTarget, expected *flex.RemoteStorageTarget, force bool, allowUnavailable bool) (*beeremote.UpdateRSTResponse, error) {
	m.rstConfigMu.Lock()
	defer m.rstConfigMu.Unlock()

	// Step 1: check the structure of the change against the stored set. Every config writer holds
	// rstConfigMu, so the set cannot change before step 4, which still checks it did not.
	config = rst.NormalizeConfig(config)
	id := config.GetId()
	set, err := m.loadRSTs()
	if err != nil {
		return nil, err
	}
	stored, ok := set.Live[id]
	if !ok {
		return nil, rstNotFound(&set, id)
	}
	// Definitions are compared normalized. A definition imported from the TOML file may be stored
	// without the empty policies NormalizeConfig fills in.
	stored = rst.NormalizeConfig(stored)
	if !proto.Equal(stored, rst.NormalizeConfig(expected)) {
		return nil, status.Errorf(codes.Aborted, "remote storage target %d was changed by someone else, read it again and retry", id)
	}
	if stored.WhichType() != config.WhichType() {
		return nil, status.Errorf(codes.InvalidArgument, "the type of remote storage target %d cannot change (hint: delete it and create a new one)", id)
	}
	if err := checkNewTargetName(config, stored.GetName()); err != nil {
		return nil, err
	}
	before, err := set.Effective(id)
	if err != nil {
		// A target whose backend does not resolve may still be fixed, by a change that names
		// another backend or none. So it is compared as its definition.
		before = stored
	}
	// Removing the backend keeps what the RST inherited, as its own values. Remote fills them in
	// here, from the old backend's definition it holds under its lock, rather than trusting values
	// the caller read earlier. A backend changed in between would otherwise leave the RST with the
	// backend's old values, and no compare-and-swap covers backends.
	//
	// The values come from the backend, not from before. before also holds the RST's own old
	// values, so it would refill any value the same change clears. A cleared value falls back to the
	// backend's, as it would have with the backend kept. The backend's unavailable is not kept,
	// because it is the backend's state, not the RST's.
	if stored.GetBackend() != "" && config.GetBackend() == "" {
		withOldBackend := proto.Clone(config).(*flex.RemoteStorageTarget)
		withOldBackend.SetBackend(stored.GetBackend())
		resolved, err := rst.Resolve(withOldBackend, set.Backends)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "unable to keep the inherited values of remote storage target %d: %s", id, err)
		}
		resolved = rst.NormalizeConfig(resolved)
		if config.HasUnavailable() {
			resolved.SetUnavailable(config.GetUnavailable())
		} else {
			resolved.ClearUnavailable()
		}
		config = resolved
	}
	if t, ok := rst.TargetTypeOf(config); ok && rst.BucketChanged(t, stored, config) {
		setting, _ := rst.BucketSettingOf(t)
		return nil, status.Errorf(codes.InvalidArgument, "the %s of remote storage target %d cannot change, because create made or checked it (hint: delete the target, then create it again with its ID, force, adopt and the new %s)", setting.Key, id, setting.Key)
	}
	if err := checkTargetOwners(config, stored.GetBackend()); err != nil {
		return nil, err
	}
	effective, err := resolveTarget(config, &set)
	if err != nil {
		return nil, err
	}
	var moved []uint32
	if rst.IdentityChanged(before, effective) {
		moved = []uint32{id}
	}
	if err := m.refuseStrandingMove(ctx, moved, force); err != nil {
		return nil, err
	}

	// Step 2: verify, unless the change only marks the target unavailable.
	result := &beeremote.UpdateRSTResponse{}
	if needsVerify(stored, config) {
		note, verifyErr := m.verifyTarget(ctx, config, set.Backends[config.GetBackend()], effective, true)
		result.VerifyNote = note
		if verifyErr != nil {
			if config, err = unverified(config, rst.TargetLabel(id, config.GetName()), verifyErr, allowUnavailable); err != nil {
				return nil, err
			}
			result.VerifyError = verifyErr.Error()
		}
	}

	// Step 4: store the change.
	set, err = m.updateRSTs(func(set *rstdb.Set) error {
		current, ok := set.Live[id]
		if !ok || !proto.Equal(rst.NormalizeConfig(current), stored) {
			return status.Errorf(codes.Aborted, "remote storage target %d was changed by someone else, read it again and retry", id)
		}
		set.Live[id] = config
		return nil
	})
	if err != nil {
		return nil, err
	}
	m.log.Info("updated remote storage target", zap.Uint32("rstID", id), zap.String("name", config.GetName()), zap.String("verifyError", result.VerifyError))

	// Step 5: apply.
	result.Apply, err = m.applyRSTs(ctx, set)
	result.Effective = m.appliedEffective(id, effective)
	return result, err
}

// DeleteRST deletes the RST id and returns how many unfinished jobs use it. With dryRun it only
// counts them.
//
// The jobs are not cancelled here. Each one is cancelled the next time Remote looks the RST up
// for it, and is undone through the RST's retired provider (see rstlookup.go). reason is recorded
// with the RST, and every such job and every refused new request reports it.
func (m *Manager) DeleteRST(ctx context.Context, id uint32, reason string, dryRun bool) (int64, *beeremote.ApplyResult, error) {
	if err := rst.CheckText("reason", reason, rst.MaxReasonLength); err != nil {
		return 0, nil, status.Error(codes.InvalidArgument, err.Error())
	}
	// The count reads every path entry, which can take seconds. It only informs the caller, and
	// decides nothing, so it runs before rstConfigMu is taken, and other changes need not wait for
	// it. A dry run never takes the lock. The count may miss a job that starts or ends meanwhile.
	current, err := m.loadRSTs()
	if err != nil {
		return 0, nil, err
	}
	if _, ok := current.Live[id]; !ok {
		return 0, nil, rstNotFound(&current, id)
	}
	unfinished, err := m.countUnfinishedJobs(ctx, id)
	if err != nil {
		return 0, nil, status.Errorf(codes.Internal, "unable to count unfinished jobs: %s", err)
	}
	if dryRun {
		return unfinished, nil, nil
	}

	m.rstConfigMu.Lock()
	defer m.rstConfigMu.Unlock()
	set, err := m.updateRSTs(func(set *rstdb.Set) error {
		if _, ok := set.Live[id]; !ok {
			return rstNotFound(set, id)
		}
		effective, err := set.Effective(id)
		if err != nil {
			return status.Error(codes.Internal, err.Error())
		}
		delete(set.Live, id)
		set.Deleted[id] = rstdb.Deleted{Config: effective, Reason: reason, DeletedAt: time.Now()}
		return nil
	})
	if err != nil {
		return 0, nil, err
	}
	m.log.Info("deleted remote storage target", zap.Uint32("rstID", id), zap.String("reason", reason), zap.Int64("unfinishedJobs", unfinished))
	apply, err := m.applyRSTs(ctx, set)
	return unfinished, apply, err
}

// CreateRSTBackend adds backend as a new backend, and returns it as stored. It is refused when
// another backend has its name, or when its structure is not a backend's (checkBackendStructure).
// The backend is verified first (verifyBackend). Nothing is applied, because no target names a new
// backend yet.
func (m *Manager) CreateRSTBackend(ctx context.Context, backend *flex.RemoteStorageTarget, allowUnavailable bool) (*beeremote.CreateRSTBackendResponse, error) {
	backend = rst.NormalizeConfig(backend)
	if err := checkBackendStructure(backend); err != nil {
		return nil, err
	}
	name := backend.GetName()

	m.rstConfigMu.Lock()
	defer m.rstConfigMu.Unlock()
	set, err := m.loadRSTs()
	if err != nil {
		return nil, err
	}
	if _, ok := set.Backends[name]; ok {
		return nil, status.Errorf(codes.AlreadyExists, "remote storage backend %q already exists", name)
	}
	note, verifyErr := m.verifyBackend(ctx, backend)
	response := &beeremote.CreateRSTBackendResponse{VerifyNote: note}
	if verifyErr != nil {
		if backend, err = unverified(backend, fmt.Sprintf("remote storage backend %q", name), verifyErr, allowUnavailable); err != nil {
			return nil, err
		}
		response.VerifyError = verifyErr.Error()
	}
	_, err = m.updateRSTs(func(set *rstdb.Set) error {
		if _, ok := set.Backends[name]; ok {
			return status.Errorf(codes.AlreadyExists, "remote storage backend %q already exists", name)
		}
		set.Backends[name] = backend
		return nil
	})
	if err != nil {
		return nil, err
	}
	m.log.Info("created remote storage backend", zap.String("name", name), zap.String("verifyError", response.VerifyError))
	response.Backend = backend
	return response, nil
}

// UpdateRSTBackend replaces the backend called name with backend. expected is the backend the
// caller read. The update is refused when the stored backend no longer matches it.
//
// Rules:
//   - The type cannot change.
//   - A new name renames the backend. Every target that names it is changed to name the new one, in
//     the same update. The new name must be free.
//   - Its structure is a backend's (checkBackendStructure).
//   - A change that moves where a target that names the backend keeps its objects is refused while
//     that target has unfinished jobs, unless force is set, as UpdateRST refuses it.
//   - The change is verified (needsVerify): the backend itself (verifyBackend), then every target
//     whose effective configuration the change alters (checkTargets). With allowUnavailable, a
//     target that fails its check is stored as it is, and applied unavailable
//     (rstdb.Set.CheckedLive).
func (m *Manager) UpdateRSTBackend(ctx context.Context, name string, backend *flex.RemoteStorageTarget, expected *flex.RemoteStorageTarget, force bool, allowUnavailable bool) (*beeremote.UpdateRSTBackendResponse, error) {
	backend = rst.NormalizeConfig(backend)
	if err := checkBackendStructure(backend); err != nil {
		return nil, err
	}

	m.rstConfigMu.Lock()
	defer m.rstConfigMu.Unlock()

	// Step 1: check the structure, and make the change on a working copy of the set. Every config
	// writer holds rstConfigMu, so the set cannot change before step 4, which still checks it did
	// not.
	set, err := m.loadRSTs()
	if err != nil {
		return nil, err
	}
	stored, ok := set.Backends[name]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "remote storage backend %q does not exist", name)
	}
	stored = rst.NormalizeConfig(stored)
	if !proto.Equal(stored, rst.NormalizeConfig(expected)) {
		return nil, status.Errorf(codes.Aborted, "remote storage backend %q was changed by someone else, read it again and retry", name)
	}
	if stored.WhichType() != backend.WhichType() {
		return nil, status.Errorf(codes.InvalidArgument, "the type of remote storage backend %q cannot change (hint: create a new backend and point its targets at it)", name)
	}
	working := workingCopy(&set)
	before, err := effectiveOf(working, working.TargetsUsing(name))
	if err != nil {
		return nil, err
	}
	if err := replaceBackend(working, name, backend); err != nil {
		return nil, err
	}
	affected, moved, err := effectiveChanges(working, before)
	if err != nil {
		return nil, err
	}
	if err := m.refuseStrandingMove(ctx, moved, force); err != nil {
		return nil, err
	}

	// Step 2: verify, unless the change only marks the backend unavailable.
	result := &beeremote.UpdateRSTBackendResponse{AffectedTargets: affected}
	if needsVerify(stored, backend) {
		label := fmt.Sprintf("remote storage backend %q", name)
		note, backendErr := m.verifyBackend(ctx, backend)
		result.VerifyNote = note
		switch {
		case backendErr != nil:
			if backend, err = unverified(backend, label, backendErr, allowUnavailable); err != nil {
				return nil, err
			}
			result.VerifyError = backendErr.Error()
		default:
			targetsErr := m.checkTargets(ctx, working, affected)
			if targetsErr != nil && !allowUnavailable {
				return nil, status.Errorf(verifyCode(targetsErr), "%s was not changed: %s", label, targetsErr)
			}
			if targetsErr != nil {
				result.VerifyError = targetsErr.Error()
			}
		}
	}

	// Step 4: store the change.
	set, err = m.updateRSTs(func(set *rstdb.Set) error {
		current, ok := set.Backends[name]
		if !ok || !proto.Equal(rst.NormalizeConfig(current), stored) {
			return status.Errorf(codes.Aborted, "remote storage backend %q was changed by someone else, read it again and retry", name)
		}
		return replaceBackend(set, name, backend)
	})
	if err != nil {
		return nil, err
	}
	m.log.Info("updated remote storage backend", zap.String("name", name), zap.String("newName", backend.GetName()), zap.Uint32s("affectedRSTs", affected), zap.String("verifyError", result.VerifyError))

	// Step 5: apply.
	result.Apply, err = m.applyRSTs(ctx, set)
	return result, err
}

// replaceBackend replaces the backend called name in set with backend. When backend has another
// name, it renames the backend, and every target that names it is changed to name the new one
// (relinkTargets). The new name must be free. UpdateRSTBackend runs it on a working copy to check
// the change, then on the stored set to make it.
func replaceBackend(set *rstdb.Set, name string, backend *flex.RemoteStorageTarget) error {
	newName := backend.GetName()
	delete(set.Backends, name)
	if newName != name {
		if _, taken := set.Backends[newName]; taken {
			return status.Errorf(codes.AlreadyExists, "remote storage backend %q already exists", newName)
		}
		relinkTargets(set, name, newName)
	}
	set.Backends[newName] = backend
	return nil
}

// DeleteRSTBackend removes the backend called name. It is refused while any target names the
// backend, and the error lists those targets. An admin first gives each one another backend, or
// removes its backend, which keeps the values it inherited (see UpdateRST). So a delete never
// changes a target's effective configuration, and there is nothing to check or apply.
//
// Unlike a target, a backend keeps no delete record, because nothing outside rstDB names it.
func (m *Manager) DeleteRSTBackend(ctx context.Context, name string) error {
	m.rstConfigMu.Lock()
	defer m.rstConfigMu.Unlock()

	_, err := m.updateRSTs(func(set *rstdb.Set) error {
		if _, ok := set.Backends[name]; !ok {
			return status.Errorf(codes.NotFound, "remote storage backend %q does not exist", name)
		}
		if users := set.TargetsUsing(name); len(users) > 0 {
			return status.Errorf(codes.FailedPrecondition, "remote storage backend %q is used by remote storage targets %s (hint: give each one another backend, or run 'beegfs remote target modify <id> --backend=', which keeps the values it inherits)", name, joinIDs(users))
		}
		delete(set.Backends, name)
		return nil
	})
	if err != nil {
		return err
	}
	m.log.Info("deleted remote storage backend", zap.String("name", name))
	return nil
}

const (
	// DefaultVerifyTimeout bounds one verify: of a target or backend change, of a TOML target at
	// the import, and of a backend on each host when the caller of VerifyRSTBackend sets no
	// timeout. A store that answers at all answers within seconds. The rest covers the SDK's
	// connect timeout to an endpoint that drops packets.
	DefaultVerifyTimeout = 30 * time.Second
	// maxVerifyTimeout bounds what a caller may ask for, so a verify cannot hold a server
	// goroutine and a connection to every node for an unbounded time.
	maxVerifyTimeout = 5 * time.Minute
)

// VerifyRSTBackend checks that the stored backend called name reaches its store, from this
// Remote and from every worker node (see workermgr.VerifyBackend). timeout bounds each host. 0
// means DefaultVerifyTimeout.
//
// The backend is read without rstConfigMu. Verify contacts the store and every node, so it must not
// hold up a change. A change made while it runs does not affect the result, which is for the
// definition read at the start.
func (m *Manager) VerifyRSTBackend(ctx context.Context, name string, timeout time.Duration) ([]*beeremote.VerifyRSTBackendResponse_HostResult, error) {
	switch {
	case timeout == 0:
		timeout = DefaultVerifyTimeout
	case timeout > maxVerifyTimeout:
		return nil, status.Errorf(codes.InvalidArgument, "the verify timeout can be at most %s", maxVerifyTimeout)
	}
	set, err := m.loadRSTs()
	if err != nil {
		return nil, err
	}
	backend, ok := set.Backends[name]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "remote storage backend %q does not exist", name)
	}
	return m.workerManager.VerifyBackend(ctx, backend, timeout), nil
}

// checkTargetOwners refuses a target definition that sets a setting its backend owns
// (rst.CheckOwnerConflicts). storedBackend is the backend the stored definition names, or "" for a
// create. Only a target that names a backend can conflict. When the change gives the target that
// backend, the error says the same change must clear the target's own connection settings.
func checkTargetOwners(config *flex.RemoteStorageTarget, storedBackend string) error {
	err := rst.CheckOwnerConflicts(config, rst.TargetRole(config.GetBackend() != "", false))
	if err == nil {
		return nil
	}
	if config.GetBackend() != storedBackend {
		return status.Errorf(codes.InvalidArgument, "%s (hint: a target that gets a backend must clear its own connection settings in the same change)", err)
	}
	return status.Error(codes.InvalidArgument, err.Error())
}

// checkBackendStructure checks what a backend must be for the set to store it: it has a valid name,
// no ID, a registered type, names no backend, and sets no setting a target owns
// (rst.CheckOwnerConflicts). The name is the key targets refer to the backend by, so it cannot be
// stored wrong. The rest of what a backend must be, such as the settings its type requires, is
// checked by its verify (rst.VerifyBackend), and by rst.BackendUnavailable whenever it is read.
func checkBackendStructure(backend *flex.RemoteStorageTarget) error {
	if err := rst.CheckName("remote storage backend", backend.GetName()); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if backend.GetId() != 0 {
		return status.Error(codes.InvalidArgument, "a remote storage backend has no ID")
	}
	if _, ok := rst.TargetTypeOf(backend); !ok {
		return status.Errorf(codes.InvalidArgument, "%s configurations cannot be backends", rst.TypeName(backend))
	}
	if backend.GetBackend() != "" {
		return status.Errorf(codes.InvalidArgument, "a backend cannot name a backend (it names %q)", backend.GetBackend())
	}
	if err := rst.CheckOwnerConflicts(backend, rst.BackendDefinition); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return nil
}

// relinkTargets makes every target in set that names the backend called from name the backend to
// instead. A rename uses it.
func relinkTargets(set *rstdb.Set, from string, to string) {
	for _, config := range set.Live {
		if config.GetBackend() == from {
			config.SetBackend(to)
		}
	}
}

// effectiveOf returns the effective configuration of each target in ids.
func effectiveOf(set *rstdb.Set, ids []uint32) (map[uint32]*flex.RemoteStorageTarget, error) {
	effective := make(map[uint32]*flex.RemoteStorageTarget, len(ids))
	for _, id := range ids {
		config, err := set.Effective(id)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		effective[id] = config
	}
	return effective, nil
}

// effectiveChanges runs after a backend change was made to set, and before set is stored. before
// holds the effective configuration of every target that names the backend, read before the change.
// It returns, each sorted:
//   - affected: the targets whose effective configuration changed.
//   - moved: the affected targets that now keep their objects somewhere else (rst.IdentityChanged).
//
// It returns an error when an affected target's new effective configuration does not resolve. The
// caller passes moved to refuseStrandingMove, and checks affected with checkTargets.
func effectiveChanges(set *rstdb.Set, before map[uint32]*flex.RemoteStorageTarget) (affected []uint32, moved []uint32, err error) {
	affected = []uint32{}
	moved = []uint32{}
	for _, id := range slices.Sorted(maps.Keys(before)) {
		after, err := resolveTarget(set.Live[id], set)
		if err != nil {
			return nil, nil, err
		}
		if proto.Equal(rst.NormalizeConfig(before[id]), rst.NormalizeConfig(after)) {
			continue
		}
		affected = append(affected, id)
		if rst.IdentityChanged(before[id], after) {
			moved = append(moved, id)
		}
	}
	return affected, moved, nil
}

// refuseStrandingMove refuses a change that moves where the targets in moved keep their objects
// (rst.IdentityChanged), while any of them has unfinished jobs. Those jobs may refer to remote
// paths the change moves. Its inputs:
//   - moved: UpdateRST passes the one target it changes. UpdateRSTBackend passes every target whose
//     effective configuration moves.
//   - force: allows the change without reading the path DB.
//
// It counts the jobs of every target in one read of the path DB. The FailedPrecondition error names
// each target that has some.
func (m *Manager) refuseStrandingMove(ctx context.Context, moved []uint32, force bool) error {
	if force || len(moved) == 0 {
		return nil
	}
	counts, err := m.countUnfinishedJobsOf(ctx, moved)
	if err != nil {
		return status.Errorf(codes.Internal, "unable to check for unfinished jobs: %s", err)
	}
	inUse := []string{}
	for _, id := range moved {
		if counts[id] > 0 {
			inUse = append(inUse, fmt.Sprintf("target %d has %d", id, counts[id]))
		}
	}
	if len(inUse) == 0 {
		return nil
	}
	return status.Errorf(codes.FailedPrecondition, "the change may strand unfinished jobs, because it moves where their remote storage targets keep objects: %s (hint: use force to change it anyway)", strings.Join(inUse, ", "))
}

func joinIDs(ids []uint32) string {
	text := make([]string, 0, len(ids))
	for _, id := range ids {
		text = append(text, strconv.FormatUint(uint64(id), 10))
	}
	return strings.Join(text, ", ")
}

// updateRSTs stores a change to the set through rstDB.Update, which every change in this file uses.
// change returns gRPC status errors for the request's mistakes. Any other error comes from rstDB
// itself, such as a failed read or write, and is returned as Internal. Without that, gRPC would
// report it as Unknown.
func (m *Manager) updateRSTs(change func(*rstdb.Set) error) (rstdb.Set, error) {
	set, err := m.rstDB.Update(change)
	if err != nil {
		if _, ok := status.FromError(err); !ok {
			return rstdb.Set{}, status.Error(codes.Internal, err.Error())
		}
	}
	return set, err
}

// loadRSTs reads the stored set. A failed read is returned as Internal, as updateRSTs does.
func (m *Manager) loadRSTs() (rstdb.Set, error) {
	set, err := m.rstDB.Load()
	if err != nil {
		return rstdb.Set{}, status.Error(codes.Internal, err.Error())
	}
	return set, nil
}

// invalidTemplate returns the InvalidArgument error for a template AdoptRSTBuckets refuses. A
// template has no ID and no name, so unlike the errors of checkAdoptedTarget and resolveTarget it
// names neither. hint, when not "", is added to the error.
func invalidTemplate(err error, hint string) error {
	if hint != "" {
		return status.Errorf(codes.InvalidArgument, "invalid adopt template: %s (hint: %s)", err, hint)
	}
	return status.Errorf(codes.InvalidArgument, "invalid adopt template: %s", err)
}

// checkAdoptedTarget checks a target AdoptRSTBuckets is about to store, and returns its effective
// configuration. It resolves config with the backends in set (resolveTarget), then checks it
// without contacting the store (rst.CheckStoredTarget). Adopt has no verify of its own, because
// listing the buckets has already reached the store with the same connection. A failure refuses the
// whole adopt, because adopt stores every target at once.
func (m *Manager) checkAdoptedTarget(ctx context.Context, config *flex.RemoteStorageTarget, set *rstdb.Set) (*flex.RemoteStorageTarget, error) {
	effective, err := resolveTarget(config, set)
	if err != nil {
		return nil, err
	}
	if err := m.workerManager.CheckRST(ctx, config, set.Backends[config.GetBackend()], effective); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%s: %s", rst.TargetLabel(config.GetId(), config.GetName()), err)
	}
	return effective, nil
}

// resolveTarget returns the effective configuration of the target definition config, with the
// backends in set. A backend that is missing, or has another type than the target
// (rst.CheckBackendType), is the caller's mistake, so it is reported as an invalid argument. Create
// and update both resolve through here, so both refuse a backend of another type.
func resolveTarget(config *flex.RemoteStorageTarget, set *rstdb.Set) (*flex.RemoteStorageTarget, error) {
	effective, err := rst.Resolve(config, set.Backends)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "remote storage target %d (%s): %s", config.GetId(), config.GetName(), err)
	}
	return effective, nil
}

// checkNewTargetName applies the naming rule (rst.CheckName) to the name of config, when it is set
// and differs from before. before is the name the target had, or "" on create. A stored or imported
// name that predates the rule is kept, so a change that leaves it alone still works. An empty name
// is not checked here: create generates one, and ValidateTarget allows a target without one.
func checkNewTargetName(config *flex.RemoteStorageTarget, before string) error {
	name := config.GetName()
	if name == "" || name == before {
		return nil
	}
	if err := rst.CheckName("remote storage target", name); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return nil
}

// GetRSTDefinitions returns every backend, sorted by name, and every live target as stored, sorted
// by ID. A stored target has only the values it sets itself.
func (m *Manager) GetRSTDefinitions() ([]*flex.RemoteStorageTarget, []*flex.RemoteStorageTarget, error) {
	set, err := m.loadRSTs()
	if err != nil {
		return nil, nil, err
	}
	backends := make([]*flex.RemoteStorageTarget, 0, len(set.Backends))
	for _, name := range slices.Sorted(maps.Keys(set.Backends)) {
		backends = append(backends, set.Backends[name])
	}
	definitions := make([]*flex.RemoteStorageTarget, 0, len(set.Live))
	for _, id := range slices.Sorted(maps.Keys(set.Live)) {
		definitions = append(definitions, set.Live[id])
	}
	return backends, definitions, nil
}

// applyRSTs applies a set just stored in rstDB. The set is already the source of truth, so a
// failure here is reported to the caller and logged, and the next start applies the set. Worker
// nodes and providers only ever get effective configurations.
//
// Every live target is checked again (rstdb.Set.CheckedLive). One that fails is applied
// unavailable, with the error as its reason, and logged. Remote serves the rest.
func (m *Manager) applyRSTs(ctx context.Context, set rstdb.Set) (*beeremote.ApplyResult, error) {
	live, failures := set.CheckedLive(func(definition, backend, effective *flex.RemoteStorageTarget) error {
		return m.workerManager.CheckRST(ctx, definition, backend, effective)
	})
	for _, id := range slices.Sorted(maps.Keys(failures)) {
		m.log.Error("remote storage target cannot be set up, it is unavailable until it is fixed", zap.Uint32("rstID", id), zap.Error(failures[id]))
	}
	apply, err := m.workerManager.ApplyRSTs(ctx, live, set.Deleted)
	if err != nil {
		m.log.Error("the remote storage target change was stored but could not be applied, it applies when Remote restarts", zap.Error(err))
		return nil, status.Errorf(codes.Internal, "the change was stored but could not be applied, it applies when Remote restarts: %s", err)
	}
	return apply, nil
}

func rstNotFound(set *rstdb.Set, id uint32) error {
	if deleted, ok := set.Deleted[id]; ok {
		return status.Errorf(codes.NotFound, "remote storage target %d (%s) was deleted", id, deleted.Config.GetName())
	}
	return status.Errorf(codes.NotFound, "remote storage target %d does not exist", id)
}

// countUnfinishedJobs counts the jobs of RST id that have not ended: every job that is not
// COMPLETED, OFFLOADED or CANCELLED. FAILED, UNKNOWN and RESERVED jobs count, because they may
// still hold a file's lock or need to be undone.
//
// Remote keeps no index of jobs by RST, so this reads every path entry. It runs only for rare
// admin operations, but it may take seconds on a large path DB.
func (m *Manager) countUnfinishedJobs(ctx context.Context, id uint32) (int64, error) {
	counts, err := m.countUnfinishedJobsOf(ctx, []uint32{id})
	if err != nil {
		return 0, err
	}
	return counts[id], nil
}

// countUnfinishedJobsOf counts the unfinished jobs of every RST in ids, in one read of the path DB.
// See countUnfinishedJobs for what counts.
func (m *Manager) countUnfinishedJobsOf(ctx context.Context, ids []uint32) (map[uint32]int64, error) {
	nextEntry, cleanup, err := m.pathStore.GetEntries()
	if err != nil {
		return nil, err
	}
	defer cleanup()

	counts := make(map[uint32]int64, len(ids))
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		entry, err := nextEntry()
		if err != nil {
			return nil, fmt.Errorf("unable to read the path database: %w", err)
		}
		if entry == nil {
			return counts, nil
		}
		for _, job := range entry.Entry.Value {
			id := job.Request.GetRemoteStorageTarget()
			if slices.Contains(ids, id) && !job.InTerminalState() {
				counts[id]++
			}
		}
	}
}
