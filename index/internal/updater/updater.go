// Package updater applies suspect files to the index with gufi_incremental_update, and repairs
// a gap in the event stream with a full rebuild. One run goes at a time: every trigger only
// queues the next run, so a slow run never overlaps the next, and a request made during a run is
// served by the run that follows it.
//
// A normal run starts with the hand-over: it takes the inodes the collector has looked up, writes
// them to a new suspect file, and the collector acknowledges the events the file covers. The run applies that file and any a
// failed run left, and deletes them on success. A repair run passes the tool a time instead of a
// file: the tool stats every entry and rebuilds each directory with anything changed at or after
// that time. A repair limited by time takes no hand-over and touches no suspect file, so it fits
// between two normal runs. The repair that follows a gap passes time 0, so every directory is
// rebuilt. It takes a hand-over too, because the rebuild covers every change made before it
// started. So a full repair replaces the normal run queued before it and deletes the suspect
// files when it succeeds. A normal run requested while it runs waits and runs after it.
//
// Runs start on the interval, on request, or when the collector asks for one, see Due.
//
// The tool walks the whole mount and diffs it against the whole index by inode. It deletes every
// index directory whose inode it does not find in the tree, so it runs only over a mounted BeeGFS,
// see tool. While it runs it parks index directories beside the index, see parkingLot.
package updater

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/cenkalti/backoff/v5"
	"github.com/google/renameio/v2"
	"github.com/thinkparq/protobuf/go/beeindex"
	"go.uber.org/zap"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// MinEvery is the shortest interval a schedule may set. A run with anything to apply walks the
// whole mount, so a shorter interval only queues runs back to back.
const MinEvery = time.Minute

// MaxWorkSizeLimit is the largest Config.MaxWorkSize, in MiB, whose size in bytes fits an int64.
const MaxWorkSizeLimit = math.MaxInt64 >> 20

// parkingPrefix starts the parking lot's name. The dot makes the beegfs CLI skip the lot when it
// looks for the index tree beside it.
const parkingPrefix = ".index-updater-parking-"
const parkingPrefix2 = ".index-updater-parking2-" // the second lane of a split update

type Config struct {
	// Index is the index directory that corresponds to Mount. The tool rebuilds it, and the
	// collector looks the changed directories up in it.
	Index string `mapstructure:"index"`
	Mount string `mapstructure:"mount"`
	// Work holds the suspect files, as suspects-<N>. MaxWorkSize is in MiB of allocated blocks,
	// not bytes written, because it protects the disk.
	Work        string `mapstructure:"work"`
	MaxWorkSize int64  `mapstructure:"max-work-size"`
	Binary      string `mapstructure:"binary"`
	Treesummary string `mapstructure:"treesummary"` // empty skips it
	// Plugin is <entrypoint>:<path>. NoBeegfsMetadata leaves it out of every run, to match an
	// index built with beegfs index create -B.
	Plugin           string `mapstructure:"plugin"`
	NoBeegfsMetadata bool   `mapstructure:"no-beegfs-metadata"`
	Threads          int    `mapstructure:"threads"`
	// The tool's own options, passed through when set. The suspect method, file and time are not
	// among them, because they are how a normal run differs from a repair.
	Compress      bool   `mapstructure:"compress"`
	MaxSubtrees   int    `mapstructure:"max-subtrees"`
	KeepArtifacts string `mapstructure:"keep-artifacts"`
	// Every is the interval at startup. SetSchedule changes it until a restart.
	Every time.Duration `mapstructure:"every"`
	State string        `mapstructure:"state"`
	// Split lets a normal run walk only the changed part of the tree, see split.go.
	Split bool `mapstructure:"split"`
}

// ValidEvery accepts 0, which disables the timer, or at least MinEvery.
func ValidEvery(d time.Duration) error {
	if d != 0 && d < MinEvery {
		return fmt.Errorf("the update interval must be 0, which disables it, or at least %s; got %s", MinEvery, d)
	}
	return nil
}

// state is what survives a restart.
type state struct {
	RepairPending bool `json:"repair_pending"`
	// LastSeq is the highest sequence ID per metadata node in a suspect file on disk. It is saved
	// before the collector acknowledges those events. The collector starts from it after a
	// restart, so events acknowledged after the last checkpoint are not counted as lost.
	LastSeq map[uint32]uint64 `json:"last_seq"`
}

// totals counts the runs since the service started, for Status.
type totals struct {
	runs, repairs, failed uint64
	batches, suspectDirs  uint64 // covered by the hand-overs, and named in the suspect files, of the runs that succeeded
	time                  time.Duration
}

// hold is the failure backoff of one kind of run. Automatic runs of that kind wait until
// notBefore. A requested run does not wait, and a failure of one kind never holds the other back.
type hold struct {
	retry     *backoff.ExponentialBackOff
	notBefore time.Time
}

func newHold() hold {
	h := hold{retry: backoff.NewExponentialBackOff()}
	h.retry.MaxInterval = 10 * time.Minute
	return h
}

type Updater struct {
	cfg     Config
	index   string
	work    string
	lots    []string     // the parking lot of each lane; a whole run uses the first
	mounted func() error // reports why cfg.Mount is not a mounted BeeGFS, or nil
	// collector holds the looked-up inodes, set before Run. See handover.
	collector Collector
	log       *zap.Logger

	mu         sync.Mutex
	st         state
	every      time.Duration
	lastFile   uint64 // number of the newest suspect file on disk
	running    *Run
	nextNormal *Run
	nextRepair *Run
	repairGap  bool // Watch lost events while the running full repair walked the tree
	last       *beeindex.RunSummary
	lastNormal time.Time // start of the last normal run, for the interval
	totals     totals
	normalHold hold
	repairHold hold
	wake       chan struct{}

	paths map[uint64]dirPaths // per suspect file this process wrote, while Splits
}

// Collector is what the hand-over needs from the collector, which looks up each batch of events
// and keeps the inodes it found.
type Collector interface {
	// Take returns the inodes looked up so far and starts an empty set.
	Take() Handover
	// Restore puts back inodes whose hand-over failed, in front of what was looked up since.
	Restore(Handover)
	// Acknowledge acknowledges the events a suspect file on disk covers.
	Acknowledge(Handover)
}

// Handover is what the collector hands over when a run starts: the own inodes of the index
// directories its lookups found, each held once, and the events they came from. The type lives
// here, not in the collector, because the collector imports this package.
type Handover struct {
	Inodes map[uint64]struct{}
	Paths  map[uint64]string // each inode's directory path below the index root, while Splits
	// Delivered is every sequence ID per metadata server the events had, in delivery order.
	Delivered map[uint32][]SeqRange
	Events    int
	Batches   int // the batches looked up into Inodes
}

// SeqRange is a run of consecutive sequence IDs delivered by one metadata server, First and Last
// included. The subscriber SDK reports progress to Watch only once every delivered event is
// acknowledged on its own, so the collector must acknowledge each sequence ID, not just the
// highest. Watch numbers each server's events one by one, so a handover usually holds one range
// per server. A new range starts after a gap, where Watch lost events, and where Watch
// redelivers events after a reconnect.
type SeqRange struct{ First, Last uint64 }

// Seqs returns the highest sequence ID per metadata server.
func (h Handover) Seqs() map[uint32]uint64 {
	seqs := map[uint32]uint64{}
	for meta, ranges := range h.Delivered {
		for _, r := range ranges {
			seqs[meta] = max(seqs[meta], r.Last)
		}
	}
	return seqs
}

// New loads the state, cleans the parking lot and finds the suspect files already in the work
// directory, which failed or killed runs left. Each is complete, because the hand-over renames it
// into place. mounted is called before every run of the tool, see tool.
//
// A parking lot that is not empty means a run was killed while it had index directories parked.
// Cleaning the lot deletes them from the index. New then queues a full repair, which finds them
// in the tree again. It does so after a killed normal run too, because the lot does not say which
// kind of run left it, and a full repair covers both.
func New(cfg Config, mounted func() error, log *zap.Logger) (*Updater, error) {
	cfg.Mount = filepath.Clean(cfg.Mount)
	index := filepath.Clean(cfg.Index)
	if err := checkConfig(cfg, index); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.Work, 0o755); err != nil {
		return nil, fmt.Errorf("work directory: %w", err)
	}
	u := &Updater{
		cfg: cfg, index: index, work: cfg.Work, mounted: mounted, log: log,
		every: cfg.Every, normalHold: newHold(), repairHold: newHold(),
		wake: make(chan struct{}, 1), paths: map[uint64]dirPaths{},
	}
	if err := u.load(); err != nil {
		return nil, fmt.Errorf("state file %s: %w", cfg.State, err)
	}
	left := 0
	for _, prefix := range []string{parkingPrefix, parkingPrefix2} {
		lot, n, err := parkingLot(index, prefix, log)
		if err != nil {
			return nil, err
		}
		u.lots = append(u.lots, lot)
		left += n
	}
	if left > 0 && !u.st.RepairPending {
		u.st.RepairPending = true
		if err := u.write(); err != nil {
			return nil, fmt.Errorf("state file %s: %w", cfg.State, err)
		}
	}
	nums, err := u.files(math.MaxUint64)
	if err != nil {
		return nil, err
	}
	if len(nums) > 0 {
		u.lastFile = nums[len(nums)-1]
	}
	return u, nil
}

// checkConfig refuses at startup a setting that would fail every run.
func checkConfig(cfg Config, index string) error {
	// The tool finds the index directory of a tree directory under dirname(index), by the tree
	// path from basename(mount) down. With different names it would write beside the index.
	if filepath.Base(index) != filepath.Base(cfg.Mount) {
		return fmt.Errorf("the index %s and the mount %s must have the same name, because %s finds index directories by the mount's name",
			index, cfg.Mount, filepath.Base(cfg.Binary))
	}
	for _, bin := range []string{cfg.Binary, cfg.Treesummary} {
		if bin == "" {
			continue
		}
		if _, err := exec.LookPath(bin); err != nil {
			return err
		}
	}
	if cfg.Plugin != "" && !cfg.NoBeegfsMetadata {
		_, lib, ok := strings.Cut(cfg.Plugin, ":")
		if !ok {
			return fmt.Errorf("update.plugin %q is not <entrypoint>:<path>", cfg.Plugin)
		}
		if _, err := os.Stat(lib); err != nil {
			return fmt.Errorf("update.plugin: %w", err)
		}
	}
	if cfg.KeepArtifacts != "" {
		info, err := os.Stat(cfg.KeepArtifacts)
		if err != nil {
			return fmt.Errorf("update.keep-artifacts: %w", err)
		}
		if !info.IsDir() {
			return fmt.Errorf("update.keep-artifacts: %s is not a directory", cfg.KeepArtifacts)
		}
	}
	return nil
}

// load reads the state file and writes it back, so a state directory the service cannot write
// stops it at startup instead of losing every later save.
func (u *Updater) load() error {
	data, err := os.ReadFile(u.cfg.State)
	switch {
	case err == nil:
		err = json.Unmarshal(data, &u.st)
	case errors.Is(err, os.ErrNotExist):
		err = os.MkdirAll(filepath.Dir(u.cfg.State), 0o755)
	}
	if err != nil {
		return err
	}
	if u.st.LastSeq == nil {
		u.st.LastSeq = map[uint32]uint64{}
	}
	return u.write()
}

// parkingLot returns where the tool parks index directories during a run, and how many entries a
// killed run left there. It deletes those entries, because the tool cannot park a directory whose
// name is taken. They are parked index directories and the update databases the tool builds for
// them. A killed run is never continued: New queues a full repair instead. The lot:
//   - sits beside the index, not in it, because the tool walks the index;
//   - is on the index's file system, because the tool moves directories with rename(2);
//   - is named for the index, so two updaters whose indexes share a parent never clean each
//     other's lot.
func parkingLot(index, prefix string, log *zap.Logger) (lot string, left int, err error) {
	parent := filepath.Dir(index)
	same, err := sameFileSystem(index, parent)
	if err != nil {
		return "", 0, err
	}
	if !same {
		return "", 0, fmt.Errorf("the index %s is a mount point, so the parking lot beside it in %s would be on another file system", index, parent)
	}
	lot = filepath.Join(parent, prefix+filepath.Base(index))
	if entries, err := os.ReadDir(lot); err == nil && len(entries) > 0 {
		left = len(entries)
		log.Warn("deleting what an interrupted update left in the parking lot; a full repair indexes those directories again",
			zap.String("parking_lot", lot), zap.Int("entries", left))
	}
	if err := os.RemoveAll(lot); err != nil {
		return "", 0, fmt.Errorf("cleaning the parking lot: %w", err)
	}
	return lot, left, nil
}

func sameFileSystem(a, b string) (bool, error) {
	ia, err := os.Stat(a)
	if err != nil {
		return false, err
	}
	ib, err := os.Stat(b)
	if err != nil {
		return false, err
	}
	return ia.Sys().(*syscall.Stat_t).Dev == ib.Sys().(*syscall.Stat_t).Dev, nil
}

func (u *Updater) LastSeq() map[uint32]uint64 {
	u.mu.Lock()
	defer u.mu.Unlock()
	return maps.Clone(u.st.LastSeq)
}

// SetCollector sets the collector the hand-over takes the inodes from. Call it before Run.
func (u *Updater) SetCollector(c Collector) {
	u.collector = c
}

// Due queues a normal run, because Watch holds many unacknowledged events for one metadata
// server, or the collector's inodes reached their bound. Only a hand-over acknowledges the events
// and empties the set. A run in progress made its hand-over when it
// started, so the queued run starts when that run ends. A failure backoff still holds it back.
func (u *Updater) Due() {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.nextNormal == nil {
		u.nextNormal = newRun(beeindex.RunUpdateRequest_NORMAL, time.Time{}, false)
	}
	u.signal()
}

// Repair records that Watch lost events, so a full rebuild is due. A full repair that is running
// when the loss is found may already have walked past the directories the lost events changed,
// so its success does not clear the repair this call asks for.
func (u *Updater) Repair() {
	u.mu.Lock()
	defer u.mu.Unlock()
	if r := u.running; r != nil && r.Mode == beeindex.RunUpdateRequest_REPAIR && r.Since.IsZero() {
		u.repairGap = true
	}
	if !u.st.RepairPending {
		u.st.RepairPending = true
		u.save()
	}
	u.signal()
}

// Request queues a requested run and returns the run that will serve it: the one already queued
// when there is one. Two repair requests that share a run get the wider of their two scopes, and
// a zero since is the widest. noPlugin applies to the shared run too.
func (u *Updater) Request(mode beeindex.RunUpdateRequest_Mode, since time.Time, noPlugin bool) (*Run, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	switch mode {
	case beeindex.RunUpdateRequest_NORMAL:
		if u.nextNormal == nil {
			u.nextNormal = newRun(mode, time.Time{}, true)
		}
		u.nextNormal.explicit = true
		u.nextNormal.NoPlugin = u.nextNormal.NoPlugin || noPlugin
		u.signal()
		return u.nextNormal, nil
	case beeindex.RunUpdateRequest_REPAIR:
		if !since.IsZero() && (since.Unix() < 0 || since.After(time.Now())) {
			return nil, fmt.Errorf("a repair cannot start from %s: the time must lie between 1970 and now", since.Format(time.RFC3339))
		}
		if u.nextRepair == nil {
			u.nextRepair = newRun(mode, since, true)
		} else if since.IsZero() || (!u.nextRepair.Since.IsZero() && since.Before(u.nextRepair.Since)) {
			u.nextRepair.Since = since
		}
		u.nextRepair.explicit = true
		u.nextRepair.NoPlugin = u.nextRepair.NoPlugin || noPlugin
		u.signal()
		return u.nextRepair, nil
	}
	return nil, fmt.Errorf("unknown run mode %d", mode)
}

// SetSchedule changes the fields the request sets, until the service restarts.
func (u *Updater) SetSchedule(req *beeindex.SetScheduleRequest) (*beeindex.Schedule, error) {
	if req.Every != nil {
		if err := ValidEvery(req.GetEvery().AsDuration()); err != nil {
			return nil, err
		}
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if req.Every != nil {
		u.every = req.GetEvery().AsDuration()
	}
	u.signal()
	return u.schedule(), nil
}

// Status reports the schedule, the run in progress or the next one due, the last run and the
// totals, for the IndexUpdater API.
func (u *Updater) Status() *beeindex.UpdateStatus {
	u.mu.Lock()
	defer u.mu.Unlock()
	s := &beeindex.UpdateStatus{
		Schedule: u.schedule(), LastRun: u.last, RepairPending: u.st.RepairPending,
		Runs: u.totals.runs, Repairs: u.totals.repairs, FailedRuns: u.totals.failed,
		BatchesApplied: u.totals.batches, SuspectDirsApplied: u.totals.suspectDirs,
		RunTime: durationpb.New(u.totals.time),
	}
	if r := u.running; r != nil {
		s.Running = &beeindex.RunSummary{Mode: r.Mode, Started: timestamppb.New(r.started)}
		if !r.Since.IsZero() {
			s.Running.Since = timestamppb.New(r.Since)
		}
	} else if at := u.wakeAt(time.Now()); !at.IsZero() {
		s.NextRun = timestamppb.New(at)
	}
	return s
}

// count adds a finished run to the totals. The caller holds the lock.
func (u *Updater) count(s *beeindex.RunSummary) {
	u.totals.runs++
	if s.Mode == beeindex.RunUpdateRequest_REPAIR {
		u.totals.repairs++
	}
	if s.Error != "" {
		u.totals.failed++
	} else {
		u.totals.batches += s.Batches
		u.totals.suspectDirs += s.SuspectDirs
	}
	u.totals.time += s.Finished.AsTime().Sub(s.Started.AsTime())
}

// The caller holds the lock.
func (u *Updater) schedule() *beeindex.Schedule {
	return &beeindex.Schedule{Every: durationpb.New(u.every)}
}

// save logs a failed write and keeps the state in memory, so the next change tries again. The
// caller holds the lock.
func (u *Updater) save() {
	if err := u.write(); err != nil {
		u.log.Error("unable to save updater state", zap.String("file", u.cfg.State), zap.Error(err))
	}
}

// write syncs the directory too, so the rename survives a power loss.
func (u *Updater) write() error {
	data, err := json.MarshalIndent(u.st, "", "  ")
	if err != nil {
		return err
	}
	if err := renameio.WriteFile(u.cfg.State, data, 0o644); err != nil {
		return err
	}
	return syncDir(filepath.Dir(u.cfg.State))
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (u *Updater) signal() {
	select {
	case u.wake <- struct{}{}:
	default:
	}
}

// Run executes runs until ctx is done. Each pass runs every run that may start, then sleeps until
// a run may start or something wakes the loop. The sleep is computed after the runs, from the
// times they left behind. So one trigger starts one run, and a run held back by a failure backoff
// makes the loop sleep, not spin.
func (u *Updater) Run(ctx context.Context) error {
	for {
		for {
			if ctx.Err() != nil {
				return nil
			}
			r := u.next(time.Now())
			if r == nil {
				break
			}
			u.execute(ctx, r)
		}
		u.mu.Lock()
		at := u.wakeAt(time.Now())
		u.mu.Unlock()
		var timer *time.Timer
		var due <-chan time.Time
		if !at.IsZero() {
			timer = time.NewTimer(time.Until(at))
			due = timer.C
		}
		select {
		case <-ctx.Done():
		case <-u.wake:
		case <-due:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

func (u *Updater) next(now time.Time) *Run {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.queue(now)
	return u.take(now)
}

// queue adds the automatic runs that are due at now. take decides whether one starts. The caller
// holds the lock. The rules:
//   - A full repair is queued while one is pending.
//   - A normal run is queued when the interval since the last one started has passed.
func (u *Updater) queue(now time.Time) {
	if u.st.RepairPending && u.nextRepair == nil {
		u.nextRepair = newRun(beeindex.RunUpdateRequest_REPAIR, time.Time{}, false)
	}
	if u.nextNormal == nil && u.every > 0 && !now.Before(u.lastNormal.Add(u.every)) {
		u.nextNormal = newRun(beeindex.RunUpdateRequest_NORMAL, time.Time{}, false)
	}
}

// take pops the run that may start at now, a repair first because the events it covers are older
// than any batch. While a repair is pending, a requested repair limited by time is widened to a
// full one, because only a full rebuild covers the events Watch lost. A full repair takes over
// the queued normal run: the rebuild covers every batch on disk, so that run would only walk the
// mount again. Its requester gets the repair's summary. The caller holds the lock.
func (u *Updater) take(now time.Time) *Run {
	if r := u.nextRepair; r != nil && (r.explicit || !now.Before(u.repairHold.notBefore)) {
		u.nextRepair = nil
		if u.st.RepairPending {
			r.Since = time.Time{}
		}
		if r.Since.IsZero() && u.nextNormal != nil {
			r.replaced = u.nextNormal
			u.nextNormal = nil
		}
		u.repairGap = false
		r.started = now
		u.running = r
		return r
	}
	if r := u.nextNormal; r != nil && (r.explicit || !now.Before(u.normalHold.notBefore)) {
		u.nextNormal = nil
		u.lastNormal = now
		r.started = now
		u.running = r
		return r
	}
	return nil
}

// wakeAt returns when a backoff that holds a queued run ends, or when the interval ends. Zero
// means only a wake-up can make a run due. take has just found that no queued run may start, so
// each queued run waits for its backoff. The caller holds the lock.
func (u *Updater) wakeAt(now time.Time) time.Time {
	var at time.Time
	earliest := func(t time.Time) {
		if t.Before(now) {
			t = now
		}
		if at.IsZero() || t.Before(at) {
			at = t
		}
	}
	if u.nextRepair != nil {
		earliest(u.repairHold.notBefore)
	}
	if u.nextNormal != nil {
		earliest(u.normalHold.notBefore)
	} else if u.every > 0 {
		earliest(u.lastNormal.Add(u.every))
	}
	return at
}

// execute runs r, records its summary and releases everyone waiting on it.
func (u *Updater) execute(ctx context.Context, r *Run) {
	summary := &beeindex.RunSummary{Mode: r.Mode, Started: timestamppb.New(r.started)}
	switch r.Mode {
	case beeindex.RunUpdateRequest_NORMAL:
		u.normal(ctx, r, summary)
	case beeindex.RunUpdateRequest_REPAIR:
		u.repair(ctx, r, summary)
	}
	summary.Finished = timestamppb.Now()
	stopped := ctx.Err() != nil && summary.Error != ""
	if stopped {
		summary.Error = "stopped because the service is shutting down: " + summary.Error
	}

	u.mu.Lock()
	u.running = nil
	u.last = summary
	u.count(summary)
	h := &u.normalHold
	if r.Mode == beeindex.RunUpdateRequest_REPAIR {
		h = &u.repairHold
	}
	if summary.Error == "" {
		h.retry.Reset()
		h.notBefore = time.Time{}
	} else {
		h.notBefore = time.Now().Add(h.retry.NextBackOff())
	}
	retryAt := h.notBefore
	u.mu.Unlock()
	r.summary = summary
	close(r.done)
	if r.replaced != nil {
		r.replaced.summary = summary
		close(r.replaced.done)
	}

	fields := []zap.Field{zap.String("mode", r.Mode.String()), zap.Uint64("batches", summary.Batches),
		zap.Uint64("suspect_dirs", summary.SuspectDirs), zap.Uint64("error_lines", summary.ErrorLines),
		zap.Int32("exit_code", summary.ExitCode), zap.Duration("took", summary.Finished.AsTime().Sub(summary.Started.AsTime()))}
	if summary.Since != nil {
		fields = append(fields, zap.Time("since", summary.Since.AsTime()))
	}
	switch {
	case stopped:
		u.log.Info("update stopped: "+summary.Error, fields...)
	case summary.Error != "":
		u.log.Error("update failed: "+summary.Error, append(fields, zap.Time("automatic_retry_after", retryAt))...)
	case r.Mode == beeindex.RunUpdateRequest_NORMAL && summary.SuspectDirs == 0:
		u.log.Debug("update done: nothing to apply", fields...) // an interval run on a quiet system
	default:
		u.log.Info("update done", fields...)
	}
}

// normal makes the hand-over, applies every suspect file up to the one it wrote, then deletes
// them. A run with no directory to rebuild skips the tool: its full walk would find nothing a
// later run does not find too. A run whose hand-over a full work directory skipped queues a
// normal run after it, which makes the hand-over in the space this run freed.
func (u *Updater) normal(ctx context.Context, r *Run, summary *beeindex.RunSummary) {
	upTo, skipped, err := u.handover(summary)
	if err != nil {
		summary.Error = err.Error()
		return
	}
	nums, merged, err := u.pending(upTo, summary)
	if err != nil {
		summary.Error = err.Error()
		return
	}
	if len(nums) == 0 {
		if skipped {
			summary.Error = "the work directory is at update.max-work-size but holds no suspect file to apply"
		}
		return
	}
	if tops := u.plan(nums); tops != nil {
		if !u.split(ctx, r, summary, tops) {
			return
		}
	} else {
		file := filepath.Join(u.work, "update-suspects")
		if err := os.WriteFile(file, merged, 0o644); err != nil {
			summary.Error = err.Error()
			return
		}
		defer os.Remove(file)
		if !u.tool(ctx, r, summary, ".", u.cfg.Threads, u.lots[0], "--suspect-method", "1", "--suspect-file", file) {
			return
		}
	}
	if err := u.consume(nums); err != nil {
		summary.Error = err.Error()
		return
	}
	if skipped {
		u.Due()
	}
	u.treesummary(ctx, summary)
}

// repair rebuilds directories judged from file times: every directory when r.Since is zero,
// otherwise those with an entry changed at or after r.Since. A full rebuild makes the hand-over
// first. When it succeeds it clears the pending repair, unless Watch lost events again while it
// ran, and deletes the suspect files up to its hand-over: their changes were on the file system
// when the tool walked it. A file written by a later hand-over stays for the next normal run.
func (u *Updater) repair(ctx context.Context, r *Run, summary *beeindex.RunSummary) {
	var since int64
	var nums []uint64
	var skipped bool
	if r.Since.IsZero() {
		upTo, s, err := u.handover(summary)
		skipped = s
		if err != nil {
			summary.Error = err.Error()
			return
		}
		if nums, _, err = u.pending(upTo, summary); err != nil {
			summary.Error = err.Error()
			return
		}
	} else {
		summary.Since = timestamppb.New(r.Since)
		since = r.Since.Unix()
	}
	if !u.tool(ctx, r, summary, ".", u.cfg.Threads, u.lots[0], "--suspect-method", "3", "--suspect-time", strconv.FormatInt(since, 10)) {
		return
	}
	if r.Since.IsZero() {
		u.mu.Lock()
		if u.st.RepairPending != u.repairGap {
			u.st.RepairPending = u.repairGap
			u.save()
		}
		u.mu.Unlock()
		if err := u.consume(nums); err != nil {
			summary.Error = err.Error()
			return
		}
		if skipped {
			u.Due()
		}
	}
	u.treesummary(ctx, summary)
}

// handover runs at the start of a normal run and of a full repair. It returns the number of the
// newest suspect file the run applies, and whether a full work directory skipped the hand-over.
// The steps:
//   - it checks the work directory's size. At Config.MaxWorkSize it takes nothing, and the run
//     applies the files already there, because deleting them frees the space;
//   - it takes the collector's inodes and writes them to the next suspect file, synced;
//   - the state saves the highest sequence IDs the handover covers;
//   - the collector acknowledges those events to Watch.
//
// The state is saved before the acknowledgement. After a crash Watch may resume above the SDK's
// checkpoint, but never above LastSeq, so the collector does not count the events in between as
// lost. A failed write acknowledges nothing, and the inodes go back to the collector for the next
// hand-over. A handover without inodes writes no file but is acknowledged, because its events
// changed no directory of the index. The log line reports the time to take the inodes and write
// the file, and the time to acknowledge.
func (u *Updater) handover(summary *beeindex.RunSummary) (upTo uint64, skipped bool, err error) {
	if u.collector == nil {
		return 0, false, errors.New("no collector is set, so there is nothing to hand over")
	}
	used, err := allocated(u.work)
	if err != nil {
		return 0, false, err
	}
	if limit := u.cfg.MaxWorkSize << 20; used >= limit {
		u.log.Warn("hand-over skipped: the work directory is full, so the run applies the suspect files already there first",
			zap.String("work", u.work), zap.Int64("used", used), zap.Int64("limit", limit))
		u.mu.Lock()
		defer u.mu.Unlock()
		return u.lastFile, true, nil
	}
	u.mu.Lock()
	n := u.lastFile + 1
	u.mu.Unlock()
	began := time.Now()
	h := u.collector.Take()
	if len(h.Inodes) > 0 {
		if err := writeSuspects(h.Inodes, suspectFile(u.work, n)); err != nil {
			u.collector.Restore(h)
			return 0, false, fmt.Errorf("write suspect file: %w", err)
		}
		if u.Splits() {
			u.paths[n] = dirPaths{byInode: h.Paths, unknown: len(h.Paths) < len(h.Inodes)}
		}
	}
	wrote := time.Since(began)
	seqs := h.Seqs()
	u.mu.Lock()
	if len(h.Inodes) > 0 {
		u.lastFile = n
	}
	for meta, seq := range seqs {
		u.st.LastSeq[meta] = max(u.st.LastSeq[meta], seq)
	}
	if len(seqs) > 0 {
		u.save()
	}
	upTo = u.lastFile
	u.mu.Unlock()
	began = time.Now()
	if len(seqs) > 0 {
		u.collector.Acknowledge(h)
	}
	summary.Batches = uint64(h.Batches)
	u.log.Info("hand-over done", zap.Int("batches", h.Batches), zap.Int("events", h.Events), zap.Int("inodes", len(h.Inodes)),
		zap.Uint64("suspect_file", n), zap.Duration("suspect_file_took", wrote), zap.Duration("acknowledge_took", time.Since(began)))
	return upTo, false, nil
}

// pending merges the suspect files up to upTo and counts their lines into the summary.
func (u *Updater) pending(upTo uint64, summary *beeindex.RunSummary) (nums []uint64, merged []byte, err error) {
	if nums, err = u.files(upTo); err != nil {
		return nil, nil, err
	}
	for _, n := range nums {
		data, err := os.ReadFile(suspectFile(u.work, n))
		if err != nil {
			return nil, nil, err
		}
		merged = append(merged, data...)
	}
	summary.SuspectDirs = uint64(strings.Count(string(merged), "\n"))
	return nums, merged, nil
}

// consume deletes suspect files whose changes the index now holds. One that cannot be deleted is
// applied again by the next normal run, which costs a walk and nothing else.
func (u *Updater) consume(nums []uint64) error {
	for _, n := range nums {
		if err := os.Remove(suspectFile(u.work, n)); err != nil {
			return fmt.Errorf("remove applied suspect file: %w", err)
		}
		delete(u.paths, n)
	}
	return nil
}

// suspectFile zero-pads n so that suspect files list in number order.
func suspectFile(work string, n uint64) string {
	return filepath.Join(work, fmt.Sprintf("suspects-%010d", n))
}

// writeSuspects writes the file gufi_incremental_update reads with --suspect-method 1: one
// "<inode> d" line per directory whose own index database must be rebuilt. It renames the file
// into place and syncs the directory, because the events behind it are acknowledged next.
func writeSuspects(dirs map[uint64]struct{}, out string) error {
	if err := renameio.WriteFile(out, suspectLines(maps.Keys(dirs)), 0o644); err != nil {
		return err
	}
	return syncDir(filepath.Dir(out))
}

func suspectLines(inodes iter.Seq[uint64]) []byte {
	var b []byte
	for _, ino := range slices.Sorted(inodes) {
		b = fmt.Appendf(b, "%d d\n", ino)
	}
	return b
}

// allocated returns the bytes dir's files take on disk. It skips a path that vanishes during the
// walk, so a file deleted meanwhile does not fail the hand-over.
func allocated(dir string) (int64, error) {
	var total int64
	err := filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil {
			var info fs.FileInfo
			if info, err = d.Info(); err == nil {
				total += info.Sys().(*syscall.Stat_t).Blocks * 512
				return nil
			}
		}
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	})
	return total, err
}

// tool runs gufi_incremental_update over top, "." for the whole tree, and reports whether it
// exited zero. It first checks the mount, because over an empty mount point the tool finds none
// of the index's directories in the tree, and deletes every one of them.
func (u *Updater) tool(ctx context.Context, r *Run, summary *beeindex.RunSummary, top string, threads int, lot string, suspect ...string) bool {
	if err := u.mounted(); err != nil {
		summary.Error = fmt.Sprintf("not running %s: %v", filepath.Base(u.cfg.Binary), err)
		return false
	}
	args := []string{"-n", strconv.Itoa(threads)}
	if u.cfg.Plugin != "" && !u.cfg.NoBeegfsMetadata && !r.NoPlugin {
		args = append(args, "--plugin", u.cfg.Plugin)
	}
	if u.cfg.Compress {
		args = append(args, "--compress")
	}
	if u.cfg.MaxSubtrees > 0 {
		args = append(args, "--max-subtrees", strconv.Itoa(u.cfg.MaxSubtrees))
	}
	if u.cfg.KeepArtifacts != "" {
		args = append(args, "--keep-artifacts", u.cfg.KeepArtifacts)
	}
	args = append(slices.Concat(args, suspect), filepath.Join(u.index, top), filepath.Join(u.cfg.Mount, top), lot)
	u.log.Info("running", zap.String("binary", u.cfg.Binary), zap.Strings("args", args))
	code, errLines, err := u.run(ctx, u.cfg.Binary, args)
	summary.ExitCode, summary.ErrorLines = int32(code), errLines
	if err != nil {
		summary.Error = fmt.Sprintf("%s: %v", filepath.Base(u.cfg.Binary), err)
		return false
	}
	return true
}

// treesummary fails the run but keeps its batches deleted, because the index itself is updated.
func (u *Updater) treesummary(ctx context.Context, summary *beeindex.RunSummary) {
	if u.cfg.Treesummary == "" {
		return
	}
	if _, _, err := u.run(ctx, u.cfg.Treesummary, []string{"-n", strconv.Itoa(u.cfg.Threads), u.index}); err != nil {
		summary.Error = fmt.Sprintf("tree summary: %v", err)
	}
}

// files lists the suspect files numbered upTo or below, in order.
func (u *Updater) files(upTo uint64) ([]uint64, error) {
	entries, err := os.ReadDir(u.work)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var nums []uint64
	for _, e := range entries {
		digits, ok := strings.CutPrefix(e.Name(), "suspects-")
		if !ok {
			continue
		}
		n, err := strconv.ParseUint(digits, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%s: not a suspect file", filepath.Join(u.work, e.Name()))
		}
		if n <= upTo {
			nums = append(nums, n)
		}
	}
	slices.Sort(nums)
	return nums, nil
}

// maxLine is the longest output line run logs whole. Output past it on one line is still read
// and discarded, so the tool never blocks on a full pipe.
const maxLine = 1 << 20

// run returns the exit code and the number of output lines starting with "Error:". Those lines
// are logged as warnings, because the tool exits zero after a failed apply step and only its
// output says so. The output is always read to the end, because Wait returns only after the child
// exits, and a child blocked on a full pipe never would. It logs how long the tool ran, so a test
// can tell gufi_incremental_update from gufi_treesummary in a run's time.
func (u *Updater) run(ctx context.Context, bin string, args []string) (code int, errLines uint64, err error) {
	cmd := exec.CommandContext(ctx, bin, args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return 0, 0, err
	}
	cmd.Stderr = cmd.Stdout
	began := time.Now()
	if err := cmd.Start(); err != nil {
		return 0, 0, err
	}
	name := filepath.Base(bin)
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 0, 64<<10), maxLine)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "Error:") {
			errLines++
			u.log.Warn(name + ": " + line)
		} else {
			u.log.Debug(name + ": " + line)
		}
	}
	if err := scanner.Err(); err != nil {
		u.log.Warn(name+": the rest of the output is not logged", zap.Error(err))
	}
	if _, err := io.Copy(io.Discard, stdout); err != nil {
		u.log.Warn(name+": reading the output failed", zap.Error(err))
	}
	err = cmd.Wait()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		code, err = exit.ExitCode(), errors.New(exit.ProcessState.String())
	}
	u.log.Info(name+" exited", zap.Int("exit_code", code), zap.Uint64("error_lines", errLines),
		zap.Duration("took", time.Since(began)))
	return code, errLines, err
}

// Run is one queued or running update.
type Run struct {
	Mode     beeindex.RunUpdateRequest_Mode
	Since    time.Time // for a repair; zero rebuilds every directory
	NoPlugin bool
	explicit bool      // requested over the API, so a failure backoff does not hold it
	started  time.Time // set by take
	replaced *Run      // for a full repair: the queued normal run it took over, released with its summary
	done     chan struct{}
	summary  *beeindex.RunSummary // set before done is closed
}

func newRun(mode beeindex.RunUpdateRequest_Mode, since time.Time, explicit bool) *Run {
	return &Run{Mode: mode, Since: since, explicit: explicit, done: make(chan struct{})}
}

func (r *Run) Wait(ctx context.Context) (*beeindex.RunSummary, error) {
	select {
	case <-r.done:
		return r.summary, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
