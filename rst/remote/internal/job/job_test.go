package job

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/worker"
	"github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestInTerminalState(t *testing.T) {
	job := &Job{
		Job: beeremote.Job_builder{
			Request: &beeremote.JobRequest{},
			Status: beeremote.Job_Status_builder{
				State: beeremote.Job_COMPLETED,
			}.Build(),
		}.Build(),
	}
	assert.True(t, job.InTerminalState())

	job.GetStatus().SetState(beeremote.Job_CANCELLED)
	assert.True(t, job.InTerminalState())

	job.GetStatus().SetState(beeremote.Job_RUNNING)
	assert.False(t, job.InTerminalState())
}

// syncJob builds a sync job for the given RST. operation and stubLocal decide whether the job
// writes the file at its path, which is what IsReadOnly and ConflictsWith turn on.
func syncJob(rstID uint32, operation flex.SyncJob_Operation, stubLocal bool) *Job {
	return &Job{
		Job: beeremote.Job_builder{
			Request: beeremote.JobRequest_builder{
				Path:                "/test/myfile",
				RemoteStorageTarget: rstID,
				StubLocal:           stubLocal,
				Sync:                flex.SyncJob_builder{Operation: operation}.Build(),
			}.Build(),
			Status: beeremote.Job_Status_builder{State: beeremote.Job_RUNNING}.Build(),
		}.Build(),
	}
}

func TestIsReadOnly(t *testing.T) {
	upload := syncJob(1, flex.SyncJob_UPLOAD, false)
	assert.True(t, upload.IsReadOnly(), "a plain upload only reads the file")

	uploadAndStub := syncJob(1, flex.SyncJob_UPLOAD, true)
	assert.False(t, uploadAndStub.IsReadOnly(), "stubbing replaces the file contents with a stub")

	download := syncJob(1, flex.SyncJob_DOWNLOAD, false)
	assert.False(t, download.IsReadOnly(), "a download replaces the file contents")

	// A request that does not say what it does is treated as a write, so it conflicts with
	// everything else on the path. Both an unrecognized type and a missing cfg take that route.
	unknownType := &Job{Job: beeremote.Job_builder{Request: &beeremote.JobRequest{}}.Build()}
	assert.False(t, unknownType.IsReadOnly(), "an unrecognized request type is treated as a write")

	noCfg := &Job{
		Job: beeremote.Job_builder{
			Request: beeremote.JobRequest_builder{Mock: &flex.MockJob{}}.Build(),
		}.Build(),
	}
	assert.False(t, noCfg.IsReadOnly(), "a request with no cfg is treated as a write")
}

// builderJob builds a builder job the way ctl submits one: the target lives in the cfg and the
// request field is left at the JobBuilderRstId sentinel. download decides whether the jobs it
// generates write the files they touch, which is what IsReadOnly turns on.
func builderJob(rstID uint32, download bool) *Job {
	return &Job{
		Job: beeremote.Job_builder{
			Request: beeremote.JobRequest_builder{
				Path:                "/test/myfile",
				RemoteStorageTarget: rst.JobBuilderRstId,
				Builder: flex.BuilderJob_builder{
					Cfg: flex.JobRequestCfg_builder{
						Path:                "/test/myfile",
						RemoteStorageTarget: rstID,
						Download:            download,
					}.Build(),
				}.Build(),
			}.Build(),
			Status: beeremote.Job_Status_builder{State: beeremote.Job_RUNNING}.Build(),
		}.Build(),
	}
}

// atPath returns the job with its request path replaced, for cases that turn on two jobs being for
// different paths.
func atPath(job *Job, path string) *Job {
	job.GetRequest().SetPath(path)
	return job
}

func TestConflictsWith(t *testing.T) {
	tests := []struct {
		name     string
		new      *Job
		existing *Job
		conflict bool
	}{
		{
			name:     "jobs for different paths never conflict",
			new:      atPath(syncJob(1, flex.SyncJob_DOWNLOAD, false), "/test/otherfile"),
			existing: syncJob(1, flex.SyncJob_UPLOAD, false),
			conflict: false,
		},
		{
			name:     "uploads to different RSTs both only read the file",
			new:      syncJob(1, flex.SyncJob_UPLOAD, false),
			existing: syncJob(2, flex.SyncJob_UPLOAD, false),
			conflict: false,
		},
		{
			name:     "uploads to the same RST would race on the same remote object",
			new:      syncJob(1, flex.SyncJob_UPLOAD, false),
			existing: syncJob(1, flex.SyncJob_UPLOAD, false),
			conflict: true,
		},
		{
			name:     "an upload cannot run while another RST is downloading the file",
			new:      syncJob(1, flex.SyncJob_UPLOAD, false),
			existing: syncJob(2, flex.SyncJob_DOWNLOAD, false),
			conflict: true,
		},
		{
			name:     "a download cannot run while another RST is uploading, whichever is asked for",
			new:      syncJob(1, flex.SyncJob_DOWNLOAD, false),
			existing: syncJob(2, flex.SyncJob_UPLOAD, false),
			conflict: true,
		},
		{
			name:     "an upload that stubs the file writes it, so another RST is blocked",
			new:      syncJob(1, flex.SyncJob_UPLOAD, true),
			existing: syncJob(2, flex.SyncJob_UPLOAD, false),
			conflict: true,
		},
		{
			name:     "downloads from different RSTs would both write the file",
			new:      syncJob(1, flex.SyncJob_DOWNLOAD, false),
			existing: syncJob(2, flex.SyncJob_DOWNLOAD, false),
			conflict: true,
		},
		{
			// The builder that generated this download is always still running when the download
			// arrives, so blocking on it would refuse every job a builder ever submits.
			name:     "a download does not conflict with the builder that submitted it",
			new:      syncJob(1, flex.SyncJob_DOWNLOAD, false),
			existing: builderJob(1, true),
			conflict: false,
		},
		{
			name:     "an upload does not conflict with a builder preparing the path",
			new:      syncJob(1, flex.SyncJob_UPLOAD, false),
			existing: builderJob(1, true),
			conflict: false,
		},
		{
			// Two uploads to different targets would not conflict, so only the builder rule makes
			// these conflict.
			name:     "two builders for one path conflict even when both upload to different targets",
			new:      builderJob(1, false),
			existing: builderJob(2, false),
			conflict: true,
		},
		{
			name:     "a sync job for the same path blocks a builder that downloads",
			new:      builderJob(1, true),
			existing: syncJob(1, flex.SyncJob_UPLOAD, false),
			conflict: true,
		},
		{
			// ctl only builds an uploading builder for a directory or a glob, and only uploads an
			// existing file, so the two share a path only when a file was replaced by a directory
			// while its upload ran. Both only read, so the target decides, as for two uploads.
			name:     "an uploading builder conflicts with an upload for the same target",
			new:      builderJob(1, false),
			existing: syncJob(1, flex.SyncJob_UPLOAD, false),
			conflict: true,
		},
		{
			name:     "an uploading builder does not conflict with an upload for another target",
			new:      builderJob(2, false),
			existing: syncJob(1, flex.SyncJob_UPLOAD, false),
			conflict: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.conflict, tt.new.ConflictsWith(tt.existing))
		})
	}
}

// jobInState builds a mock job for the given RST and remote path in the given state. A mock job is
// used because selectConflict reads the RST and remote path for every job type, and a mock job sets
// both without a provider. selectConflict is only given jobs that already conflict, so nothing else
// about the request matters here.
func jobInState(rstID uint32, remotePath string, state beeremote.Job_State) *Job {
	return &Job{
		Job: beeremote.Job_builder{
			Request: beeremote.JobRequest_builder{
				RemoteStorageTarget: rstID,
				Mock: flex.MockJob_builder{
					Cfg: flex.JobRequestCfg_builder{RemotePath: remotePath}.Build(),
				}.Build(),
			}.Build(),
			Status: beeremote.Job_Status_builder{State: state}.Build(),
		}.Build(),
	}
}

// assertConflict checks that selectConflict picked want and classified it as expected.
func assertConflict(t *testing.T, got *selectedConflict, want *Job, jobsMatch bool, rstIdsMatch bool) {
	t.Helper()
	if !assert.NotNil(t, got) {
		return
	}
	assert.Same(t, want, got.job)
	assert.Equal(t, jobsMatch, got.jobsMatch, "jobsMatch")
	assert.Equal(t, rstIdsMatch, got.rstIdsMatch, "rstIdsMatch")
}

// TestSelectConflict checks which blocking job is reported to a caller whose request was refused.
// The job the method is called on is the one being submitted. Its RST and remote path decide what
// counts as the requested RST and as a matching job.
//
// SubmitJobRequest collects the conflicts by ranging over a map, so their order is not stable. Each
// case that has more than one conflict runs in both orders to pin that the answer does not change.
func TestSelectConflict(t *testing.T) {
	requested := jobInState(1, "key", beeremote.Job_UNASSIGNED)

	t.Run("no conflicts", func(t *testing.T) {
		assert.Nil(t, requested.selectConflict(nil))
	})

	t.Run("terminal jobs are ignored", func(t *testing.T) {
		completed := jobInState(1, "key", beeremote.Job_COMPLETED)
		offloaded := jobInState(1, "key", beeremote.Job_OFFLOADED)
		cancelled := jobInState(2, "key", beeremote.Job_CANCELLED)
		assert.Nil(t, requested.selectConflict([]*Job{completed, offloaded, cancelled}))
	})

	t.Run("a job matches when it has the same RST and remote path", func(t *testing.T) {
		matching := jobInState(1, "key", beeremote.Job_RUNNING)
		assertConflict(t, requested.selectConflict([]*Job{matching}), matching, true, true)
	})

	t.Run("a job for the same RST with another remote path does not match", func(t *testing.T) {
		otherKey := jobInState(1, "other-key", beeremote.Job_RUNNING)
		assertConflict(t, requested.selectConflict([]*Job{otherKey}), otherKey, false, true)
	})

	t.Run("a job for another RST with the same remote path does not match", func(t *testing.T) {
		otherRST := jobInState(2, "key", beeremote.Job_RUNNING)
		assertConflict(t, requested.selectConflict([]*Job{otherRST}), otherRST, false, false)
	})

	t.Run("a matching job beats every other job, even when it is inactive", func(t *testing.T) {
		failedMatch := jobInState(1, "key", beeremote.Job_FAILED)
		activeOtherKey := jobInState(1, "other-key", beeremote.Job_RUNNING)
		activeOtherRST := jobInState(2, "key", beeremote.Job_RUNNING)

		assertConflict(t, requested.selectConflict([]*Job{activeOtherKey, activeOtherRST, failedMatch}), failedMatch, true, true)
		assertConflict(t, requested.selectConflict([]*Job{failedMatch, activeOtherRST, activeOtherKey}), failedMatch, true, true)
	})

	t.Run("an inactive job for the requested RST beats an active job for another RST", func(t *testing.T) {
		failedOnRequested := jobInState(1, "other-key", beeremote.Job_FAILED)
		activeOnOther := jobInState(2, "key", beeremote.Job_RUNNING)

		assertConflict(t, requested.selectConflict([]*Job{activeOnOther, failedOnRequested}), failedOnRequested, false, true)
		assertConflict(t, requested.selectConflict([]*Job{failedOnRequested, activeOnOther}), failedOnRequested, false, true)
	})

	t.Run("an active job for the requested RST beats an inactive one", func(t *testing.T) {
		failed := jobInState(1, "other-key", beeremote.Job_FAILED)
		active := jobInState(1, "third-key", beeremote.Job_RUNNING)

		assertConflict(t, requested.selectConflict([]*Job{failed, active}), active, false, true)
		assertConflict(t, requested.selectConflict([]*Job{active, failed}), active, false, true)
	})

	t.Run("an active job for another RST beats an inactive one for a third RST", func(t *testing.T) {
		failedOnThird := jobInState(3, "key", beeremote.Job_FAILED)
		activeOnOther := jobInState(2, "key", beeremote.Job_RUNNING)

		assertConflict(t, requested.selectConflict([]*Job{failedOnThird, activeOnOther}), activeOnOther, false, false)
		assertConflict(t, requested.selectConflict([]*Job{activeOnOther, failedOnThird}), activeOnOther, false, false)
	})

	// SubmitJobRequest picks the error from isActive and isReserved, so each non-terminal state
	// must land on the right side. An inactive job needs an operator to clear it. An active job
	// clears on its own.
	t.Run("states are classified as active or inactive", func(t *testing.T) {
		tests := []struct {
			state      beeremote.Job_State
			isActive   bool
			isReserved bool
		}{
			{beeremote.Job_UNASSIGNED, true, false},
			{beeremote.Job_RESERVED, true, true},
			{beeremote.Job_SCHEDULED, true, false},
			{beeremote.Job_RUNNING, true, false},
			{beeremote.Job_ERROR, true, false},
			{beeremote.Job_FAILED, false, false},
			{beeremote.Job_UNKNOWN, false, false},
		}
		for _, tt := range tests {
			t.Run(tt.state.String(), func(t *testing.T) {
				existing := jobInState(1, "key", tt.state)
				got := requested.selectConflict([]*Job{existing})
				if !assert.NotNil(t, got) {
					return
				}
				assert.Equal(t, tt.isActive, got.isActive, "isActive")
				assert.Equal(t, tt.isReserved, got.isReserved, "isReserved")
			})
		}
	})
}

// completedSyncJob builds a terminal sync job for outcomeRecordedBy. remotePath and stopMtime are
// the fields the rule compares besides the operation.
func completedSyncJob(operation flex.SyncJob_Operation, state beeremote.Job_State, remotePath string, stopMtime time.Time) *Job {
	job := syncJob(1, operation, false)
	job.GetRequest().GetSync().SetRemotePath(remotePath)
	job.GetStatus().SetState(state)
	job.SetStopMtime(timestamppb.New(stopMtime))
	return job
}

func TestOutcomeRecordedBy(t *testing.T) {
	mtime := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	push := completedSyncJob(flex.SyncJob_UPLOAD, beeremote.Job_COMPLETED, "test/myfile", mtime)

	tests := []struct {
		name      string
		request   *Job
		lastJob   *Job
		wantState beeremote.Job_State
		mtime     time.Time
		want      bool
	}{
		{
			name:      "no last job",
			request:   completedSyncJob(flex.SyncJob_UPLOAD, beeremote.Job_UNASSIGNED, "test/myfile", time.Time{}),
			lastJob:   nil,
			wantState: beeremote.Job_COMPLETED,
			mtime:     mtime,
			want:      false,
		},
		{
			name:      "same push again",
			request:   completedSyncJob(flex.SyncJob_UPLOAD, beeremote.Job_UNASSIGNED, "test/myfile", time.Time{}),
			lastJob:   push,
			wantState: beeremote.Job_COMPLETED,
			mtime:     mtime,
			want:      true,
		},
		{
			name:      "mtime fraction is ignored because the builder sends whole seconds",
			request:   completedSyncJob(flex.SyncJob_UPLOAD, beeremote.Job_UNASSIGNED, "test/myfile", time.Time{}),
			lastJob:   completedSyncJob(flex.SyncJob_UPLOAD, beeremote.Job_COMPLETED, "test/myfile", mtime.Add(500*time.Millisecond)),
			wantState: beeremote.Job_COMPLETED,
			mtime:     mtime,
			want:      true,
		},
		{
			name:      "pull after push is not recorded by the push",
			request:   completedSyncJob(flex.SyncJob_DOWNLOAD, beeremote.Job_UNASSIGNED, "test/myfile", time.Time{}),
			lastJob:   push,
			wantState: beeremote.Job_COMPLETED,
			mtime:     mtime,
			want:      false,
		},
		{
			name:      "different remote path",
			request:   completedSyncJob(flex.SyncJob_UPLOAD, beeremote.Job_UNASSIGNED, "other-key", time.Time{}),
			lastJob:   push,
			wantState: beeremote.Job_COMPLETED,
			mtime:     mtime,
			want:      false,
		},
		{
			name:      "empty remote path inherits the last job's key",
			request:   completedSyncJob(flex.SyncJob_UPLOAD, beeremote.Job_UNASSIGNED, "", time.Time{}),
			lastJob:   push,
			wantState: beeremote.Job_COMPLETED,
			mtime:     mtime,
			want:      true,
		},
		{
			name:      "last job stopped at an older mtime",
			request:   completedSyncJob(flex.SyncJob_UPLOAD, beeremote.Job_UNASSIGNED, "test/myfile", time.Time{}),
			lastJob:   push,
			wantState: beeremote.Job_COMPLETED,
			mtime:     mtime.Add(time.Second),
			want:      false,
		},
		{
			name:      "unknown mtime is not compared",
			request:   completedSyncJob(flex.SyncJob_UPLOAD, beeremote.Job_UNASSIGNED, "test/myfile", time.Time{}),
			lastJob:   push,
			wantState: beeremote.Job_COMPLETED,
			mtime:     time.Time{},
			want:      true,
		},
		{
			name:      "last job is not in the wanted state",
			request:   completedSyncJob(flex.SyncJob_UPLOAD, beeremote.Job_UNASSIGNED, "test/myfile", time.Time{}),
			lastJob:   completedSyncJob(flex.SyncJob_UPLOAD, beeremote.Job_CANCELLED, "test/myfile", mtime),
			wantState: beeremote.Job_COMPLETED,
			mtime:     mtime,
			want:      false,
		},
		{
			name:      "offloaded by the same operation",
			request:   completedSyncJob(flex.SyncJob_UPLOAD, beeremote.Job_UNASSIGNED, "test/myfile", time.Time{}),
			lastJob:   completedSyncJob(flex.SyncJob_UPLOAD, beeremote.Job_OFFLOADED, "test/myfile", mtime),
			wantState: beeremote.Job_OFFLOADED,
			want:      true,
		},
		{
			name:      "offloaded by a different operation",
			request:   completedSyncJob(flex.SyncJob_DOWNLOAD, beeremote.Job_UNASSIGNED, "test/myfile", time.Time{}),
			lastJob:   completedSyncJob(flex.SyncJob_UPLOAD, beeremote.Job_OFFLOADED, "test/myfile", mtime),
			wantState: beeremote.Job_OFFLOADED,
			want:      false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.request.outcomeRecordedBy(tt.lastJob, tt.wantState, tt.mtime))
		})
	}
}

// TestJobGobDecodeIgnoresTrailingValues checks that a job stored with a value after its work
// results still decodes. Development builds stored a trailing bool there, and GobDecode must read
// the fields it knows and stop.
func TestJobGobDecodeIgnoresTrailingValues(t *testing.T) {
	job, err := New(beeremote.JobRequest_builder{
		Path:                "/test/file",
		RemoteStorageTarget: 1,
		Mock:                flex.MockJob_builder{NumTestSegments: 1}.Build(),
	}.Build())
	require.NoError(t, err)

	jobData, err := proto.Marshal(job.Job)
	require.NoError(t, err)
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	require.NoError(t, enc.Encode(job.Segments))
	require.NoError(t, enc.Encode(job.WorkResults))
	require.NoError(t, enc.Encode(true))
	length := make([]byte, 2)
	binary.BigEndian.PutUint16(length, uint16(len(jobData)))

	decoded := &Job{}
	require.NoError(t, decoded.GobDecode(slices.Concat(length, jobData, buf.Bytes())))
	assert.Equal(t, job.GetId(), decoded.GetId())
}

// TestJobGobKeepsNeverAllowedToStart checks the work results' NeverAllowedToStart through GobEncode
// and GobDecode. A download abort restores the file only when every request was never allowed to
// start, so a lost true would stub a file, and a lost false would restore a written one. It also
// checks two older layouts:
//   - Builds that recorded the parts that had not started stored them in the slot before the cancel
//     record. The slot is dropped and the cancel record still decodes.
//   - An older version decodes the work results with plain gob and stops. It still reads a job this
//     version stored.
func TestJobGobKeepsNeverAllowedToStart(t *testing.T) {
	job, err := New(beeremote.JobRequest_builder{
		Path:                "/test/file",
		RemoteStorageTarget: 1,
		Mock:                flex.MockJob_builder{NumTestSegments: 2}.Build(),
	}.Build())
	require.NoError(t, err)
	job.WorkResults["0"] = worker.WorkResult{AssignedNode: "node1", NeverAllowedToStart: true,
		WorkResult: &flex.Work{RequestId: "0", Parts: []*flex.Work_Part{{PartNumber: 1}}}}
	job.WorkResults["1"] = worker.WorkResult{AssignedNode: "node1",
		WorkResult: &flex.Work{RequestId: "1", Parts: []*flex.Work_Part{{PartNumber: 2}}}}
	job.cancel = cancelRecord{From: beeremote.Job_RUNNING, Forced: true}

	data, err := job.GobEncode()
	require.NoError(t, err)
	decoded := &Job{}
	require.NoError(t, decoded.GobDecode(data))
	assert.True(t, decoded.WorkResults["0"].NeverAllowedToStart)
	assert.False(t, decoded.WorkResults["1"].NeverAllowedToStart)
	assert.Equal(t, job.cancel, decoded.cancel)

	t.Run("a filled slot before the cancel record is dropped", func(t *testing.T) {
		jobData, err := proto.Marshal(job.Job)
		require.NoError(t, err)
		var buf bytes.Buffer
		enc := gob.NewEncoder(&buf)
		require.NoError(t, enc.Encode(job.Segments))
		require.NoError(t, enc.Encode(job.WorkResults))
		require.NoError(t, enc.Encode(map[string][]int{"0": {0}}))
		require.NoError(t, enc.Encode(job.cancel))
		length := binary.BigEndian.AppendUint16(nil, uint16(len(jobData)))

		decoded := &Job{}
		require.NoError(t, decoded.GobDecode(slices.Concat(length, jobData, buf.Bytes())))
		assert.Equal(t, job.cancel, decoded.cancel)
		assert.Len(t, decoded.WorkResults, 2)
	})

	t.Run("an older version reads the work results and stops", func(t *testing.T) {
		jobFieldLength := binary.BigEndian.Uint16(data[:2])
		dec := gob.NewDecoder(bytes.NewReader(data[2+jobFieldLength:]))
		var segments []*Segment
		require.NoError(t, dec.Decode(&segments))
		var workResults map[string]worker.WorkResult
		require.NoError(t, dec.Decode(&workResults))
		assert.Equal(t, "node1", workResults["0"].AssignedNode)
		assert.Len(t, workResults["0"].WorkResult.GetParts(), 1)
	})
}

// TestNewCleansPath checks that New records a job under the cleaned path, so every spelling of a
// path finds the same path entry.
func TestNewCleansPath(t *testing.T) {
	for given, want := range map[string]string{
		"":                 "/",
		"f":                "/f",
		"/a/b":             "/a/b",
		"/a/./b":           "/a/b",
		"/a/x/../b":        "/a/b",
		"//a//b/":          "/a/b",
		"/../a":            "/a",
		"a/b/c/../../b/./": "/a/b",
	} {
		job, err := New(beeremote.JobRequest_builder{
			Path:                given,
			RemoteStorageTarget: 1,
			Mock:                flex.MockJob_builder{NumTestSegments: 1}.Build(),
		}.Build())
		require.NoError(t, err)
		assert.Equal(t, want, job.GetRequest().GetPath(), "given %q", given)
	}
}

// TestWorkResultsForRST checks that Complete hands the RST a result with parts for every request,
// that MayHaveWritten is the inverse of the recorded NeverAllowedToStart, and that the recorded
// results do not change. Results that do not match the requests are an error for a finish. For an
// abort they get the segment's parts and count as ones that may have written.
func TestWorkResultsForRST(t *testing.T) {
	newJob := func(results map[string]worker.WorkResult) *Job {
		job := &Job{Job: &beeremote.Job{Id: "job-1"}, WorkResults: results}
		for i := range 2 {
			job.Segments = append(job.Segments, &Segment{segment: &flex.WorkRequest_Segment{
				OffsetStart: int64(i * 10), OffsetStop: int64(i*10 + 9), PartsStart: int32(i + 1), PartsStop: int32(i + 1),
			}})
		}
		return job
	}
	completed := worker.WorkResult{WorkResult: &flex.Work{RequestId: "0", Status: &flex.Work_Status{State: flex.Work_COMPLETED},
		Parts: []*flex.Work_Part{{PartNumber: 1, Completed: true}}}}
	neverSent := worker.WorkResult{NeverAllowedToStart: true, WorkResult: &flex.Work{RequestId: "1", Status: &flex.Work_Status{State: flex.Work_CANCELLED}}}

	t.Run("every request gets its parts", func(t *testing.T) {
		job := newJob(map[string]worker.WorkResult{"0": completed, "1": neverSent})

		results, err := job.workResultsForRST(false)

		require.NoError(t, err)
		require.Len(t, results, 2)
		assert.True(t, proto.Equal(completed.WorkResult, &flex.Work{RequestId: "0", Status: completed.WorkResult.GetStatus(), Parts: results[0].GetParts()}), "a result with parts keeps them")
		assert.True(t, results[0].GetMayHaveWritten(), "a request remote let start may have written")
		assert.False(t, completed.WorkResult.GetMayHaveWritten(), "the recorded result must not change")
		require.Len(t, results[1].GetParts(), 1)
		assert.Equal(t, int32(2), results[1].GetParts()[0].GetPartNumber())
		assert.False(t, results[1].GetParts()[0].GetCompleted())
		assert.False(t, results[1].GetMayHaveWritten(), "a request remote never let start wrote nothing")
		assert.Equal(t, flex.Work_CANCELLED, results[1].GetStatus().GetState(), "the recorded state is kept")
		assert.Empty(t, neverSent.WorkResult.GetParts(), "the recorded result must not change")
	})

	t.Run("a missing result is an error", func(t *testing.T) {
		_, err := newJob(map[string]worker.WorkResult{"0": completed}).workResultsForRST(false)
		assert.ErrorContains(t, err, "1 work results for 2 work requests")
	})

	t.Run("a result for an unknown request is an error", func(t *testing.T) {
		_, err := newJob(map[string]worker.WorkResult{"0": completed, "7": neverSent}).workResultsForRST(false)
		assert.ErrorContains(t, err, "no work result for request 1")
	})

	t.Run("a result whose part count differs from its segment is an error", func(t *testing.T) {
		extraPart := worker.WorkResult{WorkResult: &flex.Work{RequestId: "0", Status: &flex.Work_Status{State: flex.Work_COMPLETED},
			Parts: []*flex.Work_Part{{PartNumber: 1, Completed: true}, {PartNumber: 2, Completed: true}}}}
		_, err := newJob(map[string]worker.WorkResult{"0": extraPart, "1": neverSent}).workResultsForRST(false)
		assert.ErrorContains(t, err, "has 2 parts but its segment has 1")
	})

	assertSegmentPartsMayHaveWritten := func(t *testing.T, result *flex.Work, partNumber int32) {
		t.Helper()
		require.Len(t, result.GetParts(), 1)
		assert.Equal(t, partNumber, result.GetParts()[0].GetPartNumber())
		assert.False(t, result.GetParts()[0].GetCompleted())
		assert.True(t, result.GetMayHaveWritten(), "a result that does not match may have written")
	}

	t.Run("an abort fills a result whose part count differs from its segment", func(t *testing.T) {
		extraPart := worker.WorkResult{WorkResult: &flex.Work{RequestId: "0", Status: &flex.Work_Status{State: flex.Work_COMPLETED},
			Parts: []*flex.Work_Part{{PartNumber: 1, Completed: true}, {PartNumber: 2, Completed: true}}},
			NeverAllowedToStart: true}

		results, err := newJob(map[string]worker.WorkResult{"0": extraPart, "1": neverSent}).workResultsForRST(true)

		require.NoError(t, err)
		require.Len(t, results, 2)
		assertSegmentPartsMayHaveWritten(t, results[0], 1)
		assert.Equal(t, flex.Work_COMPLETED, results[0].GetStatus().GetState(), "the recorded state is kept")
		assert.Len(t, extraPart.WorkResult.GetParts(), 2, "the recorded result must not change")
		assert.False(t, results[1].GetMayHaveWritten(), "a result without parts that was never let start wrote nothing")
	})

	t.Run("an abort fills a missing result and keeps a result for an unknown request", func(t *testing.T) {
		unknown := worker.WorkResult{WorkResult: &flex.Work{RequestId: "7", Status: &flex.Work_Status{State: flex.Work_CANCELLED},
			Parts: []*flex.Work_Part{{PartNumber: 1}}}}

		results, err := newJob(map[string]worker.WorkResult{"0": completed, "7": unknown}).workResultsForRST(true)

		require.NoError(t, err)
		require.Len(t, results, 3)
		assert.Equal(t, "0", results[0].GetRequestId())
		assertSegmentPartsMayHaveWritten(t, results[1], 2)
		assert.Equal(t, "1", results[1].GetRequestId())
		assert.Equal(t, "job-1", results[1].GetJobId())
		assert.Equal(t, "7", results[2].GetRequestId())
		assert.True(t, results[2].GetMayHaveWritten(), "a result for an unknown request keeps its recorded flag")
	})
}

// completeRecorder is an RST that counts the finishes and aborts Complete asks it for, and keeps the
// content lock of the last call. The embedded Provider is nil, so any other call panics.
type completeRecorder struct {
	rst.Provider
	finishes    int
	aborts      int
	contentLock rst.ContentLock
}

func (r *completeRecorder) CompleteWorkRequests(ctx context.Context, job *beeremote.Job, workResults []*flex.Work, abort bool, contentLock rst.ContentLock) error {
	r.contentLock = contentLock
	if abort {
		r.aborts++
		return nil
	}
	r.finishes++
	return nil
}

// TestCompleteRequiresContentLock checks that a sync job is finished only while its file holds the
// content lock, whatever state its work ended in. Otherwise the RST is not called, so the user
// decides. An abort always reaches the RST, with the lock as Complete read it.
func TestCompleteRequiresContentLock(t *testing.T) {
	newJob := func(state flex.Work_State, sync bool) *Job {
		request := &beeremote.JobRequest{Path: "/file", RemoteStorageTarget: 1}
		if sync {
			request.Type = &beeremote.JobRequest_Sync{Sync: &flex.SyncJob{Operation: flex.SyncJob_DOWNLOAD}}
		} else {
			request.Type = &beeremote.JobRequest_Mock{Mock: &flex.MockJob{}}
		}
		return &Job{
			Job:      &beeremote.Job{Id: "job-1", Request: request},
			Segments: []*Segment{{segment: &flex.WorkRequest_Segment{OffsetStop: 9, PartsStart: 1, PartsStop: 1}}},
			WorkResults: map[string]worker.WorkResult{"0": {WorkResult: &flex.Work{RequestId: "0",
				Status: &flex.Work_Status{State: state}}}},
		}
	}
	lockCheck := func(contentLock rst.ContentLock) (readContentLockFn, *int) {
		calls := 0
		return func(context.Context, string) rst.ContentLock {
			calls++
			return contentLock
		}, &calls
	}

	t.Run("a locked file is finished", func(t *testing.T) {
		client := &completeRecorder{}
		check, _ := lockCheck(rst.ContentLock{Held: true})

		require.NoError(t, newJob(flex.Work_COMPLETED, true).Complete(context.Background(), client, false, check))

		assert.Equal(t, 1, client.finishes)
		assert.Zero(t, client.aborts)
	})

	t.Run("an unlocked file neither finishes nor aborts", func(t *testing.T) {
		client := &completeRecorder{}
		check, _ := lockCheck(rst.ContentLock{})

		err := newJob(flex.Work_COMPLETED, true).Complete(context.Background(), client, false, check)

		require.ErrorContains(t, err, "no longer locked")
		assert.Zero(t, client.finishes)
		assert.Zero(t, client.aborts)
	})

	t.Run("a missing file neither finishes nor aborts", func(t *testing.T) {
		client := &completeRecorder{}
		check, _ := lockCheck(rst.ContentLock{Missing: true})

		err := newJob(flex.Work_COMPLETED, true).Complete(context.Background(), client, false, check)

		require.ErrorContains(t, err, "no longer exists")
		assert.Zero(t, client.finishes)
		assert.Zero(t, client.aborts)
	})

	t.Run("a lock check that fails neither finishes nor aborts", func(t *testing.T) {
		client := &completeRecorder{}
		check, _ := lockCheck(rst.ContentLock{Err: errors.New("meta unreachable")})

		err := newJob(flex.Work_COMPLETED, true).Complete(context.Background(), client, false, check)

		require.ErrorContains(t, err, "meta unreachable")
		assert.Zero(t, client.finishes)
		assert.Zero(t, client.aborts)
	})

	t.Run("results that do not match the segments block a finish but not an abort", func(t *testing.T) {
		newMismatched := func() *Job {
			job := newJob(flex.Work_COMPLETED, true)
			job.WorkResults["0"].WorkResult.Parts = []*flex.Work_Part{{PartNumber: 1}, {PartNumber: 2}}
			return job
		}
		check, calls := lockCheck(rst.ContentLock{Held: true})

		client := &completeRecorder{}
		require.ErrorContains(t, newMismatched().Complete(context.Background(), client, false, check), "this is a bug")
		assert.Zero(t, client.finishes)

		require.NoError(t, newMismatched().Complete(context.Background(), client, true, check))
		assert.Equal(t, 1, client.aborts)
		assert.Equal(t, 1, *calls, "only the abort reads the lock")
	})

	t.Run("a finish of work that did not complete also needs the lock", func(t *testing.T) {
		for _, state := range []flex.Work_State{flex.Work_FAILED, flex.Work_CANCELLED, flex.Work_UNKNOWN} {
			client := &completeRecorder{}
			check, calls := lockCheck(rst.ContentLock{})

			err := newJob(state, true).Complete(context.Background(), client, false, check)

			require.ErrorContains(t, err, "no longer locked", state.String())
			assert.Equal(t, 1, *calls, state.String())
			assert.Zero(t, client.finishes, state.String())
		}
	})

	t.Run("an abort reaches the RST with the lock as read", func(t *testing.T) {
		checkErr := errors.New("meta unreachable")
		for name, tc := range map[string]struct {
			read rst.ContentLock
			want rst.ContentLock
		}{
			"held":         {read: rst.ContentLock{Held: true}, want: rst.ContentLock{Held: true}},
			"not held":     {read: rst.ContentLock{}, want: rst.ContentLock{}},
			"missing":      {read: rst.ContentLock{Missing: true}, want: rst.ContentLock{Missing: true}},
			"check failed": {read: rst.ContentLock{Held: true, Missing: true, Err: checkErr}, want: rst.ContentLock{Err: checkErr}},
		} {
			client := &completeRecorder{}
			check, calls := lockCheck(tc.read)

			require.NoError(t, newJob(flex.Work_CANCELLED, true).Complete(context.Background(), client, true, check), name)

			assert.Equal(t, 1, *calls, name)
			assert.Equal(t, 1, client.aborts, name)
			assert.Equal(t, tc.want, client.contentLock, "a failed check never reads as held or missing: "+name)
		}
	})

	t.Run("a job that is not sync is not checked", func(t *testing.T) {
		for _, abort := range []bool{false, true} {
			client := &completeRecorder{}
			check, calls := lockCheck(rst.ContentLock{})
			require.NoError(t, newJob(flex.Work_COMPLETED, false).Complete(context.Background(), client, abort, check))
			assert.Zero(t, *calls)
			assert.Equal(t, rst.ContentLock{}, client.contentLock)
		}
	})
}

// TestCheckPartsMatchSegment checks when the parts a node recorded for a request count as the parts
// of the request's segment. A sync job compares each part's number and byte range. A mock job
// compares only the count.
func TestCheckPartsMatchSegment(t *testing.T) {
	segment := &flex.WorkRequest_Segment{OffsetStart: 0, OffsetStop: 9, PartsStart: 1, PartsStop: 2}
	// otherSegment has the same number of parts as segment, over other byte ranges.
	otherSegment := &flex.WorkRequest_Segment{OffsetStart: 0, OffsetStop: 19, PartsStart: 1, PartsStop: 2}
	newJob := func(sync bool) *Job {
		request := &beeremote.JobRequest{Path: "/file", RemoteStorageTarget: 1, Type: &beeremote.JobRequest_Mock{Mock: &flex.MockJob{}}}
		if sync {
			request.Type = &beeremote.JobRequest_Sync{Sync: &flex.SyncJob{Operation: flex.SyncJob_UPLOAD}}
		}
		return &Job{Job: &beeremote.Job{Id: "job-1", Request: request}, Segments: []*Segment{{segment: segment}}}
	}
	reported := func(segment *flex.WorkRequest_Segment) []*flex.Work_Part {
		parts := rst.NewWorkParts(segment)
		for _, part := range parts {
			part.Completed = true
			part.EntityTag = "etag"
		}
		return parts
	}
	// downloaded returns the segment's parts with each OffsetStart set by start, the way the S3
	// provider moves it forward as a download writes.
	downloaded := func(segment *flex.WorkRequest_Segment, start func(*flex.Work_Part) int64) []*flex.Work_Part {
		parts := reported(segment)
		for _, part := range parts {
			part.OffsetStart = start(part)
		}
		return parts
	}

	for name, tc := range map[string]struct {
		sync      bool
		requestID string
		parts     []*flex.Work_Part
		wantErr   string
	}{
		"sync parts of the segment, with progress": {sync: true, requestID: "0", parts: reported(segment)},
		"sync parts at other byte ranges":          {sync: true, requestID: "0", parts: reported(otherSegment), wantErr: "has part 1 ending at byte 9 but its segment has part 1 ending at byte 4"},
		"download parts moved to their end":        {sync: true, requestID: "0", parts: downloaded(segment, func(p *flex.Work_Part) int64 { return p.GetOffsetStop() + 1 })},
		"download parts moved partway":             {sync: true, requestID: "0", parts: downloaded(segment, func(p *flex.Work_Part) int64 { return p.GetOffsetStart() + 2 })},
		"a start before its part":                  {sync: true, requestID: "0", parts: downloaded(segment, func(p *flex.Work_Part) int64 { return p.GetOffsetStart() - 1 }), wantErr: "has part 1 at offset -1, outside its segment's part 1 at bytes 0-4"},
		"a start past the end of its part":         {sync: true, requestID: "0", parts: downloaded(segment, func(p *flex.Work_Part) int64 { return p.GetOffsetStop() + 2 }), wantErr: "has part 1 at offset 6, outside its segment's part 1 at bytes 0-4"},
		"sync parts of another count":              {sync: true, requestID: "0", parts: reported(otherSegment)[:1], wantErr: "has 1 parts but its segment has 2"},
		"sync report without parts":                {sync: true, requestID: "0", wantErr: "has 0 parts but its segment has 2"},
		"a request without a segment":              {sync: true, requestID: "1", parts: reported(segment), wantErr: `request "1" has no segment`},
		"mock parts at other byte ranges":          {requestID: "0", parts: reported(otherSegment)},
		"mock parts of another count":              {requestID: "0", parts: reported(otherSegment)[:1], wantErr: "has 1 parts but its segment has 2"},
	} {
		t.Run(name, func(t *testing.T) {
			err := newJob(tc.sync).checkPartsMatchSegment(tc.requestID, tc.parts)
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tc.wantErr)
		})
	}

	t.Run("a finish refuses sync parts at other byte ranges and an abort fills them", func(t *testing.T) {
		job := newJob(true)
		job.WorkResults = map[string]worker.WorkResult{"0": {WorkResult: &flex.Work{RequestId: "0",
			Status: &flex.Work_Status{State: flex.Work_COMPLETED}, Parts: reported(otherSegment)}}}

		_, err := job.workResultsForRST(false)
		require.ErrorContains(t, err, "does not match its segments")

		results, err := job.workResultsForRST(true)
		require.NoError(t, err)
		require.Len(t, results, 1)
		assert.Equal(t, rst.NewWorkParts(segment)[1].GetOffsetStart(), results[0].GetParts()[1].GetOffsetStart(), "an abort gets the segment's parts")
		assert.True(t, results[0].GetMayHaveWritten(), "and counts the request as one that may have written")
	})
}
