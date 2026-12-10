package workmgr

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-go/common/rst"
	"github.com/thinkparq/protobuf/go/flex"
)

// Helper function to create a temporary path for testing under the provided
// path. Returns the full path that should be used for BadgerDB and a function
// that should be called (usually with defer) to cleanup after the test. Will
// fail the test if the cleanup function encounters any errors
func tempPathForTesting(path string) (string, func(tb testing.TB), error) {
	tempDBPath, err := os.MkdirTemp(path, "mapStoreTestMode")
	if err != nil {
		return "", nil, err
	}

	cleanup := func(tb testing.TB) {
		// Poll for cleanup instead of sleeping a full second per temp path.
		require.Eventually(tb, func() bool {
			return os.RemoveAll(tempDBPath) == nil
		}, 2*time.Second, 25*time.Millisecond, "error cleaning up after test")
	}

	return tempDBPath, cleanup, nil
}

// Used to assert the number of items in the workJournal and jobStore matches the expectedLen. This
// function is only meant for testing.
func assertDBEntriesLenForTesting(mgr *Manager, expectedLen int) error {

	getWork, releaseWork, err := mgr.workJournal.GetEntries()
	if err != nil {
		return err
	}
	defer releaseWork()

	getJob, releaseJob, err := mgr.jobStore.GetEntries()
	if err != nil {
		return err
	}
	defer releaseJob()

	entriesInWorkJournal := 0
	for {
		work, err := getWork()
		if err != nil {
			return err
		}
		if work == nil {
			break
		}
		entriesInWorkJournal++
	}

	if expectedLen != entriesInWorkJournal {
		return fmt.Errorf("number of entries (%d) in the work journal doesn't match expectations (%d)", entriesInWorkJournal, expectedLen)
	}

	entriesInJobStore := 0
	for {
		job, err := getJob()
		if err != nil {
			return err
		}
		if job == nil {
			break
		}
		entriesInJobStore++
	}
	if expectedLen != entriesInJobStore {
		return fmt.Errorf("number of entries (%d) in the job store doesn't match expectations (%d)", entriesInJobStore, expectedLen)
	}

	return nil
}

// newWorkFromRequest() accepts a work request and generates the initial work result. The state of
// the new work will always be scheduled.
func newWorkFromRequest(workRequest *workRequest) *work {
	parts := rst.NewWorkParts(workRequest.Segment)

	return &work{
		Work: flex.Work_builder{
			Path:      workRequest.Path,
			JobId:     workRequest.JobId,
			RequestId: workRequest.RequestId,
			Status: flex.Work_Status_builder{
				State:   flex.Work_SCHEDULED,
				Message: "worker node accepted work request",
			}.Build(),
			Parts: parts,
		}.Build(),
	}
}

func appendMessage(original string, addition string) string {
	if original == "" {
		return addition
	}
	return original + "; " + addition
}
