package workmgr

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/thinkparq/protobuf/go/flex"
)

func TestNewWorkResponseFromRequest(t *testing.T) {

	workRequest := workRequest{
		flex.WorkRequest_builder{
			JobId:     "123",
			RequestId: "456",
			Segment: flex.WorkRequest_Segment_builder{
				OffsetStart: 0,
				OffsetStop:  12,
				PartsStart:  0,
				PartsStop:   10,
			}.Build(),
		}.Build(),
	}

	workResult := newWorkFromRequest(&workRequest)

	assert.Equal(t, "123", workResult.JobId)
	assert.Equal(t, "456", workResult.RequestId)
	assert.Equal(t, flex.Work_SCHEDULED, workResult.Status.GetState())
	assert.Equal(t, "worker node accepted work request", workResult.Status.GetMessage())
	assert.Len(t, workResult.Parts, 11)
}
