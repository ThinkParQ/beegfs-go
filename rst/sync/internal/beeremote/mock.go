package beeremote

import (
	"context"

	"github.com/stretchr/testify/mock"
	"github.com/thinkparq/protobuf/go/beeremote"
	"github.com/thinkparq/protobuf/go/flex"
)

// To test indirectly when initializing WorkMgr in the config specify "mock:0" as the
// "BeeRemoteAddress" then before making any requests use type assertion to get the underlying mock
// client to setup expectations:
//
// mockBeeRemote, _ := mgr.beeRemoteClient.(*beeremote.MockProvider)
// mockBeeRemote.On("UpdateWorkRequest", mock.Anything).Return(&flex.Response{Success: true,
// Message: "test requests a success response"}, nil)
type MockProvider struct {
	mock.Mock
}

var _ Provider = &MockProvider{}

// Currently there is no reason we want to mock initializing a mock provider.
func (c *MockProvider) init(config Config) error {
	return nil
}

// Currently there is no reason we want to mock disconnecting a mock provider.
func (c *MockProvider) disconnect() error {
	return nil
}

// updateWork returns the error set as the first return argument. A test that needs the call to see
// its context, for example to block until the context ends, sets a func(context.Context) error as
// an optional second argument. That function then runs and its result is returned instead.
func (c *MockProvider) updateWork(ctx context.Context, workResult *flex.Work) error {
	args := c.Called(workResult)
	if len(args) > 1 {
		if call, ok := args.Get(1).(func(context.Context) error); ok {
			return call(ctx)
		}
	}
	err, ok := args.Get(0).(error)
	if err != nil && !ok {
		panic("error type used for test is invalid")
	}
	if err != nil {
		return err
	}
	return nil
}

// submitJob returns the error set as the first return argument. A test that needs the job remote
// answers with sets it as an optional second argument.
func (c *MockProvider) submitJob(ctx context.Context, jobRequest *beeremote.JobRequest) (*beeremote.Job, error) {
	args := c.Called(jobRequest)
	err, ok := args.Get(0).(error)
	if args.Get(0) != nil && !ok {
		panic("error type used for test is invalid")
	}
	var job *beeremote.Job
	if len(args) > 1 {
		job, _ = args.Get(1).(*beeremote.Job)
	}
	return job, err
}
