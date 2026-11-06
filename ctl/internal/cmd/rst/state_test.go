package rst

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/protobuf/go/flex"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestStateChange(t *testing.T) {
	cmd := newTargetSetStateCmd()

	change, err := stateChange(cmd, "unavailable", "maintenance")
	require.NoError(t, err)
	assert.True(t, change.Unavailable)
	assert.Equal(t, "maintenance", change.Message)

	change, err = stateChange(cmd, "available", "")
	require.NoError(t, err)
	assert.False(t, change.Unavailable)

	_, err = stateChange(cmd, "offline", "")
	assert.ErrorContains(t, err, `unknown state "offline"`)

	require.NoError(t, cmd.Flags().Set("message", "x"))
	_, err = stateChange(cmd, "available", "x")
	assert.ErrorContains(t, err, "--message only applies to unavailable", "an available target has nothing to explain")
}

func TestSetStateCommandsAreRegistered(t *testing.T) {
	for _, root := range []string{"target", "backend"} {
		cmd := newTargetCmd()
		if root == "backend" {
			cmd = newBackendCmd()
		}
		found, _, err := cmd.Find([]string{"set-state"})
		require.NoError(t, err, root)
		assert.Equal(t, "set-state", found.Name(), root)
		assert.NotNil(t, found.Flags().Lookup("message"), root)
		assert.Nil(t, found.Flags().Lookup("allow-unavailable"), "%s: set-state available always verifies", root)
		assert.Error(t, found.Args(found, []string{"1"}), "%s: set-state takes the target and the state", root)
	}
}

func TestStateViews(t *testing.T) {
	since := timestamppb.New(time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC))
	target := &flex.RemoteStorageTarget{Id: 3, Name: "archive", Type: &flex.RemoteStorageTarget_S3_{S3: &flex.RemoteStorageTarget_S3{}}}
	available := shownTarget{effective: target}
	assert.Equal(t, "available", available.stateText())
	assert.Equal(t, "-", available.stateMessage())
	assert.Nil(t, available.stateView())
	assert.Equal(t, "available", available.stateDetail())

	down := &flex.RemoteStorageTarget{Id: 3, Name: "archive", Type: target.Type,
		Unavailable: &flex.RSTUnavailable{Message: "maintenance", Since: since}}
	shown := shownTarget{effective: down}
	assert.Equal(t, "unavailable", shown.stateText())
	assert.Equal(t, "maintenance", shown.stateMessage())
	assert.Equal(t, map[string]any{"message": "maintenance", "since": "2026-11-24T10:00:00Z"}, shown.stateView())
	assert.Equal(t, "unavailable: maintenance (since 2026-11-24T10:00:00Z)", shown.stateDetail())

	view := targetView(shown, false)
	assert.Equal(t, "unavailable", view["state"])
	assert.Equal(t, shown.stateView(), view["unavailable"])
}

// A backend's state comes from the rule Remote applies to it: a backend that fails its checks is
// unavailable with the reason, which wins over an admin's note.
func TestBackendStateViews(t *testing.T) {
	complete := &flex.RemoteStorageTarget_S3{EndpointUrl: "https://s3.example.com", Region: "us-east-1", AccessKey: "k", SecretKey: "s"}
	backend := &flex.RemoteStorageTarget{Name: "site", Type: &flex.RemoteStorageTarget_S3_{S3: complete}}
	shown := shownTarget{effective: backend, isBackend: true}
	assert.Equal(t, "available", shown.stateText())

	backend.SetUnavailable(&flex.RSTUnavailable{Message: "maintenance"})
	assert.Equal(t, "maintenance", shown.stateMessage())

	backend.GetS3().SetRegion("")
	assert.Equal(t, "unavailable", shown.stateText())
	assert.Contains(t, shown.stateMessage(), "cannot be set up: ")
	assert.Contains(t, shown.stateMessage(), "region")
}
