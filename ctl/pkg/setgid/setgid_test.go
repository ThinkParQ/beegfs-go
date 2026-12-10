package setgid

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These tests run without the setgid bit, so the raise never changes the fs gid. They cover how
// readWithFsgid passes back data and errors, and the read-back in setFsgid. They do not check that
// the group is raised on one thread only, or that it is gone once ReadFile returns.

func TestReadWithFsgidReturnsData(t *testing.T) {
	path := filepath.Join(t.TempDir(), "secret")
	require.NoError(t, os.WriteFile(path, []byte("secret"), 0600))

	gid := os.Getgid()
	data, err := readWithFsgid(path, gid)
	require.NoError(t, err)
	assert.Equal(t, []byte("secret"), data)
}

// A caller may act on a missing file, so the read error must come back unwrapped.
func TestReadWithFsgidKeepsNotExist(t *testing.T) {
	gid := os.Getgid()
	_, err := readWithFsgid(filepath.Join(t.TempDir(), "missing"), gid)
	assert.True(t, errors.Is(err, os.ErrNotExist), "got %v", err)
}

// The kernel refuses an fs gid the process does not hold without reporting an error. The read-back
// in setFsgid must turn that into an error, and no data may come back.
func TestReadWithFsgidRefusedRaise(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root may set any fs gid")
	}
	path := filepath.Join(t.TempDir(), "secret")
	require.NoError(t, os.WriteFile(path, []byte("secret"), 0600))

	// No test user holds this gid as its real, effective or saved gid.
	const notHeld = 65000
	require.NotEqual(t, notHeld, os.Getgid())
	require.NotEqual(t, notHeld, os.Getegid())

	data, err := readWithFsgid(path, notHeld)
	assert.Error(t, err)
	assert.Nil(t, data)
}
