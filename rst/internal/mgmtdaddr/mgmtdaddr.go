// Package mgmtdaddr picks the management address Remote and Sync hand to CTL. Remote reads
// management.address. Sync uses the value Remote pushes. "auto" takes the address from the BeeGFS
// client of the service's own mount.
package mgmtdaddr

import (
	"github.com/thinkparq/beegfs-go/common/logger"
	ctl "github.com/thinkparq/beegfs-go/ctl/pkg/config"
	"go.uber.org/zap"
)

// Legacy was the default management address before "auto".
const Legacy = "127.0.0.1:8010"

// Resolve returns configured, except that "auto" becomes Legacy when the client of mountPath was
// not found in /proc/fs/beegfs. A service that never set the address used Legacy before, and must
// keep starting where /proc/fs/beegfs is hidden. Callers must set GlobalConfig.AllowUnverifiedMount,
// because no client can verify Legacy. log may be nil.
func Resolve(configured string, clientFound bool, mountPath string, log *logger.Logger) string {
	if configured != ctl.BeeGFSMgmtdAddrAuto || clientFound {
		return configured
	}
	if log != nil {
		log.Warn("the management address is auto, but the BeeGFS client of the mount cannot be read from /proc/fs/beegfs: falling back to the earlier default",
			zap.String("mountPoint", mountPath), zap.String("mgmtdAddress", Legacy),
			zap.String("hint", "set management.address in Remote's configuration, or make /proc/fs/beegfs readable where this service runs"))
	}
	return Legacy
}
