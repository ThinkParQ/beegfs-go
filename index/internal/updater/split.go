package updater

// Split updates: with Config.Split set, a normal run walks only the deepest folder that holds
// every changed directory, or one run per changed child of that folder. A run finds new, moved
// and deleted directories only below its own top. So a folder moved from one top to another is
// rebuilt by its new top's run and deleted by its old top's run.

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/thinkparq/protobuf/go/beeindex"
	"go.uber.org/zap"
)

// dirPaths are the paths below the index root of one suspect file's directories, "." for the
// root. unknown is set when some inode has no path, as the other names of a hard link have none.
type dirPaths struct {
	byInode map[uint64]string
	unknown bool
}

// top is one run of a split update.
type top struct {
	path   string
	inodes []uint64
	file   string
}

func names(p string) []string {
	if p == "." {
		return nil
	}
	return strings.Split(p, "/")
}

func (u *Updater) Splits() bool {
	return u.cfg.Split
}

// plan returns the tops a normal run walks, or nil for one whole run. The top is the common
// folder when it changed itself, and otherwise each changed child of it.
func (u *Updater) plan(nums []uint64) []top {
	if !u.cfg.Split {
		return nil
	}
	dirs := map[uint64]string{}
	for _, n := range nums {
		p, ok := u.paths[n]
		if !ok || p.unknown {
			u.log.Info("update plan: one whole run, because a suspect file is from before the restart or holds hard links' other names", zap.Uint64("suspect_file", n))
			return nil
		}
		maps.Copy(dirs, p.byInode)
	}
	var common []string
	first := true
	for _, d := range dirs {
		n := names(d)
		if first {
			common, first = n, false
		}
		k := 0
		for k < len(common) && k < len(n) && common[k] == n[k] {
			k++
		}
		common = common[:k]
	}
	a := "."
	if len(common) > 0 {
		a = strings.Join(common, "/")
	}
	byTop := map[string][]uint64{}
	for ino, d := range dirs {
		n := names(d)
		if len(n) == len(common) {
			byTop = map[string][]uint64{a: slices.Collect(maps.Keys(dirs))}
			break
		}
		t := strings.Join(n[:len(common)+1], "/")
		byTop[t] = append(byTop[t], ino)
	}
	paths := slices.Sorted(maps.Keys(byTop))
	u.log.Info("update plan", zap.String("common_folder", a), zap.Int("directories", len(dirs)), zap.Strings("tops", paths))
	if paths[0] == "." {
		return nil
	}
	tops := make([]top, len(paths))
	for i, p := range paths {
		tops[i] = top{path: p, inodes: byTop[p], file: filepath.Join(u.work, fmt.Sprintf("update-suspects-%d", i))}
	}
	return tops
}

// split runs the tool once per top, two at a time with half the threads each, each lane in its
// own parking lot. After a failed run no new run starts, the update fails, and the suspect files
// stay for the next run.
func (u *Updater) split(ctx context.Context, r *Run, summary *beeindex.RunSummary, tops []top) bool {
	for _, t := range tops {
		if err := os.WriteFile(t.file, suspectLines(slices.Values(t.inodes)), 0o644); err != nil {
			summary.Error = err.Error()
			return false
		}
		defer os.Remove(t.file)
	}
	lanes := min(len(tops), len(u.lots))
	threads := max(1, u.cfg.Threads/lanes)
	var mu sync.Mutex
	next, failed := 0, false
	var wg sync.WaitGroup
	for lane := range lanes {
		lot := u.lots[lane]
		wg.Go(func() {
			for {
				mu.Lock()
				if failed || next == len(tops) {
					mu.Unlock()
					return
				}
				t := tops[next]
				next++
				mu.Unlock()
				var run beeindex.RunSummary
				ok := u.tool(ctx, r, &run, t.path, threads, lot, "--suspect-method", "1", "--suspect-file", t.file)
				mu.Lock()
				summary.ErrorLines += run.ErrorLines
				if run.ExitCode != 0 {
					summary.ExitCode = run.ExitCode
				}
				if !ok && !failed {
					failed = true
					summary.Error = "run on " + t.path + ": " + run.Error
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return !failed
}
