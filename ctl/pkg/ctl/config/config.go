package config

import (
	"context"
	"fmt"
	"strings"

	"github.com/thinkparq/beegfs-go/ctl/pkg/config"
	pm "github.com/thinkparq/protobuf/go/management"
)

type Entry struct {
	Key   string
	Value string
}

func entriesFromProto(in []*pm.ConfigEntry) []Entry {
	entries := make([]Entry, 0, len(in))
	for _, e := range in {
		entries = append(entries, Entry{Key: e.GetKey(), Value: e.GetValue()})
	}
	return entries
}

func Get(ctx context.Context, keys []string) ([]Entry, error) {
	mgmtd, err := config.ManagementClient()
	if err != nil {
		return nil, err
	}

	resp, err := mgmtd.GetConfig(ctx, &pm.GetConfigRequest{Keys: keys})
	if err != nil {
		return nil, fmt.Errorf("getting config: %w", err)
	}

	return entriesFromProto(resp.GetEntries()), nil
}

func ParseAssignments(args []string) ([]Entry, error) {
	entries := make([]Entry, 0, len(args))
	for _, arg := range args {
		key, value, ok := strings.Cut(arg, "=")
		if !ok || key == "" {
			return nil, fmt.Errorf("invalid assignment %q, expected <key>=<value>", arg)
		}
		entries = append(entries, Entry{Key: key, Value: value})
	}
	return entries, nil
}

func Set(ctx context.Context, entries []Entry) ([]Entry, error) {
	mgmtd, err := config.ManagementClient()
	if err != nil {
		return nil, err
	}

	req := &pm.SetConfigRequest{}
	for _, e := range entries {
		req.Entries = append(req.Entries, &pm.ConfigEntry{Key: &e.Key, Value: &e.Value})
	}

	resp, err := mgmtd.SetConfig(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("setting config: %w", err)
	}
	return entriesFromProto(resp.GetEntries()), nil
}
