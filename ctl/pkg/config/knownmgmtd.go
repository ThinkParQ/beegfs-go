package config

import (
	"crypto/tls"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/spf13/viper"
	"github.com/thinkparq/beegfs-crypto/go/beecrypt"
	"github.com/thinkparq/beegfs-go/common/beemsg/util"
)

var ConfirmMgmtdID func(addr string, id beecrypt.KeyPairID) error

var (
	mgmtdIDsMu sync.Mutex
	mgmtdIDs   = map[string]beecrypt.KeyPairID{}
)

func KnownMgmtdFile() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("determining the home directory: %w", err)
	}
	return filepath.Join(home, ".config", "beegfs", "known_mgmtd"), nil
}

func MgmtdID(addr string, crypto *util.ConnCrypto) (beecrypt.KeyPairID, error) {
	if s := viper.GetString(MgmtdIdKey); s != "" {
		id, err := beecrypt.ParseKeyPairID(s)
		if err != nil {
			return beecrypt.KeyPairID{}, fmt.Errorf("--%s must be set to the management's key pair ID (sha256:<64 hex digits>): %w", MgmtdIdKey, err)
		}
		return id, nil
	}

	mgmtdIDsMu.Lock()
	defer mgmtdIDsMu.Unlock()

	if id, ok := mgmtdIDs[addr]; ok {
		return id, nil
	}

	id, err := resolveMgmtdID(addr, crypto)
	if err != nil {
		return beecrypt.KeyPairID{}, err
	}
	mgmtdIDs[addr] = id
	return id, nil
}

func resolveMgmtdID(addr string, crypto *util.ConnCrypto) (beecrypt.KeyPairID, error) {
	path, err := KnownMgmtdFile()
	if err != nil {
		return beecrypt.KeyPairID{}, err
	}
	known, err := readKnownMgmtd(path)
	if err != nil {
		return beecrypt.KeyPairID{}, err
	}
	if id, ok := known[addr]; ok {
		return id, nil
	}

	if ConfirmMgmtdID == nil {
		return beecrypt.KeyPairID{}, fmt.Errorf("the key pair ID of the management at %s is unknown, set --%s to it (sha256:<64 hex digits>)", addr, MgmtdIdKey)
	}

	id, err := probeMgmtdID(addr, crypto)
	if err != nil {
		return beecrypt.KeyPairID{}, fmt.Errorf("fetching the key pair ID of the management at %s: %w", addr, err)
	}
	if err := ConfirmMgmtdID(addr, id); err != nil {
		return beecrypt.KeyPairID{}, err
	}

	known, err = readKnownMgmtd(path)
	if err != nil {
		return beecrypt.KeyPairID{}, err
	}
	known[addr] = id
	if err := writeKnownMgmtd(path, known); err != nil {
		return beecrypt.KeyPairID{}, err
	}
	return id, nil
}

func ForgetMgmtdID(addr string) (bool, error) {
	path, err := KnownMgmtdFile()
	if err != nil {
		return false, err
	}
	known, err := readKnownMgmtd(path)
	if err != nil {
		return false, err
	}
	if _, ok := known[addr]; !ok {
		return false, nil
	}
	delete(known, addr)
	return true, writeKnownMgmtd(path, known)
}

func probeMgmtdID(addr string, crypto *util.ConnCrypto) (beecrypt.KeyPairID, error) {
	tlsConfig, err := crypto.KeyPair.GRPCClientTLSConfig(crypto.Mode, crypto.KxGroup, func(beecrypt.KeyPairID) bool {
		return true
	})
	if err != nil {
		return beecrypt.KeyPairID{}, err
	}

	dialer := &net.Dialer{Timeout: viper.GetDuration(ConnTimeoutKey)}
	conn, err := tls.DialWithDialer(dialer, "tcp", addr, tlsConfig)
	if err != nil {
		return beecrypt.KeyPairID{}, err
	}
	defer conn.Close()

	certs := conn.ConnectionState().PeerCertificates
	if len(certs) == 0 {
		return beecrypt.KeyPairID{}, errors.New("the management sent no certificate")
	}
	return beecrypt.KeyPairIDFromCert(certs[0].Raw)
}

func readKnownMgmtd(path string) (map[string]beecrypt.KeyPairID, error) {
	known := map[string]beecrypt.KeyPairID{}

	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return known, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading %q: %w", path, err)
	}

	for i, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if len(fields) != 2 {
			return nil, fmt.Errorf("%s line %d: expected \"<address> <key pair ID>\"", path, i+1)
		}
		id, err := beecrypt.ParseKeyPairID(fields[1])
		if err != nil {
			return nil, fmt.Errorf("%s line %d: %w", path, i+1, err)
		}
		known[fields[0]] = id
	}
	return known, nil
}

func writeKnownMgmtd(path string, known map[string]beecrypt.KeyPairID) error {
	var b strings.Builder
	for _, addr := range slices.Sorted(maps.Keys(known)) {
		fmt.Fprintf(&b, "%s %s\n", addr, known[addr])
	}

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return fmt.Errorf("creating %q: %w", dir, err)
	}

	tmp, err := os.CreateTemp(dir, ".known_mgmtd-*")
	if err != nil {
		return fmt.Errorf("writing %q: %w", path, err)
	}
	defer os.Remove(tmp.Name())

	if _, err := tmp.WriteString(b.String()); err != nil {
		tmp.Close()
		return fmt.Errorf("writing %q: %w", path, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("writing %q: %w", path, err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("writing %q: %w", path, err)
	}
	return nil
}
