package integration

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/htcondor/cedar/addresses"
)

// waitAddressFile waits for a daemon to publish its command address in its
// <SUBSYS>_ADDRESS_FILE and returns the host:port of the sinful string on the
// file's first line. A daemon given port 0 binds an ephemeral port and reports
// it only there. Remove any stale file before starting the daemon. The wait
// ends early if exited is non-nil and closes.
func waitAddressFile(path string, timeout time.Duration, exited <-chan struct{}) (string, error) {
	deadline := time.After(timeout)
	for {
		if addr, ok := readAddressFile(path); ok {
			return addr, nil
		}
		select {
		case <-deadline:
			return "", fmt.Errorf("no address in %s after %v", path, timeout)
		case <-exited:
			return "", fmt.Errorf("daemon exited before writing %s", path)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// readAddressFile returns the host:port in an address file, or false while the
// file is missing or does not yet hold an address with a real port.
func readAddressFile(path string) (string, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", false
	}
	line, _, _ := strings.Cut(string(data), "\n")
	info, err := addresses.ParseSinful(line)
	if err != nil || info.Host == "" || info.Port == "" || info.Port == "0" {
		return "", false
	}
	return info.PrimaryAddr, true
}
