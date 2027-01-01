package agentls

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const HubCacheTTL = 30 * time.Second

// HubInfo describes a live Antigravity Language Server Hub discovered from a lockfile.
type HubInfo struct {
	Port      string
	CSRFToken string
	PID       int
	Path      string
}

type lockfileCandidate struct {
	path    string
	modTime time.Time
}

// DiscoverHub locates the newest live hub_*.json lockfile.
// When daemonPath is empty, it scans ~/.gemini/*/daemon/hub_*.json.
// When daemonPath is a file, it inspects that lockfile directly.
// When daemonPath is a directory, it scans <daemonPath>/hub_*.json.
func DiscoverHub(daemonPath string) (HubInfo, error) {
	return discoverHubWithHome(daemonPath, "")
}

func discoverHubWithHome(daemonPath, homeOverride string) (HubInfo, error) {
	var paths []string
	var searchDesc string

	if daemonPath != "" {
		info, err := os.Stat(daemonPath)
		if err != nil {
			if os.IsNotExist(err) {
				return HubInfo{}, fmt.Errorf("antigravity hub daemon directory not found: %s: single authoritative LS path requires active Hub", daemonPath)
			}
			return HubInfo{}, fmt.Errorf("stat antigravity hub path %s: %w", daemonPath, err)
		}
		if !info.IsDir() {
			hub, ok := readHubLockfile(daemonPath)
			if !ok {
				return HubInfo{}, fmt.Errorf("antigravity hub config is invalid or its pid is not running: %s", daemonPath)
			}
			return hub, nil
		}
		pattern := filepath.Join(daemonPath, "hub_*.json")
		matches, err := filepath.Glob(pattern)
		if err != nil {
			return HubInfo{}, fmt.Errorf("failed scanning hub lockfiles in %s: %w", daemonPath, err)
		}
		paths = matches
		searchDesc = daemonPath
	} else {
		home := homeOverride
		if home == "" {
			var err error
			home, err = os.UserHomeDir()
			if err != nil {
				return HubInfo{}, fmt.Errorf("resolve home directory for hub discovery: %w", err)
			}
		}
		pattern := filepath.Join(home, ".gemini", "*", "daemon", "hub_*.json")
		matches, err := filepath.Glob(pattern)
		if err != nil {
			return HubInfo{}, fmt.Errorf("failed scanning hub lockfiles %s: %w", pattern, err)
		}
		paths = matches
		searchDesc = pattern
	}

	candidates := make([]lockfileCandidate, 0, len(paths))
	for _, p := range paths {
		if info, err := os.Stat(p); err == nil {
			candidates = append(candidates, lockfileCandidate{path: p, modTime: info.ModTime()})
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].modTime.After(candidates[j].modTime)
	})

	for _, c := range candidates {
		if hub, ok := readHubLockfile(c.path); ok {
			return hub, nil
		}
	}

	return HubInfo{}, fmt.Errorf("antigravity hub is not running (no live hub_*.json in %s): single authoritative LS path requires active Hub", searchDesc)
}

func readHubLockfile(path string) (HubInfo, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return HubInfo{}, false
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	var data map[string]any
	if err := dec.Decode(&data); err != nil || data == nil {
		return HubInfo{}, false
	}

	pid, ok := parseJSONInt(data["pid"])
	if !ok || !isPIDAlive(pid) {
		return HubInfo{}, false
	}

	port := parseJSONPort(data["httpPort"])
	if port == "" {
		return HubInfo{}, false
	}

	csrf, _ := data["csrfToken"].(string)
	csrf = strings.TrimSpace(csrf)
	if csrf == "" {
		return HubInfo{}, false
	}

	return HubInfo{
		Port:      port,
		CSRFToken: csrf,
		PID:       pid,
		Path:      path,
	}, true
}

func parseJSONInt(v any) (int, bool) {
	switch n := v.(type) {
	case json.Number:
		i, err := n.Int64()
		return int(i), err == nil
	case float64:
		return int(n), true
	case int:
		return n, true
	case int64:
		return int(n), true
	default:
		return 0, false
	}
}

func parseJSONPort(v any) string {
	switch p := v.(type) {
	case json.Number:
		if i, err := p.Int64(); err == nil && i > 0 {
			return strconv.FormatInt(i, 10)
		}
	case float64:
		if p > 0 {
			return strconv.FormatInt(int64(p), 10)
		}
	case int:
		if p > 0 {
			return strconv.Itoa(p)
		}
	case string:
		s := strings.TrimSpace(p)
		if s != "" && s != "0" {
			return s
		}
	}
	return ""
}

func isPIDAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}
