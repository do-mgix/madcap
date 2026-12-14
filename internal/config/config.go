package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/BurntSushi/toml"
)

const (
	MetaDirName            = ".mc"
	ConfigFileName         = "config.toml"
	IgnoreFileName         = "ignore"
	StateDBFileName        = "state.db"
	DefaultParallelTTLDays = 14
)

var (
	ErrOutsideCap     = errors.New("path is not inside any registered madcap Cap")
	ErrInvalidProfile = errors.New("invalid profile (must be one of: user, dev, full, custom)")
	ErrCapNotFound    = errors.New("cap not found in global registry")
)

// CapConfig represents the per-Cap configuration stored in .mc/config.toml.
type CapConfig struct {
	ID                    string   `toml:"id"`
	Profile               string   `toml:"profile"`
	ParallelTTLDays       int      `toml:"parallel_ttl_days"`
	GhostPatterns         []string `toml:"ghost_patterns"`
	DriveCapFolderID      string   `toml:"drive_cap_folder_id,omitempty"`
	DriveLiveFolderID     string   `toml:"drive_live_folder_id,omitempty"`
	DriveParallelFolderID string   `toml:"drive_parallel_folder_id,omitempty"`
}

// CapEntry represents an entry in ~/.config/madcap/caps.toml.
type CapEntry struct {
	ID      string `toml:"id"`
	Path    string `toml:"path"`
	Profile string `toml:"profile"`
}

// CapsRegistry represents the global ~/.config/madcap/caps.toml file.
type CapsRegistry struct {
	Caps []CapEntry `toml:"caps"`
}

// ValidProfile returns true if profile is one of the supported presets.
func ValidProfile(profile string) bool {
	switch profile {
	case "user", "dev", "full", "custom":
		return true
	default:
		return false
	}
}

// DefaultCapConfig builds a default CapConfig for the given id and profile.
func DefaultCapConfig(id, profile string) (CapConfig, error) {
	if !ValidProfile(profile) {
		return CapConfig{}, fmt.Errorf("%w: %q", ErrInvalidProfile, profile)
	}
	cfg := CapConfig{
		ID:              id,
		Profile:         profile,
		ParallelTTLDays: DefaultParallelTTLDays,
		GhostPatterns:   DefaultGhostPatterns(profile),
	}
	return cfg, nil
}

// DefaultGhostPatterns returns default ghost file glob patterns for a profile.
func DefaultGhostPatterns(profile string) []string {
	switch profile {
	case "dev":
		return []string{"*.mp4", "*.mkv", "*.iso", "*.tar.gz", "*.zip"}
	case "user", "full", "custom":
		return []string{"*.mp4", "*.mkv", "*.iso"}
	default:
		return []string{"*.mp4", "*.mkv", "*.iso"}
	}
}

// DefaultIgnoreContent returns the default .mc/ignore content for a profile.
func DefaultIgnoreContent(profile string) string {
	switch profile {
	case "user":
		return strings.TrimSpace(`
# madcap ignore rules (profile: user)
.local/
.cache/
.config/
.git/
node_modules/
.Trash*/
.thumbnails/
*.tmp
*.swp
*.swo
*~
*.part
*.crdownload
`) + "\n"
	case "dev":
		return strings.TrimSpace(`
# madcap ignore rules (profile: dev)
.git/
node_modules/
vendor/
dist/
build/
target/
.venv/
venv/
__pycache__/
*.pyc
.pytest_cache/
.mypy_cache/
.idea/
.vscode/
.cache/
*.log
*.tmp
*.swp
*~
`) + "\n"
	case "full":
		return strings.TrimSpace(`
# madcap ignore rules (profile: full)
.cache/
.Trash*/
*.tmp
*.swp
*~
`) + "\n"
	default: // custom
		return strings.TrimSpace(`
# madcap ignore rules (profile: custom)
# Add patterns using .gitignore syntax, e.g.:
# .cache/
# node_modules/
*.tmp
*.swp
`) + "\n"
	}
}

// GlobalConfigDir returns ~/.config/madcap (or MADCAP_CONFIG_DIR if set).
func GlobalConfigDir() (string, error) {
	if override := strings.TrimSpace(os.Getenv("MADCAP_CONFIG_DIR")); override != "" {
		return filepath.Abs(override)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	return filepath.Join(home, ".config", "madcap"), nil
}

// EnsureGlobalConfigDir creates ~/.config/madcap if it does not exist.
func EnsureGlobalConfigDir() (string, error) {
	dir, err := GlobalConfigDir()
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("create config directory: %w", err)
	}
	return dir, nil
}

func CredentialsPath() (string, error) {
	dir, err := GlobalConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "credentials.json"), nil
}

func TokenPath() (string, error) {
	dir, err := GlobalConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "token.json"), nil
}

func CapsRegistryPath() (string, error) {
	dir, err := GlobalConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "caps.toml"), nil
}

func DaemonPIDPath() (string, error) {
	dir, err := GlobalConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "daemon.pid"), nil
}

func DaemonLogPath() (string, error) {
	dir, err := GlobalConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "daemon.log"), nil
}

func DaemonSocketPath() (string, error) {
	dir, err := GlobalConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "daemon.sock"), nil
}

// MetaDir returns <capRoot>/.mc.
func MetaDir(capRoot string) string {
	return filepath.Join(capRoot, MetaDirName)
}

// CapConfigPath returns <capRoot>/.mc/config.toml.
func CapConfigPath(capRoot string) string {
	return filepath.Join(capRoot, MetaDirName, ConfigFileName)
}

// CapIgnorePath returns <capRoot>/.mc/ignore.
func CapIgnorePath(capRoot string) string {
	return filepath.Join(capRoot, MetaDirName, IgnoreFileName)
}

// CapStateDBPath returns <capRoot>/.mc/state.db.
func CapStateDBPath(capRoot string) string {
	return filepath.Join(capRoot, MetaDirName, StateDBFileName)
}

// LoadCapConfig reads .mc/config.toml from a Cap root directory.
func LoadCapConfig(capRoot string) (CapConfig, error) {
	path := CapConfigPath(capRoot)
	var cfg CapConfig
	if _, err := toml.DecodeFile(path, &cfg); err != nil {
		return CapConfig{}, fmt.Errorf("load cap config %s: %w", path, err)
	}
	if cfg.ParallelTTLDays <= 0 {
		cfg.ParallelTTLDays = DefaultParallelTTLDays
	}
	return cfg, nil
}

// SaveCapConfig writes .mc/config.toml atomically inside a Cap root directory.
func SaveCapConfig(capRoot string, cfg CapConfig) error {
	metaDir := MetaDir(capRoot)
	if err := os.MkdirAll(metaDir, 0o755); err != nil {
		return fmt.Errorf("create .mc dir: %w", err)
	}
	var buf bytes.Buffer
	if err := toml.NewEncoder(&buf).Encode(cfg); err != nil {
		return fmt.Errorf("encode cap config: %w", err)
	}
	return atomicWriteFile(CapConfigPath(capRoot), buf.Bytes(), 0o644)
}

// LoadCapsRegistry loads ~/.config/madcap/caps.toml. Returns an empty registry if missing.
func LoadCapsRegistry() (CapsRegistry, error) {
	path, err := CapsRegistryPath()
	if err != nil {
		return CapsRegistry{}, err
	}
	var reg CapsRegistry
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return reg, nil
	}
	if _, err := toml.DecodeFile(path, &reg); err != nil {
		return CapsRegistry{}, fmt.Errorf("load caps registry %s: %w", path, err)
	}
	for i := range reg.Caps {
		reg.Caps[i].Path = filepath.Clean(reg.Caps[i].Path)
	}
	return reg, nil
}

// SaveCapsRegistry persists ~/.config/madcap/caps.toml atomically.
func SaveCapsRegistry(reg CapsRegistry) error {
	if _, err := EnsureGlobalConfigDir(); err != nil {
		return err
	}
	path, err := CapsRegistryPath()
	if err != nil {
		return err
	}
	sort.Slice(reg.Caps, func(i, j int) bool {
		return reg.Caps[i].Path < reg.Caps[j].Path
	})
	var buf bytes.Buffer
	if err := toml.NewEncoder(&buf).Encode(reg); err != nil {
		return fmt.Errorf("encode caps registry: %w", err)
	}
	return atomicWriteFile(path, buf.Bytes(), 0o600)
}

// RegisterCap inserts or updates a Cap entry in ~/.config/madcap/caps.toml.
func RegisterCap(entry CapEntry) error {
	absPath, err := filepath.Abs(entry.Path)
	if err != nil {
		return fmt.Errorf("resolve cap path: %w", err)
	}
	entry.Path = filepath.Clean(absPath)

	reg, err := LoadCapsRegistry()
	if err != nil {
		return err
	}
	updated := false
	for i, existing := range reg.Caps {
		if filepath.Clean(existing.Path) == entry.Path {
			reg.Caps[i] = entry
			updated = true
			break
		}
		if existing.ID == entry.ID && filepath.Clean(existing.Path) != entry.Path {
			return fmt.Errorf("cap id %q is already registered at %s", entry.ID, existing.Path)
		}
	}
	if !updated {
		reg.Caps = append(reg.Caps, entry)
	}
	return SaveCapsRegistry(reg)
}

// FindCapByID looks up a registered Cap by its ID in the provided registry slice.
func FindCapByID(capID string, caps []CapEntry) (CapEntry, bool) {
	for _, entry := range caps {
		if entry.ID == capID {
			return entry, true
		}
	}
	return CapEntry{}, false
}

// UnregisterCap removes the Cap with the given ID from ~/.config/madcap/caps.toml atomically.
func UnregisterCap(capID string) (CapEntry, error) {
	reg, err := LoadCapsRegistry()
	if err != nil {
		return CapEntry{}, err
	}

	idx := -1
	for i, existing := range reg.Caps {
		if existing.ID == capID {
			idx = i
			break
		}
	}
	if idx < 0 {
		return CapEntry{}, fmt.Errorf("%w: %q", ErrCapNotFound, capID)
	}

	removed := reg.Caps[idx]
	reg.Caps = append(reg.Caps[:idx], reg.Caps[idx+1:]...)
	if err := SaveCapsRegistry(reg); err != nil {
		return CapEntry{}, err
	}
	return removed, nil
}

// ResolveCap finds the closest (deepest nested) Cap that contains targetPath.
// It returns the winning CapEntry and the slash-normalized relative path inside that Cap.
func ResolveCap(targetPath string, caps []CapEntry) (*CapEntry, string, error) {
	absTarget, err := filepath.Abs(targetPath)
	if err != nil {
		return nil, "", fmt.Errorf("resolve path %q: %w", targetPath, err)
	}
	absTarget = filepath.Clean(absTarget)

	var best *CapEntry
	var bestRel string
	bestDepth := -1

	for i := range caps {
		capPath, err := filepath.Abs(caps[i].Path)
		if err != nil {
			continue
		}
		capPath = filepath.Clean(capPath)

		rel, err := filepath.Rel(capPath, absTarget)
		if err != nil {
			continue
		}
		if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			continue
		}
		// Deeper path has more characters (and more separators). Comparing length of cleaned
		// absolute path uniquely orders ancestors along the same directory chain.
		if len(capPath) > bestDepth {
			c := caps[i]
			c.Path = capPath
			best = &c
			bestRel = filepath.ToSlash(rel)
			bestDepth = len(capPath)
		}
	}

	if best == nil {
		return nil, "", fmt.Errorf("%w: %s", ErrOutsideCap, absTarget)
	}
	return best, bestRel, nil
}

// FindNearestCapDir walks upward from startPath looking for a .mc/config.toml directory.
func FindNearestCapDir(startPath string) (string, error) {
	abs, err := filepath.Abs(startPath)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(abs)
	if err == nil && !info.IsDir() {
		abs = filepath.Dir(abs)
	}
	curr := filepath.Clean(abs)
	for {
		if _, err := os.Stat(CapConfigPath(curr)); err == nil {
			return curr, nil
		}
		parent := filepath.Dir(curr)
		if parent == curr {
			return "", fmt.Errorf("%w: %s", ErrOutsideCap, startPath)
		}
		curr = parent
	}
}

// MatchesGhostPattern checks if relPath matches any of the configured ghost_patterns.
func MatchesGhostPattern(relPath string, patterns []string) bool {
	rel := filepath.ToSlash(relPath)
	base := filepath.Base(rel)
	for _, pat := range patterns {
		pat = strings.TrimSpace(pat)
		if pat == "" {
			continue
		}
		if ok, _ := filepath.Match(pat, base); ok {
			return true
		}
		if ok, _ := filepath.Match(pat, rel); ok {
			return true
		}
	}
	return false
}

func atomicWriteFile(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".mc.tmp.*")
	if err != nil {
		return fmt.Errorf("create temp file in %s: %w", dir, err)
	}
	tmpPath := tmp.Name()
	cleanup := func() {
		_ = os.Remove(tmpPath)
	}

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		cleanup()
		return err
	}
	return nil
}
