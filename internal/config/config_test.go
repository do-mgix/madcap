package config

import (
	"errors"
	"path/filepath"
	"testing"
)

func TestResolveCapNestedPrecedence(t *testing.T) {
	caps := []CapEntry{
		{ID: "home", Path: "/home/alice", Profile: "user"},
		{ID: "app", Path: "/home/alice/Projetos/app", Profile: "dev"},
		{ID: "app-sub", Path: "/home/alice/Projetos/app/services/api", Profile: "custom"},
	}

	tests := []struct {
		target     string
		wantCapID  string
		wantRel    string
		wantErr    bool
	}{
		{
			target:    "/home/alice/Documentos/nota.txt",
			wantCapID: "home",
			wantRel:   "Documentos/nota.txt",
		},
		{
			target:    "/home/alice/Projetos/app/main.go",
			wantCapID: "app",
			wantRel:   "main.go",
		},
		{
			target:    "/home/alice/Projetos/app/services/api/handler.go",
			wantCapID: "app-sub",
			wantRel:   "handler.go",
		},
		{
			// Directory name prefix collision: "app2" must NOT match "app".
			target:    "/home/alice/Projetos/app2/readme.md",
			wantCapID: "home",
			wantRel:   "Projetos/app2/readme.md",
		},
		{
			target:    "/home/alice/Projetos/app",
			wantCapID: "app",
			wantRel:   ".",
		},
		{
			target:  "/tmp/other/file.txt",
			wantErr: true,
		},
	}

	for _, tc := range tests {
		capEntry, rel, err := ResolveCap(tc.target, caps)
		if tc.wantErr {
			if !errors.Is(err, ErrOutsideCap) {
				t.Errorf("ResolveCap(%q) error = %v; want ErrOutsideCap", tc.target, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("ResolveCap(%q) unexpected error: %v", tc.target, err)
		}
		if capEntry.ID != tc.wantCapID {
			t.Errorf("ResolveCap(%q) cap = %q; want %q", tc.target, capEntry.ID, tc.wantCapID)
		}
		if rel != tc.wantRel {
			t.Errorf("ResolveCap(%q) rel = %q; want %q", tc.target, rel, tc.wantRel)
		}
	}
}

func TestSaveAndLoadCapsRegistry(t *testing.T) {
	cfgDir := t.TempDir()
	t.Setenv("MADCAP_CONFIG_DIR", cfgDir)

	capDir := filepath.Join(t.TempDir(), "mycap")
	if err := RegisterCap(CapEntry{ID: "ubuntu1", Path: capDir, Profile: "dev"}); err != nil {
		t.Fatalf("RegisterCap failed: %v", err)
	}

	reg, err := LoadCapsRegistry()
	if err != nil {
		t.Fatalf("LoadCapsRegistry failed: %v", err)
	}
	if len(reg.Caps) != 1 {
		t.Fatalf("expected 1 cap, got %d", len(reg.Caps))
	}
	if reg.Caps[0].ID != "ubuntu1" || reg.Caps[0].Profile != "dev" {
		t.Errorf("unexpected cap entry: %+v", reg.Caps[0])
	}

	// UnregisterCap removes the matching entry atomically and returns ErrCapNotFound if missing.
	removed, err := UnregisterCap("ubuntu1")
	if err != nil {
		t.Fatalf("UnregisterCap failed: %v", err)
	}
	if removed.ID != "ubuntu1" {
		t.Errorf("removed ID = %q; want ubuntu1", removed.ID)
	}
	reg, err = LoadCapsRegistry()
	if err != nil {
		t.Fatalf("LoadCapsRegistry after unregister failed: %v", err)
	}
	if len(reg.Caps) != 0 {
		t.Errorf("expected 0 caps after UnregisterCap, got %d", len(reg.Caps))
	}
	if _, err := UnregisterCap("ubuntu1"); !errors.Is(err, ErrCapNotFound) {
		t.Errorf("expected ErrCapNotFound for already removed cap, got %v", err)
	}
}
