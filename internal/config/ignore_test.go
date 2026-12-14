package config

import (
	"strings"
	"testing"
)

func TestIgnoreParser(t *testing.T) {
	raw := `
# Comentário
.local/
.cache/
.git/
node_modules/
*.log
!important.log
/root-only.txt
docs/**/*.tmp
build/
`
	m, err := ParseIgnore(strings.NewReader(raw))
	if err != nil {
		t.Fatalf("ParseIgnore failed: %v", err)
	}

	cases := []struct {
		path  string
		isDir bool
		want  bool
	}{
		// Always ignore .mc/ metadata
		{".mc", true, true},
		{".mc/state.db", false, true},
		{".mc/config.toml", false, true},

		// Directory-only rules and descendants
		{".local", true, true},
		{".local/share/app.db", false, true},
		{".cache", true, true},
		{"proj/.git", true, true},
		{"proj/.git/HEAD", false, true},
		{"web/node_modules", true, true},
		{"web/node_modules/pkg/index.js", false, true},
		{"build", false, false}, // dirOnly rule should not match regular file named "build"
		{"build", true, true},

		// Wildcards & negation
		{"debug.log", false, true},
		{"sub/error.log", false, true},
		{"important.log", false, false},
		{"sub/important.log", false, false},

		// Anchored to Cap root
		{"root-only.txt", false, true},
		{"nested/root-only.txt", false, false},

		// Double-star glob
		{"docs/draft.tmp", false, true},
		{"docs/a/b/draft.tmp", false, true},
		{"docs/a/b/readme.md", false, false},

		// Normal tracked files
		{"notes.md", false, false},
		{"src/main.go", false, false},
	}

	for _, tc := range cases {
		got := m.Match(tc.path, tc.isDir)
		if got != tc.want {
			t.Errorf("Match(%q, isDir=%v) = %v; want %v", tc.path, tc.isDir, got, tc.want)
		}
	}
}
