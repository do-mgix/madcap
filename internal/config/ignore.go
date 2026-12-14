package config

import (
	"bufio"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

type ignoreRule struct {
	raw      string
	negated  bool
	dirOnly  bool
	anchored bool
	regex    *regexp.Regexp
}

// IgnoreMatcher evaluates .gitignore-style patterns from .mc/ignore.
type IgnoreMatcher struct {
	rules []ignoreRule
}

// LoadIgnoreFile loads .mc/ignore from a Cap root. Missing ignore file yields an empty matcher
// (which still always ignores .mc/).
func LoadIgnoreFile(capRoot string) (*IgnoreMatcher, error) {
	path := CapIgnorePath(capRoot)
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &IgnoreMatcher{}, nil
		}
		return nil, err
	}
	defer f.Close()
	return ParseIgnore(f)
}

// ParseIgnore parses gitignore-style lines from an io.Reader.
func ParseIgnore(r io.Reader) (*IgnoreMatcher, error) {
	matcher := &IgnoreMatcher{}
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		line := trimTrailingUnescapedSpaces(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		rule, ok := compileIgnoreRule(line)
		if ok {
			matcher.rules = append(matcher.rules, rule)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return matcher, nil
}

// Match returns true if relPath (relative to Cap root) should be ignored.
func (m *IgnoreMatcher) Match(relPath string, isDir bool) bool {
	norm := normalizeRelPath(relPath)
	if norm == "" || norm == "." {
		return false
	}

	// Always ignore madcap metadata directory and internal temp files.
	if norm == MetaDirName || strings.HasPrefix(norm, MetaDirName+"/") {
		return true
	}
	base := filepath.Base(norm)
	if strings.HasPrefix(base, ".mc.tmp.") {
		return true
	}

	if m == nil || len(m.rules) == 0 {
		return false
	}

	// Check parent directories first: in gitignore semantics, if an ancestor directory is ignored,
	// everything beneath it is ignored as well.
	parts := strings.Split(norm, "/")
	for i := 1; i < len(parts); i++ {
		parent := strings.Join(parts[:i], "/")
		if m.matchSingle(parent, true) {
			return true
		}
	}

	return m.matchSingle(norm, isDir)
}

func (m *IgnoreMatcher) matchSingle(norm string, isDir bool) bool {
	ignored := false
	base := norm
	if idx := strings.LastIndex(norm, "/"); idx >= 0 {
		base = norm[idx+1:]
	}

	for _, rule := range m.rules {
		if rule.dirOnly && !isDir {
			continue
		}
		var matched bool
		if rule.anchored {
			matched = rule.regex.MatchString(norm)
		} else {
			matched = rule.regex.MatchString(base) || rule.regex.MatchString(norm)
		}
		if matched {
			ignored = !rule.negated
		}
	}
	return ignored
}

func normalizeRelPath(p string) string {
	p = filepath.ToSlash(p)
	p = strings.TrimPrefix(p, "./")
	p = strings.TrimPrefix(p, "/")
	p = strings.TrimSuffix(p, "/")
	return p
}

func trimTrailingUnescapedSpaces(line string) string {
	line = strings.TrimSuffix(line, "\r")
	for len(line) > 0 && line[len(line)-1] == ' ' {
		if len(line) >= 2 && line[len(line)-2] == '\\' {
			// Keep escaped space, strip escape backslash
			line = line[:len(line)-2] + " "
			break
		}
		line = line[:len(line)-1]
	}
	return line
}

func compileIgnoreRule(line string) (ignoreRule, bool) {
	rule := ignoreRule{raw: line}
	pat := line

	if strings.HasPrefix(pat, `\!`) || strings.HasPrefix(pat, `\#`) {
		pat = pat[1:]
	} else if strings.HasPrefix(pat, "!") {
		rule.negated = true
		pat = pat[1:]
	}

	if pat == "" {
		return ignoreRule{}, false
	}

	if strings.HasSuffix(pat, "/") {
		rule.dirOnly = true
		pat = strings.TrimSuffix(pat, "/")
	}
	if pat == "" {
		return ignoreRule{}, false
	}

	if strings.HasPrefix(pat, "/") {
		rule.anchored = true
		pat = strings.TrimPrefix(pat, "/")
	} else if strings.Contains(pat, "/") {
		rule.anchored = true
	}

	re, err := globToRegex(pat)
	if err != nil {
		return ignoreRule{}, false
	}
	rule.regex = re
	return rule, true
}

// globToRegex translates a gitignore glob pattern (supporting **, *, ?, [...]) to a compiled regexp.
func globToRegex(pat string) (*regexp.Regexp, error) {
	var b strings.Builder
	b.WriteString("^")

	i := 0
	for i < len(pat) {
		c := pat[i]
		switch c {
		case '\\':
			if i+1 < len(pat) {
				b.WriteString(regexp.QuoteMeta(string(pat[i+1])))
				i += 2
			} else {
				b.WriteString(`\\`)
				i++
			}
		case '*':
			if i+1 < len(pat) && pat[i+1] == '*' {
				// Handle **/ as zero or more directories
				if i+2 < len(pat) && pat[i+2] == '/' {
					b.WriteString("(?:.*/)?")
					i += 3
				} else {
					b.WriteString(".*")
					i += 2
				}
			} else {
				b.WriteString("[^/]*")
				i++
			}
		case '?':
			b.WriteString("[^/]")
			i++
		case '[':
			end := i + 1
			if end < len(pat) && (pat[end] == '!' || pat[end] == '^') {
				end++
			}
			if end < len(pat) && pat[end] == ']' {
				end++
			}
			for end < len(pat) && pat[end] != ']' {
				end++
			}
			if end >= len(pat) {
				b.WriteString(`\[`)
				i++
			} else {
				content := pat[i+1 : end]
				if strings.HasPrefix(content, "!") {
					content = "^" + content[1:]
				}
				b.WriteString("[")
				b.WriteString(content)
				b.WriteString("]")
				i = end + 1
			}
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
			i++
		}
	}

	b.WriteString("$")
	return regexp.Compile(b.String())
}
