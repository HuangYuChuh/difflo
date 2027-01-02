package repohygiene

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

const MaxGoFileLines = 800

var skippedDirNames = map[string]struct{}{
	".git":             {},
	"bin":              {},
	"vendor":           {},
	".difflo":          {},
	"credentials":      {},
	".playwright-mcp":  {},
	"node_modules":     {},
	".idea":            {},
	".vscode":          {},
	".gemini-relay":    {},
	".gemini-devtools": {},
}

type prohibitedTerm struct {
	needle          string
	caseInsensitive bool
}

func prohibitedTerms() []prohibitedTerm {
	return []prohibitedTerm{
		{needle: string([]rune{0x53cd, 0x4ee3})},
		{needle: string([]rune{0x7f51, 0x9875, 0x9006, 0x5411})},
		{needle: string([]rune{0x9006, 0x5411, 0x63a5, 0x53e3})},
		{needle: string([]rune{0x975e, 0x5b98, 0x65b9, 0x6293, 0x53d6})},
		{needle: string([]rune{0x722c, 0x866b, 0x4ee3, 0x7406})},
		{needle: "web" + "2" + "api", caseInsensitive: true},
		{needle: "flow" + "2" + "api", caseInsensitive: true},
		{needle: "kling" + "2" + "api", caseInsensitive: true},
		{needle: "jimeng" + "-free-" + "api", caseInsensitive: true},
		{needle: "kling" + "-free-" + "api", caseInsensitive: true},
		{needle: "curl" + "_" + "cffi", caseInsensitive: true},
		{needle: "curl" + "-" + "cffi", caseInsensitive: true},
		{needle: "undetected" + "_" + "chromedriver", caseInsensitive: true},
		{needle: "undetected" + "-" + "chromedriver", caseInsensitive: true},
		{needle: "drission" + "page", caseInsensitive: true},
	}
}

var docsRefPattern = regexp.MustCompile(`(?:^|[^A-Za-z0-9_/.-])(docs/[A-Za-z0-9_.*?<>\\-][A-Za-z0-9_./*?<>#\\-]*)`)

// CountLines counts total lines accurately across LF and CRLF line endings.
func CountLines(data []byte) int {
	if len(data) == 0 {
		return 0
	}
	newlines := bytes.Count(data, []byte{'\n'})
	if data[len(data)-1] != '\n' {
		return newlines + 1
	}
	return newlines
}

// CheckRepo enforces Difflo's mechanical repository hygiene invariants on root:
//  1. Every .go file has <= 800 lines across LF and CRLF line endings.
//  2. Zero prohibited unofficial-scraping or reverse-proxy terms appear in any .go or .md file.
//  3. Every concrete docs/... relative path referenced in AGENTS.md exists and is non-empty.
func CheckRepo(root string) error {
	cleanRoot := strings.TrimSpace(root)
	if cleanRoot == "" {
		return errors.New("repohygiene: empty repository root")
	}
	info, err := os.Stat(cleanRoot)
	if err != nil {
		return fmt.Errorf("repohygiene: stat root %q: %w", cleanRoot, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("repohygiene: root %q is not a directory", cleanRoot)
	}

	terms := prohibitedTerms()
	var violations []string

	walkErr := filepath.WalkDir(cleanRoot, func(currentPath string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, relErr := filepath.Rel(cleanRoot, currentPath)
		if relErr != nil {
			return relErr
		}
		if d.IsDir() {
			if rel != "." {
				if _, skip := skippedDirNames[d.Name()]; skip {
					return filepath.SkipDir
				}
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}

		ext := strings.ToLower(filepath.Ext(d.Name()))
		if ext != ".go" && ext != ".md" {
			return nil
		}

		data, readErr := os.ReadFile(currentPath)
		if readErr != nil {
			return fmt.Errorf("read %s: %w", filepath.ToSlash(rel), readErr)
		}
		relSlash := filepath.ToSlash(rel)

		if ext == ".go" {
			if lineCount := CountLines(data); lineCount > MaxGoFileLines {
				violations = append(violations, fmt.Sprintf(
					"line-limit violation: %s has %d lines (max %d)",
					relSlash, lineCount, MaxGoFileLines,
				))
			}
		}

		violations = append(violations, scanProhibitedTerms(relSlash, data, terms)...)
		return nil
	})
	if walkErr != nil {
		return fmt.Errorf("repohygiene: walk %q: %w", cleanRoot, walkErr)
	}

	docViolations, err := checkAgentsDocPointers(cleanRoot)
	if err != nil {
		return err
	}
	violations = append(violations, docViolations...)

	if len(violations) > 0 {
		slices.Sort(violations)
		return errors.New("repohygiene check failed:\n" + strings.Join(violations, "\n"))
	}
	return nil
}

func scanProhibitedTerms(relSlash string, data []byte, terms []prohibitedTerm) []string {
	var out []string
	normalized := strings.ReplaceAll(string(data), "\r\n", "\n")
	lines := strings.Split(normalized, "\n")
	for idx, line := range lines {
		lowerLine := strings.ToLower(line)
		for _, term := range terms {
			var matched bool
			if term.caseInsensitive {
				matched = strings.Contains(lowerLine, term.needle)
			} else {
				matched = strings.Contains(line, term.needle)
			}
			if matched {
				out = append(out, fmt.Sprintf(
					"prohibited-term violation: %s:%d contains %q",
					relSlash, idx+1, term.needle,
				))
			}
		}
	}
	return out
}

func checkAgentsDocPointers(root string) ([]string, error) {
	agentsPath := filepath.Join(root, "AGENTS.md")
	data, err := os.ReadFile(agentsPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []string{"docs-pointer violation: AGENTS.md does not exist"}, nil
		}
		return nil, fmt.Errorf("repohygiene: read AGENTS.md: %w", err)
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return []string{"docs-pointer violation: AGENTS.md is empty"}, nil
	}

	refs := extractDocsReferences(string(data))
	var violations []string
	for _, ref := range refs {
		if hasTraversalSegment(ref) {
			violations = append(violations, fmt.Sprintf(
				"docs-pointer violation: AGENTS.md references invalid traversal path %q",
				ref,
			))
			continue
		}
		if strings.Contains(ref, "...") || strings.ContainsAny(ref, "*?<>") {
			violations = append(violations, fmt.Sprintf(
				"docs-pointer violation: AGENTS.md references non-concrete path %q",
				ref,
			))
			continue
		}
		if strings.HasSuffix(ref, "/") {
			violations = append(violations, fmt.Sprintf(
				"docs-pointer violation: AGENTS.md references directory %q instead of a regular file",
				ref,
			))
			continue
		}

		target := filepath.Join(root, filepath.FromSlash(ref))
		st, statErr := os.Stat(target)
		if statErr != nil {
			violations = append(violations, fmt.Sprintf(
				"docs-pointer violation: AGENTS.md references missing path %q",
				ref,
			))
			continue
		}
		if !st.Mode().IsRegular() {
			violations = append(violations, fmt.Sprintf(
				"docs-pointer violation: AGENTS.md references non-regular file %q",
				ref,
			))
			continue
		}
		if st.Size() == 0 {
			violations = append(violations, fmt.Sprintf(
				"docs-pointer violation: AGENTS.md references empty file %q (0 bytes)",
				ref,
			))
		}
	}
	return violations, nil
}

func extractDocsReferences(markdown string) []string {
	matches := docsRefPattern.FindAllStringSubmatch(markdown, -1)
	seen := make(map[string]struct{}, len(matches))
	out := make([]string, 0, len(matches))
	for _, m := range matches {
		if len(m) < 2 {
			continue
		}
		raw := m[1]
		if hashIdx := strings.IndexByte(raw, '#'); hashIdx >= 0 {
			raw = raw[:hashIdx]
		}
		for {
			prev := raw
			raw = strings.TrimRight(raw, ",;:!?)']\"*_`")
			if !strings.Contains(raw, "<") {
				raw = strings.TrimRight(raw, ">")
			}
			if strings.HasSuffix(raw, ".") && !strings.HasSuffix(raw, "..") {
				raw = strings.TrimSuffix(raw, ".")
			}
			if raw == prev {
				break
			}
		}
		raw = strings.ReplaceAll(raw, "\\", "/")
		if raw == "" || !strings.HasPrefix(raw, "docs/") || raw == "docs/" {
			continue
		}
		if _, ok := seen[raw]; ok {
			continue
		}
		seen[raw] = struct{}{}
		out = append(out, raw)
	}
	return out
}

func hasTraversalSegment(ref string) bool {
	normalized := strings.ReplaceAll(ref, "\\", "/")
	return slices.Contains(strings.Split(normalized, "/"), "..")
}
