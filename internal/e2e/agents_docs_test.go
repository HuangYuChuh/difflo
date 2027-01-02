package e2e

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
	"testing"
)

const maxAgentsMDBytes = 3500

const expectedAgentsHeader = "# Difflo Repository Rules"

const expectedMissionSection = `## Mission
Difflo is a single-binary Go gateway for AI image, video and audio creation models. It pools official subscription channels (Remote MCP / official CLI) and pay-as-you-go APIs behind a unified asynchronous REST and MCP interface.`

var expectedNonNegotiableConstraints = []string{
	"## Non-Negotiable Constraints",
	"1. **No web reverse engineering**: Never add browser automation, cookie scrapers, or unofficial web private-API hacks to core adapters. All subscription adapters must use official Remote MCP endpoints or official CLI binaries with per-account isolated home/config directories.",
	"2. **No double deduction**: Once an adapter transitions a job from `prepare` to `committed` with an upstream job ID, the gateway must never blindly resubmit to another account on network timeout; it must poll or reconcile on the original account.",
	"3. **Secret hygiene**: Encrypt all stored tokens and credentials at rest. Never log raw OAuth tokens, refresh tokens, cookies, or API keys in stdout, logs, error messages, or API responses.",
	"4. **Fail loudly**: Do not swallow errors or return fabricated placeholder media. Surface structured domain errors at system boundaries.",
	"5. **Pure routing core**: Keep `internal/router` deterministic and free of network/database I/O so every routing policy is exhaustively covered by fast unit tests.",
}

const expectedVerificationSection = "## Local Verification\n```sh\ngo test -v ./...\ngo build ./cmd/difflo\n```"

var requiredAgentsDocPointers = []string{
	"docs/architecture.md",
	"docs/handoff.md",
	"docs/kling-adapter.md",
	"docs/flow-adapter.md",
	"docs/flow-image-benchmark.md",
}

var requiredKlingDocInvariants = []string{
	"/mcp/plugin",
	"klingai.com",
	"kling.ai",
	"generation.read",
	"generation.create",
	"draft_to_final_video",
	"NewSafeMediaHTTPClient",
	"SubmitJournal",
	"TASK.PointNotEnough",
	"-32602",
	"kling_accounts.enc",
	"KlingToolsService",
	"/console/api/request-logs",
	"docs/fixtures/kling/README.md",
}

var requiredFlowDocInvariants = []string{
	"web_session",
	"flow_accounts.enc",
	"nzlxg",
	"ErrCandidateIneligible",
	"RotateCookies",
	"PUBLIC_ERROR_USER_REQUESTS_THROTTLED",
	"captcha_pool",
	"yescaptcha",
	"capsolver",
	"captcha.run",
	"2captcha",
	"flow_ref_media_cache",
	"flow_submit_journal",
	"/console/api/flow/captcha-status",
	"docs/flow-image-benchmark.md",
	"docs/fixtures/flow/README.md",
}

var prohibitedTerms = []string{
	"\u53cd\u4ee3",
	"\u7f51\u9875\u9006\u5411",
	"\u9006\u5411",
	"\u722c\u866b",
	"\u767d\u5ad6",
}

var docsPathPattern = regexp.MustCompile(`(?:^|[^A-Za-z0-9_/.-])(docs/[A-Za-z0-9_.*?-][A-Za-z0-9_./*?-]*)`)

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

func TestAgentsDocsRepositoryIntegrity(t *testing.T) {
	repoRoot := findRepoRootFromGoMod(t)
	if err := validateRepositoryDocs(repoRoot); err != nil {
		t.Fatalf("repository docs validation failed: %v", err)
	}

	selfPath := filepath.Join(repoRoot, "internal", "e2e", "agents_docs_test.go")
	rawSelf, err := os.ReadFile(selfPath)
	if err != nil {
		t.Fatalf("read %s: %v", selfPath, err)
	}
	lineCount := bytes.Count(rawSelf, []byte{'\n'}) + 1
	if len(rawSelf) > 0 && rawSelf[len(rawSelf)-1] == '\n' {
		lineCount--
	}
	if lineCount > 800 {
		t.Fatalf("agents_docs_test.go exceeds 800-line ceiling: got %d lines", lineCount)
	}
}

func TestAgentsDocsRejectsInvalidFixtures(t *testing.T) {
	t.Run("oversized raw AGENTS.md", func(t *testing.T) {
		root := writeValidSyntheticDocsRepo(t)
		agentsPath := filepath.Join(root, "AGENTS.md")
		base, err := os.ReadFile(agentsPath)
		if err != nil {
			t.Fatalf("read synthetic AGENTS.md: %v", err)
		}
		padded := append(base, bytes.Repeat([]byte("a"), maxAgentsMDBytes)...)
		if err := os.WriteFile(agentsPath, padded[:maxAgentsMDBytes], 0o644); err != nil {
			t.Fatalf("write oversized AGENTS.md: %v", err)
		}
		if err := validateRepositoryDocs(root); err == nil {
			t.Fatal("expected error when AGENTS.md is >= 3500 bytes")
		}
	})

	t.Run("oversized CRLF-expanded AGENTS.md", func(t *testing.T) {
		root := writeValidSyntheticDocsRepo(t)
		agentsPath := filepath.Join(root, "AGENTS.md")
		base, err := os.ReadFile(agentsPath)
		if err != nil {
			t.Fatalf("read synthetic AGENTS.md: %v", err)
		}
		extraLines := bytes.Repeat([]byte("\n"), 300)
		withLines := append(base, extraLines...)
		padLen := maxAgentsMDBytes - 50 - len(withLines)
		if padLen > 0 {
			withLines = append(withLines, bytes.Repeat([]byte("x"), padLen)...)
		}
		if len(withLines) >= maxAgentsMDBytes {
			t.Fatalf("expected LF fixture < %d bytes, got %d", maxAgentsMDBytes, len(withLines))
		}
		if err := os.WriteFile(agentsPath, withLines, 0o644); err != nil {
			t.Fatalf("write CRLF-overflow AGENTS.md: %v", err)
		}
		if err := validateRepositoryDocs(root); err == nil {
			t.Fatal("expected error when CRLF-expanded AGENTS.md is >= 3500 bytes")
		}
	})

	t.Run("missing non-negotiable constraint", func(t *testing.T) {
		root := writeValidSyntheticDocsRepo(t)
		agentsPath := filepath.Join(root, "AGENTS.md")
		raw, err := os.ReadFile(agentsPath)
		if err != nil {
			t.Fatalf("read synthetic AGENTS.md: %v", err)
		}
		mutated := strings.Replace(string(raw), expectedNonNegotiableConstraints[3], "3. **Secret hygiene**: shortened.", 1)
		if err := os.WriteFile(agentsPath, []byte(mutated), 0o644); err != nil {
			t.Fatalf("write mutated AGENTS.md: %v", err)
		}
		if err := validateRepositoryDocs(root); err == nil {
			t.Fatal("expected error when a Non-Negotiable Constraint is altered or missing")
		}
	})

	t.Run("missing required section", func(t *testing.T) {
		root := writeValidSyntheticDocsRepo(t)
		agentsPath := filepath.Join(root, "AGENTS.md")
		raw, err := os.ReadFile(agentsPath)
		if err != nil {
			t.Fatalf("read synthetic AGENTS.md: %v", err)
		}
		mutated := strings.Replace(string(raw), expectedVerificationSection, "## Local Verification\nremoved\n", 1)
		if err := os.WriteFile(agentsPath, []byte(mutated), 0o644); err != nil {
			t.Fatalf("write mutated AGENTS.md: %v", err)
		}
		if err := validateRepositoryDocs(root); err == nil {
			t.Fatal("expected error when Local Verification command block is altered or missing")
		}
	})

	invalidRefs := []struct {
		name  string
		ref   string
		setup func(t *testing.T, root string)
	}{
		{
			name: "missing docs file",
			ref:  "docs/missing.md",
		},
		{
			name: "empty docs file",
			ref:  "docs/empty.md",
			setup: func(t *testing.T, root string) {
				if err := os.WriteFile(filepath.Join(root, "docs", "empty.md"), nil, 0o644); err != nil {
					t.Fatalf("create empty doc: %v", err)
				}
			},
		},
		{
			name: "directory docs reference",
			ref:  "docs/fixtures/",
			setup: func(t *testing.T, root string) {
				if err := os.MkdirAll(filepath.Join(root, "docs", "fixtures"), 0o755); err != nil {
					t.Fatalf("create fixtures dir: %v", err)
				}
			},
		},
		{
			name: "wildcard docs reference",
			ref:  "docs/*.md",
		},
		{
			name: "placeholder docs reference",
			ref:  "docs/...",
		},
	}

	for _, tc := range invalidRefs {
		t.Run(tc.name, func(t *testing.T) {
			root := writeValidSyntheticDocsRepo(t)
			if tc.setup != nil {
				tc.setup(t, root)
			}
			agentsPath := filepath.Join(root, "AGENTS.md")
			raw, err := os.ReadFile(agentsPath)
			if err != nil {
				t.Fatalf("read synthetic AGENTS.md: %v", err)
			}
			appended := string(raw) + "\n- Extra pointer: `" + tc.ref + "`.\n"
			if err := os.WriteFile(agentsPath, []byte(appended), 0o644); err != nil {
				t.Fatalf("append invalid pointer %q: %v", tc.ref, err)
			}
			if err := validateRepositoryDocs(root); err == nil {
				t.Fatalf("expected error for invalid docs reference %q", tc.ref)
			}
		})
	}

	t.Run("ignores non-root subpaths containing docs segment", func(t *testing.T) {
		refs := extractDocsReferences("See `internal/docs/local.md`, `mydocs/other.md`, and `docs/architecture.md`.")
		if len(refs) != 1 || refs[0] != "docs/architecture.md" {
			t.Fatalf("expected only root docs/architecture.md, got %v", refs)
		}
	})

	t.Run("prohibited term in docs markdown", func(t *testing.T) {
		root := writeValidSyntheticDocsRepo(t)
		badDoc := filepath.Join(root, "docs", "notes.md")
		if err := os.WriteFile(badDoc, []byte("# Notes\nAvoid "+prohibitedTerms[0]+" logic.\n"), 0o644); err != nil {
			t.Fatalf("write bad markdown: %v", err)
		}
		if err := validateRepositoryDocs(root); err == nil {
			t.Fatal("expected error when a docs markdown file contains a prohibited term")
		}
	})

	t.Run("prohibited term in go source", func(t *testing.T) {
		root := writeValidSyntheticDocsRepo(t)
		badGo := filepath.Join(root, "internal", "sample.go")
		if err := os.MkdirAll(filepath.Dir(badGo), 0o755); err != nil {
			t.Fatalf("mkdir internal: %v", err)
		}
		if err := os.WriteFile(badGo, []byte("package sample\nvar label = \""+prohibitedTerms[3]+"\"\n"), 0o644); err != nil {
			t.Fatalf("write bad go file: %v", err)
		}
		if err := validateRepositoryDocs(root); err == nil {
			t.Fatal("expected error when a Go file contains a prohibited term")
		}
	})

	t.Run("skips ignored local dirs but fails in internal and docs", func(t *testing.T) {
		cjkTerm := string([]rune{0x53cd, 0x4ee3})

		root := writeValidSyntheticDocsRepo(t)
		for _, rel := range []string{
			filepath.Join("bin", "artifact.go"),
			filepath.Join(".playwright-mcp", "trace.go"),
			filepath.Join(".gemini-relay", "relay.go"),
		} {
			full := filepath.Join(root, rel)
			if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
				t.Fatalf("mkdir %s: %v", rel, err)
			}
			if err := os.WriteFile(full, []byte("package ignored\n// "+cjkTerm+"\n"), 0o644); err != nil {
				t.Fatalf("write %s: %v", rel, err)
			}
		}
		if err := validateRepositoryDocs(root); err != nil {
			t.Fatalf("expected ignored local dirs to be skipped, got: %v", err)
		}

		badInternal := filepath.Join(root, "internal", "leak.go")
		if err := os.MkdirAll(filepath.Dir(badInternal), 0o755); err != nil {
			t.Fatalf("mkdir internal: %v", err)
		}
		if err := os.WriteFile(badInternal, []byte("package leak\n// "+cjkTerm+"\n"), 0o644); err != nil {
			t.Fatalf("write internal leak: %v", err)
		}
		if err := validateRepositoryDocs(root); err == nil {
			t.Fatal("expected prohibited term inside internal/ to fail loudly")
		}
	})
}

func findRepoRootFromGoMod(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	for {
		if info, statErr := os.Stat(filepath.Join(dir, "go.mod")); statErr == nil && info.Mode().IsRegular() {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("could not locate go.mod above working directory")
		}
		dir = parent
	}
}

func validateRepositoryDocs(repoRoot string) error {
	agentsPath := filepath.Join(repoRoot, "AGENTS.md")
	agentsInfo, err := os.Stat(agentsPath)
	if err != nil {
		return fmt.Errorf("stat AGENTS.md: %w", err)
	}
	if !agentsInfo.Mode().IsRegular() || agentsInfo.Size() == 0 {
		return errors.New("AGENTS.md must be a non-empty regular file")
	}

	rawAgents, err := os.ReadFile(agentsPath)
	if err != nil {
		return fmt.Errorf("read AGENTS.md: %w", err)
	}
	if len(rawAgents) >= maxAgentsMDBytes {
		return fmt.Errorf("AGENTS.md byte size %d must be < %d", len(rawAgents), maxAgentsMDBytes)
	}

	lfAgents := bytes.ReplaceAll(rawAgents, []byte("\r\n"), []byte("\n"))
	crlfAgents := bytes.ReplaceAll(lfAgents, []byte("\n"), []byte("\r\n"))
	if len(crlfAgents) >= maxAgentsMDBytes {
		return fmt.Errorf("AGENTS.md CRLF-expanded byte size %d must be < %d", len(crlfAgents), maxAgentsMDBytes)
	}

	agentsText := string(lfAgents)
	if !strings.Contains(agentsText, expectedAgentsHeader+"\n") {
		return errors.New("AGENTS.md missing verbatim # Difflo Repository Rules heading")
	}
	if !strings.Contains(agentsText, expectedMissionSection+"\n") {
		return errors.New("AGENTS.md missing verbatim ## Mission section")
	}
	expectedConstraintsBlock := strings.Join(expectedNonNegotiableConstraints, "\n")
	if !strings.Contains(agentsText, expectedConstraintsBlock+"\n") {
		return errors.New("AGENTS.md missing verbatim ## Non-Negotiable Constraints section")
	}
	if !strings.Contains(agentsText, "## Directory Layout\n") {
		return errors.New("AGENTS.md missing ## Directory Layout section")
	}
	if !strings.Contains(agentsText, expectedVerificationSection) {
		return errors.New("AGENTS.md missing verbatim ## Local Verification section")
	}

	refs := extractDocsReferences(agentsText)
	for _, reqRef := range requiredAgentsDocPointers {
		if !slices.Contains(refs, reqRef) {
			return fmt.Errorf("AGENTS.md must reference %q (found %v)", reqRef, refs)
		}
	}

	docsRoot := filepath.Join(repoRoot, "docs")
	for _, ref := range refs {
		if strings.ContainsAny(ref, "*?") || strings.HasSuffix(ref, "/") || strings.Contains(ref, "..") {
			return fmt.Errorf("AGENTS.md contains non-file docs reference %q", ref)
		}
		target := filepath.Join(repoRoot, filepath.FromSlash(ref))
		rel, relErr := filepath.Rel(docsRoot, target)
		if relErr != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return fmt.Errorf("AGENTS.md reference %q resolves outside docs/", ref)
		}
		info, statErr := os.Stat(target)
		if statErr != nil {
			return fmt.Errorf("AGENTS.md reference %q does not exist: %w", ref, statErr)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("AGENTS.md reference %q is not a regular file", ref)
		}
		if info.Size() == 0 {
			return fmt.Errorf("AGENTS.md reference %q is empty", ref)
		}
	}

	if err := verifyDocInvariants(filepath.Join(docsRoot, "kling-adapter.md"), requiredKlingDocInvariants); err != nil {
		return err
	}
	if err := verifyDocInvariants(filepath.Join(docsRoot, "flow-adapter.md"), requiredFlowDocInvariants); err != nil {
		return err
	}

	if err := scanFileForProhibitedTerms(repoRoot, agentsPath); err != nil {
		return err
	}
	if err := filepath.WalkDir(repoRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if _, skip := skippedDirNames[d.Name()]; skip {
				return filepath.SkipDir
			}
			return nil
		}
		ext := strings.ToLower(filepath.Ext(d.Name()))
		relToDocs, relErr := filepath.Rel(docsRoot, path)
		inDocs := relErr == nil && relToDocs != ".." && !strings.HasPrefix(relToDocs, ".."+string(filepath.Separator))
		if ext == ".go" || (inDocs && ext == ".md") {
			return scanFileForProhibitedTerms(repoRoot, path)
		}
		return nil
	}); err != nil {
		return err
	}

	return nil
}

func extractDocsReferences(markdown string) []string {
	matches := docsPathPattern.FindAllStringSubmatch(markdown, -1)
	out := make([]string, 0, len(matches))
	for _, sub := range matches {
		if len(sub) < 2 {
			continue
		}
		cleaned := sub[1]
		if strings.HasSuffix(cleaned, ".") && !strings.HasSuffix(cleaned, "..") {
			cleaned = strings.TrimSuffix(cleaned, ".")
		}
		if !slices.Contains(out, cleaned) {
			out = append(out, cleaned)
		}
	}
	return out
}

func verifyDocInvariants(path string, requiredTokens []string) error {
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("stat %s: %w", filepath.Base(path), err)
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return fmt.Errorf("%s must be a non-empty regular file", filepath.Base(path))
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read %s: %w", filepath.Base(path), err)
	}
	text := string(raw)
	for _, token := range requiredTokens {
		if !strings.Contains(text, token) {
			return fmt.Errorf("%s missing required operational invariant %q", filepath.Base(path), token)
		}
	}
	return nil
}

func scanFileForProhibitedTerms(repoRoot, path string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	text := string(raw)
	rel, relErr := filepath.Rel(repoRoot, path)
	if relErr != nil {
		rel = path
	}
	for _, term := range prohibitedTerms {
		if strings.Contains(text, term) {
			return fmt.Errorf("%s contains prohibited term %q", filepath.ToSlash(rel), term)
		}
	}
	return nil
}

func writeValidSyntheticDocsRepo(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "go.mod"), []byte("module example.com/difflo\n\ngo 1.26.3\n"), 0o644); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}
	docsDir := filepath.Join(root, "docs")
	if err := os.MkdirAll(docsDir, 0o755); err != nil {
		t.Fatalf("mkdir docs: %v", err)
	}

	docContents := map[string]string{
		"docs/architecture.md":         "# Architecture\n",
		"docs/handoff.md":              "# Handoff\n",
		"docs/flow-image-benchmark.md": "# Flow Benchmark\n",
		"docs/kling-adapter.md":        "# Kling Adapter\n" + strings.Join(requiredKlingDocInvariants, "\n") + "\n",
		"docs/flow-adapter.md":         "# Flow Adapter\n" + strings.Join(requiredFlowDocInvariants, "\n") + "\n",
	}
	for rel, content := range docContents {
		full := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}

	var b strings.Builder
	b.WriteString(expectedAgentsHeader + "\n\n")
	b.WriteString(expectedMissionSection + "\n\n")
	b.WriteString(strings.Join(expectedNonNegotiableConstraints, "\n") + "\n\n")
	b.WriteString("## Directory Layout\n")
	for _, ref := range requiredAgentsDocPointers {
		b.WriteString("- `" + ref + "`\n")
	}
	b.WriteString("\n" + expectedVerificationSection + "\n")

	if err := os.WriteFile(filepath.Join(root, "AGENTS.md"), []byte(b.String()), 0o644); err != nil {
		t.Fatalf("write synthetic AGENTS.md: %v", err)
	}
	if err := validateRepositoryDocs(root); err != nil {
		t.Fatalf("baseline synthetic repo failed validation: %v", err)
	}
	return root
}
