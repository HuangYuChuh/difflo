package repohygiene

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func extPath(stem, ext string) string {
	return stem + "." + ext
}

func findDiffloRepoRoot(t *testing.T) string {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime caller failed")
	}
	dir := filepath.Dir(thisFile)
	for range 8 {
		_, errMod := os.Stat(filepath.Join(dir, extPath("go", "mod")))
		_, errAgents := os.Stat(filepath.Join(dir, extPath("AGENTS", "md")))
		if errMod == nil && errAgents == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	t.Fatal("failed to locate repository root")
	return ""
}

func writeSyntheticFile(t *testing.T, root, relSlash, content string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(relSlash))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", relSlash, err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", relSlash, err)
	}
}

func seedValidSyntheticRepo(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	archDoc := extPath("docs/architecture", "md")
	specDoc := extPath("docs/sub/spec", "md")
	agentsFile := extPath("AGENTS", "md")
	writeSyntheticFile(t, root, agentsFile, strings.Join([]string{
		"# Synthetic Repository Rules",
		"",
		"1. **No web reverse engineering**: Never add browser automation or cookie scrapers.",
		"- Architecture: `" + archDoc + "` and [Sub Spec](" + specDoc + "#routing).",
		"- Root docs directory: `docs/`.",
		"",
	}, "\n"))
	writeSyntheticFile(t, root, archDoc, "# Architecture\nValid content.\n")
	writeSyntheticFile(t, root, specDoc, "# Routing Spec\nValid content.\n")
	writeSyntheticFile(t, root, extPath("docs/fixtures/sample", "json"), "{\"ok\":true}\n")
	writeSyntheticFile(t, root, extPath("internal/clean/ok", "go"), "package clean\n\nconst Name = \"playwright_cookies_object\"\n")
	return root
}

func makeExactLinesGoSource(lines int, eol string, trailingNewline bool) string {
	if lines <= 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("package sample" + eol)
	for i := 2; i <= lines; i++ {
		b.WriteString("// line")
		if i < lines || trailingNewline {
			b.WriteString(eol)
		}
	}
	return b.String()
}

func TestRepoHygiene_CurrentRepository(t *testing.T) {
	root := findDiffloRepoRoot(t)
	if err := CheckRepo(root); err != nil {
		t.Fatalf("Difflo repository failed repohygiene check:\n%v", err)
	}
}

func TestRepoHygiene_ValidSyntheticRepo_Exact800LinesLFAndCRLF(t *testing.T) {
	t.Parallel()
	root := seedValidSyntheticRepo(t)

	writeSyntheticFile(t, root, extPath("internal/lf800/exact", "go"), makeExactLinesGoSource(800, "\n", true))
	writeSyntheticFile(t, root, extPath("internal/crlf800/exact_crlf", "go"), makeExactLinesGoSource(800, "\r\n", true))
	writeSyntheticFile(t, root, extPath("internal/noeol800/exact_noeol", "go"), makeExactLinesGoSource(800, "\n", false))

	writeSyntheticFile(t, root, extPath("vendor/ext/huge", "go"), makeExactLinesGoSource(950, "\n", true))
	writeSyntheticFile(t, root, extPath(".git/hooks/sample", "go"), makeExactLinesGoSource(950, "\n", true))

	if err := CheckRepo(root); err != nil {
		t.Fatalf("expected valid synthetic repository with 800-line LF/CRLF Go files to pass, got:\n%v", err)
	}
}

func TestRepoHygiene_FailsOn801LineGoFile(t *testing.T) {
	t.Parallel()

	targetRel := extPath("internal/overlimit/too_long", "go")
	for _, tc := range []struct {
		name            string
		eol             string
		trailingNewline bool
	}{
		{name: "lf_801_lines", eol: "\n", trailingNewline: true},
		{name: "crlf_801_lines", eol: "\r\n", trailingNewline: true},
		{name: "no_trailing_eol_801_lines", eol: "\n", trailingNewline: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := seedValidSyntheticRepo(t)
			writeSyntheticFile(t, root, targetRel, makeExactLinesGoSource(801, tc.eol, tc.trailingNewline))

			err := CheckRepo(root)
			if err == nil {
				t.Fatalf("%s: expected CheckRepo to fail on 801-line Go file", tc.name)
			}
			msg := err.Error()
			if !strings.Contains(msg, targetRel) || !strings.Contains(msg, "801 lines") {
				t.Fatalf("%s: unexpected error message:\n%s", tc.name, msg)
			}
		})
	}
}

func TestRepoHygiene_FailsOnProhibitedTermsInGoAndMarkdown(t *testing.T) {
	t.Parallel()

	cjkReverseProxy := string([]rune{0x53cd, 0x4ee3})
	cjkWebReverse := string([]rune{0x7f51, 0x9875, 0x9006, 0x5411})
	asciiFlow := "FLOW" + "2" + "API"
	asciiCurl := "curl" + "_" + "cffi"
	asciiDriver := "Undetected" + "-" + "Chromedriver"

	t.Run("go_file_cjk_prohibited_term", func(t *testing.T) {
		t.Parallel()
		root := seedValidSyntheticRepo(t)
		badGo := extPath("internal/bad/bad", "go")
		writeSyntheticFile(t, root, badGo, "package bad\n// "+cjkReverseProxy+"\n")

		err := CheckRepo(root)
		if err == nil || !strings.Contains(err.Error(), badGo+":2") {
			t.Fatalf("expected prohibited-term failure on %s:2, got: %v", badGo, err)
		}
	})

	t.Run("go_file_ascii_case_insensitive_prohibited_term", func(t *testing.T) {
		t.Parallel()
		root := seedValidSyntheticRepo(t)
		asciiGo := extPath("internal/bad/ascii", "go")
		writeSyntheticFile(t, root, asciiGo, "package bad\nconst upstream = \""+asciiFlow+"\"\n")

		err := CheckRepo(root)
		if err == nil || !strings.Contains(err.Error(), asciiGo+":2") {
			t.Fatalf("expected case-insensitive prohibited-term failure on %s:2, got: %v", asciiGo, err)
		}
	})

	t.Run("markdown_file_prohibited_terms", func(t *testing.T) {
		t.Parallel()
		root := seedValidSyntheticRepo(t)
		badMD := extPath("docs/bad-notes", "md")
		writeSyntheticFile(t, root, badMD, "# Notes\nDo not wire "+cjkWebReverse+" or "+asciiCurl+" or "+asciiDriver+".\n")

		err := CheckRepo(root)
		if err == nil || !strings.Contains(err.Error(), badMD+":2") {
			t.Fatalf("expected prohibited-term failure on %s:2, got: %v", badMD, err)
		}
	})
}

func TestRepoHygiene_FailsOnBrokenOrEmptyAgentsDocsReferences(t *testing.T) {
	t.Parallel()

	agentsFile := extPath("AGENTS", "md")
	missingDoc := extPath("docs/missing-doc", "md")
	emptyDoc := extPath("docs/empty", "md")
	outsideDoc := extPath("outside", "md")

	t.Run("broken_missing_doc_reference", func(t *testing.T) {
		t.Parallel()
		root := seedValidSyntheticRepo(t)
		writeSyntheticFile(t, root, agentsFile, "# Rules\nRead `"+missingDoc+"` before editing.\n")

		err := CheckRepo(root)
		if err == nil || !strings.Contains(err.Error(), missingDoc) {
			t.Fatalf("expected broken %s error, got: %v", missingDoc, err)
		}
	})

	t.Run("empty_zero_byte_doc_file", func(t *testing.T) {
		t.Parallel()
		root := seedValidSyntheticRepo(t)
		writeSyntheticFile(t, root, emptyDoc, "")
		writeSyntheticFile(t, root, agentsFile, "# Rules\nSee [Empty]("+emptyDoc+").\n")

		err := CheckRepo(root)
		if err == nil || !strings.Contains(err.Error(), emptyDoc) || !strings.Contains(err.Error(), "0 bytes") {
			t.Fatalf("expected empty 0-byte %s error, got: %v", emptyDoc, err)
		}
	})

	t.Run("directory_docs_reference_rejected", func(t *testing.T) {
		t.Parallel()
		root := seedValidSyntheticRepo(t)
		if err := os.MkdirAll(filepath.Join(root, "docs", "empty-dir"), 0o755); err != nil {
			t.Fatal(err)
		}
		writeSyntheticFile(t, root, agentsFile, "# Rules\nFixtures live in `docs/empty-dir/`.\n")

		err := CheckRepo(root)
		if err == nil || !strings.Contains(err.Error(), "docs/empty-dir/") {
			t.Fatalf("expected directory docs/empty-dir/ error, got: %v", err)
		}
	})

	t.Run("bold_emphasis_missing_doc_rejected", func(t *testing.T) {
		t.Parallel()
		root := seedValidSyntheticRepo(t)
		writeSyntheticFile(t, root, agentsFile, "# Rules\nRead **"+missingDoc+"** before editing.\n")

		err := CheckRepo(root)
		if err == nil || !strings.Contains(err.Error(), missingDoc) {
			t.Fatalf("expected missing doc error for bold %s, got: %v", missingDoc, err)
		}
	})

	t.Run("bold_and_italic_trailing_period_trimmed_cleanly", func(t *testing.T) {
		t.Parallel()
		archDoc := extPath("docs/architecture", "md")
		validRoot := seedValidSyntheticRepo(t)
		writeSyntheticFile(t, validRoot, agentsFile, "# Rules\nSee **"+archDoc+"**. Also _"+archDoc+"_.\n")
		if err := CheckRepo(validRoot); err != nil {
			t.Fatalf("expected bold/italic sentence-ending valid doc refs to pass, got: %v", err)
		}

		missingRoot := seedValidSyntheticRepo(t)
		writeSyntheticFile(t, missingRoot, agentsFile, "# Rules\nSee **"+missingDoc+"**.\n")
		err := CheckRepo(missingRoot)
		if err == nil || !strings.Contains(err.Error(), "missing path") || !strings.Contains(err.Error(), missingDoc) {
			t.Fatalf("expected missing-path error for bold sentence-ending %s, got: %v", missingDoc, err)
		}
	})

	t.Run("bare_parent_traversal_docs_dotdot_rejected", func(t *testing.T) {
		t.Parallel()
		root := seedValidSyntheticRepo(t)
		writeSyntheticFile(t, root, agentsFile, "# Rules\nBad ref `docs/..` and `docs/sub/..`.\n")

		err := CheckRepo(root)
		if err == nil || !strings.Contains(err.Error(), "traversal") || !strings.Contains(err.Error(), "docs/..") {
			t.Fatalf("expected traversal error for docs/.., got: %v", err)
		}
	})

	t.Run("wildcard_and_placeholder_docs_rejected", func(t *testing.T) {
		t.Parallel()
		for _, badRef := range []string{"docs/*.md", "docs/...", "docs/item?.md"} {
			root := seedValidSyntheticRepo(t)
			writeSyntheticFile(t, root, agentsFile, "# Rules\nSee `"+badRef+"`.\n")
			err := CheckRepo(root)
			if err == nil || !strings.Contains(err.Error(), "non-concrete") {
				t.Fatalf("expected non-concrete error for %q, got: %v", badRef, err)
			}
		}
	})

	t.Run("traversal_docs_reference_rejected", func(t *testing.T) {
		t.Parallel()
		root := seedValidSyntheticRepo(t)
		writeSyntheticFile(t, root, outsideDoc, "not under docs\n")
		writeSyntheticFile(t, root, agentsFile, "# Rules\nNever escape `docs/../"+outsideDoc+"`.\n")

		err := CheckRepo(root)
		if err == nil || !strings.Contains(err.Error(), "traversal") {
			t.Fatalf("expected traversal error, got: %v", err)
		}
	})
}

func TestRepoHygiene_SkipsIgnoredLocalDirsButFailsInSourceDirs(t *testing.T) {
	t.Parallel()

	cjkTerm := string([]rune{0x53cd, 0x4ee3})

	// Untracked violating files inside bin/ and .playwright-mcp/ must be skipped cleanly.
	root := seedValidSyntheticRepo(t)
	writeSyntheticFile(t, root, extPath("bin/tool", "go"), makeExactLinesGoSource(801, "\n", true)+"// "+cjkTerm+"\n")
	writeSyntheticFile(t, root, extPath(".playwright-mcp/note", "md"), "# Trace\n"+cjkTerm+"\n")
	writeSyntheticFile(t, root, extPath(".gemini-relay/tmp", "md"), "# Relay\n"+cjkTerm+"\n")
	if err := CheckRepo(root); err != nil {
		t.Fatalf("expected ignored local build/state dirs to be skipped, got: %v", err)
	}

	// Same violation inside internal/ must fail loudly.
	badGoRoot := seedValidSyntheticRepo(t)
	writeSyntheticFile(t, badGoRoot, extPath("internal/leak", "go"), "package leak\n// "+cjkTerm+"\n")
	if err := CheckRepo(badGoRoot); err == nil || !strings.Contains(err.Error(), "internal/leak.go:2") {
		t.Fatalf("expected violation inside internal/ to fail loudly, got: %v", err)
	}

	// Same violation inside docs/ must fail loudly.
	badDocRoot := seedValidSyntheticRepo(t)
	writeSyntheticFile(t, badDocRoot, extPath("docs/leak", "md"), "# Leak\n"+cjkTerm+"\n")
	if err := CheckRepo(badDocRoot); err == nil || !strings.Contains(err.Error(), "docs/leak.md:2") {
		t.Fatalf("expected violation inside docs/ to fail loudly, got: %v", err)
	}
}
