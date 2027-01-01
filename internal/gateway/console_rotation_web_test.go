package gateway

import (
	"io/fs"
	"strings"
	"testing"
)

func extractHTMLBlock(t *testing.T, html, openMarker, closeMarker string) string {
	t.Helper()
	start := strings.Index(html, openMarker)
	if start < 0 {
		t.Fatalf("expected HTML to contain %q", openMarker)
	}
	rest := html[start:]
	end := strings.Index(rest, closeMarker)
	if end < 0 {
		t.Fatalf("expected HTML after %q to contain %q", openMarker, closeMarker)
	}
	return rest[:end+len(closeMarker)]
}

func TestConsoleWebAssetsRenderRotationColumnAndColspan(t *testing.T) {
	t.Parallel()

	indexBytes, err := fs.ReadFile(consoleWebFS, "consoleweb/index.html")
	if err != nil {
		t.Fatalf("read index.html: %v", err)
	}
	indexHTML := string(indexBytes)
	accountsTable := extractHTMLBlock(t, indexHTML, `<table class="accounts-table" id="accountsTable">`, `</table>`)
	if !strings.Contains(accountsTable, "<th>Rotation</th>") {
		t.Fatal("expected Flow Accounts table header to contain <th>Rotation</th>")
	}
	accountsTbody := extractHTMLBlock(t, accountsTable, `<tbody id="accountsTbody">`, `</tbody>`)
	if !strings.Contains(accountsTbody, `<td colspan="8" class="empty-cell">Loading Flow accounts...</td>`) {
		t.Fatal("expected Flow Accounts accountsTbody loading row to use colspan=\"8\"")
	}

	appBytes, err := fs.ReadFile(consoleWebFS, "consoleweb/app.js")
	if err != nil {
		t.Fatalf("read app.js: %v", err)
	}
	appJS := string(appBytes)
	for _, needle := range []string{
		"td.colSpan = 8;",
		"acc.rotation_status",
		"acc.last_rotated_at",
		"acc.next_rotation_at",
		"acc.last_rotation_error",
		"backing_off",
		"active · retry",
	} {
		if !strings.Contains(appJS, needle) {
			t.Fatalf("expected app.js to contain %q", needle)
		}
	}

	cssBytes, err := fs.ReadFile(consoleWebFS, "consoleweb/styles.css")
	if err != nil {
		t.Fatalf("read styles.css: %v", err)
	}
	if !strings.Contains(string(cssBytes), ".rotation-err") {
		t.Fatal("expected styles.css to define .rotation-err")
	}
}
