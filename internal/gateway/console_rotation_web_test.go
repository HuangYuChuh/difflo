package gateway

import (
	"io/fs"
	"strings"
	"testing"
)

func TestConsoleWebAssetsRenderRotationColumnAndColspan(t *testing.T) {
	t.Parallel()

	indexBytes, err := fs.ReadFile(consoleWebFS, "consoleweb/index.html")
	if err != nil {
		t.Fatalf("read index.html: %v", err)
	}
	indexHTML := string(indexBytes)
	if !strings.Contains(indexHTML, "<th>Rotation</th>") {
		t.Fatal("expected Flow Accounts table header to contain <th>Rotation</th>")
	}
	if !strings.Contains(indexHTML, `<td colspan="8" class="empty-cell">Loading Flow accounts...</td>`) {
		t.Fatal("expected Flow Accounts loading row to use colspan=\"8\"")
	}
	if !strings.Contains(indexHTML, `<td colspan="7" class="empty-cell">Select Request Logs to load entries.</td>`) {
		t.Fatal("expected Request Logs empty row to remain colspan=\"7\"")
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
