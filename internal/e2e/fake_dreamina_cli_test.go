package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

const fakeDreaminaCLISource = `package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

type fakeTask struct {
	SubmitID    string  ` + "`json:\"submit_id\"`" + `
	Prompt      string  ` + "`json:\"prompt\"`" + `
	GenTaskType string  ` + "`json:\"gen_task_type\"`" + `
	GenStatus   string  ` + "`json:\"gen_status\"`" + `
	CreditCount float64 ` + "`json:\"credit_count\"`" + `
	ImageURL    string  ` + "`json:\"image_url\"`" + `
	PollCount   int     ` + "`json:\"poll_count\"`" + `
	Charged     bool    ` + "`json:\"charged\"`" + `
}

type fakeState struct {
	TotalCredit float64    ` + "`json:\"total_credit\"`" + `
	UserID      int64      ` + "`json:\"user_id\"`" + `
	NextSeq     int        ` + "`json:\"next_seq\"`" + `
	Tasks       []fakeTask ` + "`json:\"tasks\"`" + `
}

func main() {
	fmt.Fprintln(os.Stderr, "检测到本地文件版本文件缺失，建议升级 dreamina CLI (v1.4.21-smoke)")
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "missing subcommand")
		os.Exit(2)
	}
	if err := dispatch(os.Args[1], os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, err.Error())
		os.Exit(1)
	}
}

func resolveIsolatedHome() string {
	driveHome := ""
	if hd := strings.TrimSpace(os.Getenv("HOMEDRIVE")); hd != "" {
		if hp := strings.TrimSpace(os.Getenv("HOMEPATH")); hp != "" {
			driveHome = hd + hp
		}
	}
	if runtime.GOOS == "windows" {
		if up := strings.TrimSpace(os.Getenv("USERPROFILE")); up != "" {
			return up
		}
		if driveHome != "" {
			return driveHome
		}
		return strings.TrimSpace(os.Getenv("HOME"))
	}
	if h := strings.TrimSpace(os.Getenv("HOME")); h != "" {
		return h
	}
	if up := strings.TrimSpace(os.Getenv("USERPROFILE")); up != "" {
		return up
	}
	return driveHome
}

func resolveStateDir() (string, error) {
	home := resolveIsolatedHome()
	if home == "" {
		return "", errors.New("missing isolated HOME/USERPROFILE")
	}
	dir := filepath.Join(home, ".dreamina_cli")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	return dir, nil
}

func writeStateAtomic(dir, statePath string, data []byte) error {
	tmp, err := os.CreateTemp(dir, ".state-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	var lastErr error
	for attempt := 0; attempt < 10; attempt++ {
		if err := os.Rename(tmpName, statePath); err == nil {
			return nil
		} else {
			lastErr = err
			time.Sleep(2 * time.Millisecond)
		}
	}
	_ = os.Remove(tmpName)
	return lastErr
}

func withLockedState(fn func(*fakeState) (any, error)) error {
	dir, err := resolveStateDir()
	if err != nil {
		return err
	}
	lockDir := filepath.Join(dir, "state.lock")
	deadline := time.Now().Add(5 * time.Second)
	for {
		if mErr := os.Mkdir(lockDir, 0o700); mErr == nil {
			break
		}
		if info, sErr := os.Stat(lockDir); sErr == nil && time.Since(info.ModTime()) > 10*time.Second {
			_ = os.Remove(lockDir)
		}
		if time.Now().After(deadline) {
			return errors.New("timed out acquiring fake dreamina state lock")
		}
		time.Sleep(2 * time.Millisecond)
	}
	defer func() { _ = os.Remove(lockDir) }()

	statePath := filepath.Join(dir, "state.json")
	st := defaultState()
	if raw, rErr := os.ReadFile(statePath); rErr == nil {
		if len(raw) > 0 {
			if uErr := json.Unmarshal(raw, &st); uErr != nil {
				return uErr
			}
		}
	} else if !errors.Is(rErr, os.ErrNotExist) {
		return rErr
	}

	out, err := fn(&st)
	if err != nil {
		return err
	}
	encodedState, err := json.Marshal(st)
	if err != nil {
		return err
	}
	if err := writeStateAtomic(dir, statePath, encodedState); err != nil {
		return err
	}
	encodedOut, err := json.Marshal(out)
	if err != nil {
		return err
	}
	_, err = os.Stdout.Write(append(encodedOut, '\n'))
	return err
}

func defaultState() fakeState {
	credit := 7125.0
	if raw := strings.TrimSpace(os.Getenv("FAKE_DREAMINA_INITIAL_CREDIT")); raw != "" {
		if v, err := strconv.ParseFloat(raw, 64); err == nil {
			credit = v
		}
	}
	var uid int64 = 1000000000000001
	if raw := strings.TrimSpace(os.Getenv("FAKE_DREAMINA_USER_ID")); raw != "" {
		if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
			uid = v
		}
	}
	return fakeState{TotalCredit: credit, UserID: uid}
}

func parseFlags(args []string) map[string]string {
	out := make(map[string]string)
	for i := 0; i < len(args); i++ {
		tok := args[i]
		if !strings.HasPrefix(tok, "--") {
			continue
		}
		trimmed := strings.TrimPrefix(tok, "--")
		if k, v, ok := strings.Cut(trimmed, "="); ok {
			out[k] = v
			continue
		}
		if i+1 < len(args) {
			out[trimmed] = args[i+1]
			i++
		} else {
			out[trimmed] = "true"
		}
	}
	return out
}

func dispatch(cmd string, args []string) error {
	flags := parseFlags(args)
	switch cmd {
	case "user_credit":
		return withLockedState(func(st *fakeState) (any, error) {
			return map[string]any{
				"total_credit": st.TotalCredit,
				"user_id":      st.UserID,
				"user_name":    "difflo_smoke",
				"vip_level":    "maestro",
			}, nil
		})
	case "text2image":
		prompt := strings.TrimSpace(flags["prompt"])
		if prompt == "" || flags["model_version"] == "" || flags["resolution_type"] == "" || flags["poll"] != "0" {
			return fmt.Errorf("invalid text2image flags: %v", args)
		}
		cost := 6.0
		if raw := strings.TrimSpace(os.Getenv("FAKE_DREAMINA_CREDIT_COST")); raw != "" {
			if v, err := strconv.ParseFloat(raw, 64); err == nil {
				cost = v
			}
		}
		baseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("FAKE_DREAMINA_MEDIA_BASE_URL")), "/")
		return withLockedState(func(st *fakeState) (any, error) {
			st.NextSeq++
			submitID := fmt.Sprintf("00000000-0000-4000-8000-%012d", st.NextSeq)
			st.Tasks = append(st.Tasks, fakeTask{
				SubmitID:    submitID,
				Prompt:      prompt,
				GenTaskType: "text2image",
				GenStatus:   "running",
				CreditCount: cost,
				ImageURL:    fmt.Sprintf("%s/assets/%s.png", baseURL, submitID),
			})
			return map[string]any{"submit_id": submitID}, nil
		})
	case "query_result":
		submitID := strings.TrimSpace(flags["submit_id"])
		if submitID == "" {
			return errors.New("missing --submit_id")
		}
		return withLockedState(func(st *fakeState) (any, error) {
			for i := range st.Tasks {
				t := &st.Tasks[i]
				if t.SubmitID != submitID {
					continue
				}
				t.PollCount++
				if t.PollCount == 1 {
					t.GenStatus = "running"
					return map[string]any{
						"submit_id":    t.SubmitID,
						"gen_status":   "running",
						"fail_reason":  "",
						"result_json":  map[string]any{"images": []any{}, "videos": []any{}},
						"credit_count": 0,
						"queue_info":   map[string]any{"queue_idx": 1, "queue_status": "Running", "queue_length": 1},
					}, nil
				}
				t.GenStatus = "success"
				if !t.Charged {
					t.Charged = true
					st.TotalCredit -= t.CreditCount
				}
				return map[string]any{
					"submit_id":   t.SubmitID,
					"gen_status":  "success",
					"fail_reason": "",
					"result_json": map[string]any{
						"images": []map[string]any{{
							"item_id":   fmt.Sprintf("7700000000000000%03d", i+1),
							"image_url": t.ImageURL,
							"width":     2048,
							"height":    2048,
						}},
						"videos": []any{},
					},
					"credit_count": t.CreditCount,
					"queue_info":   map[string]any{"queue_idx": 0, "queue_status": "Finish", "queue_length": 0},
				}, nil
			}
			return nil, fmt.Errorf("submit_id %q not found", submitID)
		})
	case "list_task":
		limit := 20
		if raw := strings.TrimSpace(flags["limit"]); raw != "" {
			if n, err := strconv.Atoi(raw); err == nil && n > 0 {
				limit = n
			}
		}
		return withLockedState(func(st *fakeState) (any, error) {
			items := make([]map[string]any, 0, min(len(st.Tasks), limit))
			for i := len(st.Tasks) - 1; i >= 0 && len(items) < limit; i-- {
				t := st.Tasks[i]
				items = append(items, map[string]any{
					"submit_id":     t.SubmitID,
					"gen_task_type": t.GenTaskType,
					"gen_status":    t.GenStatus,
					"fail_reason":   "",
					"prompt":        t.Prompt,
					"commerce_info": map[string]any{"credit_count": t.CreditCount},
				})
			}
			return items, nil
		})
	default:
		return fmt.Errorf("unsupported command %q", cmd)
	}
}
`

func mergeEnvOverrides(base []string, overrides map[string]string) []string {
	out := make([]string, 0, len(base)+len(overrides))
	for _, entry := range base {
		k, _, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		replaced := false
		for okKey := range overrides {
			if strings.EqualFold(k, okKey) {
				replaced = true
				break
			}
		}
		if !replaced {
			out = append(out, entry)
		}
	}
	for k, v := range overrides {
		out = append(out, k+"="+v)
	}
	return out
}

func isolatedHomeEnv(accountHome string) []string {
	cleanHome := filepath.Clean(accountHome)
	overrides := map[string]string{
		"HOME":            cleanHome,
		"USERPROFILE":     cleanHome,
		"XDG_CONFIG_HOME": filepath.Join(cleanHome, ".config"),
	}
	if vol := filepath.VolumeName(cleanHome); vol != "" {
		overrides["HOMEDRIVE"] = vol
		overrides["HOMEPATH"] = strings.TrimPrefix(cleanHome, vol)
	}
	return mergeEnvOverrides(os.Environ(), overrides)
}

func buildFakeDreaminaCLI(ctx context.Context, t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	srcDir := filepath.Join(root, "src")
	if err := os.MkdirAll(srcDir, 0o700); err != nil {
		t.Fatalf("create fake CLI src dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "go.mod"), []byte("module fakedreamina\n\ngo 1.22\n"), 0o600); err != nil {
		t.Fatalf("write fake CLI go.mod: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "main.go"), []byte(fakeDreaminaCLISource), 0o600); err != nil {
		t.Fatalf("write fake CLI main.go: %v", err)
	}

	exeSuffix := ""
	if runtime.GOOS == "windows" {
		exeSuffix = ".exe"
	}
	binPath := filepath.Join(root, "bin", "dreamina"+exeSuffix)
	if err := os.MkdirAll(filepath.Dir(binPath), 0o700); err != nil {
		t.Fatalf("create fake CLI bin dir: %v", err)
	}

	cmd := exec.CommandContext(ctx, resolveGoBinary(t), "build", "-o", binPath, ".")
	cmd.Dir = srcDir
	cmd.Env = mergeEnvOverrides(os.Environ(), map[string]string{
		"CGO_ENABLED": "0",
		"GOFLAGS":     "",
		"GOPROXY":     "off",
		"GOWORK":      "off",
	})
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("compile fake dreamina CLI failed: %v\noutput: %s", err, string(out))
	}
	return binPath
}

func verifyFakeDreaminaListTask(ctx context.Context, t *testing.T, binPath, accountHome string, wantCount int) {
	t.Helper()
	cmd := exec.CommandContext(ctx, binPath, "list_task", "--limit", "20")
	cmd.Env = isolatedHomeEnv(accountHome)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("fake dreamina list_task failed: %v (stderr: %s)", err, stderr.String())
	}
	if strings.TrimSpace(stderr.String()) == "" {
		t.Fatal("expected stderr advisory warning from fake dreamina CLI")
	}
	var tasks []struct {
		SubmitID    string `json:"submit_id"`
		GenStatus   string `json:"gen_status"`
		GenTaskType string `json:"gen_task_type"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &tasks); err != nil {
		t.Fatalf("decode list_task stdout JSON: %v (raw=%s)", err, stdout.String())
	}
	if len(tasks) != wantCount {
		t.Fatalf("expected %d task(s) in list_task, got %d", wantCount, len(tasks))
	}
}
