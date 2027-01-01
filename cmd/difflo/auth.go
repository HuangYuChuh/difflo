package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const maxStdinSecretBytes = 64 * 1024

var (
	quotedFlagValuePattern = regexp.MustCompile(`"[^"]*"`)
	envVarNamePattern      = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

type authSetKeyOutput struct {
	Status      string `json:"status"`
	Key         string `json:"key"`
	VaultSource string `json:"vault_source"`
}

type authListOutput struct {
	Keys []string `json:"keys"`
}

type authDeleteOutput struct {
	Status  string `json:"status"`
	Deleted string `json:"deleted"`
}

func runAuth(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer, hooks serveHooks) int {
	if len(args) == 0 {
		printAuthUsage(stderr)
		return 2
	}
	switch args[0] {
	case "set-key":
		return runAuthSetKey(args[1:], stdin, stdout, stderr)
	case "list":
		return runAuthList(args[1:], stdout, stderr)
	case "delete":
		return runAuthDelete(args[1:], stdout, stderr)
	case "libtv-login":
		return runAuthLibTVLogin(ctx, args[1:], stdout, stderr, hooks)
	case "kling-login":
		return runAuthKlingLogin(ctx, args[1:], stdin, stdout, stderr)
	case "flow-login":
		return runAuthFlowLogin(ctx, args[1:], stdin, stdout, stderr, hooks)
	case "-h", "--help", "help":
		printAuthUsage(stdout)
		return 0
	default:
		_, _ = fmt.Fprintln(stderr, "difflo auth: unknown subcommand")
		printAuthUsage(stderr)
		return 2
	}
}

func parseAuthFlagSet(fs *flag.FlagSet, subcmd string, args []string, stdout, stderr io.Writer) (int, bool) {
	fs.SetOutput(io.Discard)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printAuthUsage(stdout)
			return 0, false
		}
		_, _ = fmt.Fprintf(stderr, "difflo auth %s flag error: %s\n", subcmd, sanitizeFlagError(err))
		return 2, false
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "difflo auth %s: unexpected positional arguments\n", subcmd)
		return 2, false
	}
	return 0, true
}

func runAuthSetKey(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("auth set-key", flag.ContinueOnError)
	keyFlag := fs.String("key", "", "Vault credential key name")
	valueEnv := fs.String("value-env", "", "Environment variable holding the credential secret")
	fromStdin := fs.Bool("stdin", false, "Read credential secret from stdin")
	cfgPath := fs.String("config", "", "Optional JSON configuration file path")
	dataDir := fs.String("data-dir", "", "Optional Difflo data directory")

	if code, ok := parseAuthFlagSet(fs, "set-key", args, stdout, stderr); !ok {
		return code
	}
	cleanKey := strings.TrimSpace(*keyFlag)
	if cleanKey == "" {
		_, _ = fmt.Fprintln(stderr, "difflo auth set-key: --key is required")
		return 2
	}
	if strings.HasPrefix(cleanKey, libtvPendingKeyPrefix) || strings.HasPrefix(cleanKey, kling.PendingPrefix) ||
		strings.HasPrefix(cleanKey, kling.TokenPrefix) || strings.HasPrefix(cleanKey, kling.BindingPrefix) ||
		strings.HasPrefix(cleanKey, flow.SessionPrefix) {
		_, _ = fmt.Fprintln(stderr, "difflo auth set-key: key prefix is reserved for internal auth state")
		return 2
	}
	cleanEnv := strings.TrimSpace(*valueEnv)
	if (cleanEnv == "" && !*fromStdin) || (cleanEnv != "" && *fromStdin) {
		_, _ = fmt.Fprintln(stderr, "difflo auth set-key: specify either --value-env ENV or --stdin")
		return 2
	}
	if cleanEnv != "" && !envVarNamePattern.MatchString(cleanEnv) {
		_, _ = fmt.Fprintln(stderr, "difflo auth set-key: invalid --value-env identifier (pass variable name, not raw secret)")
		return 2
	}

	secretVal, code, ok := readSetKeySecret(cleanEnv, stdin, stderr)
	if !ok {
		return code
	}

	fv, _, vaultSource, err := openAuthVault(*cfgPath, *dataDir)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth set-key error: %s\n", scrubSecrets(err.Error(), secretVal))
		return 1
	}
	if err := fv.Set(cleanKey, vault.NewSecretString(secretVal)); err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth set-key error: %s\n", scrubSecrets(err.Error(), secretVal))
		return 1
	}
	return writeAuthJSON(stdout, stderr, authSetKeyOutput{Status: "ok", Key: cleanKey, VaultSource: vaultSource}, secretVal)
}

func readSetKeySecret(cleanEnv string, stdin io.Reader, stderr io.Writer) (string, int, bool) {
	if cleanEnv != "" {
		rawEnv, ok := os.LookupEnv(cleanEnv)
		val := strings.TrimSpace(rawEnv)
		if !ok || val == "" {
			_, _ = fmt.Fprintln(stderr, "difflo auth set-key: target environment variable is unset or empty")
			return "", 1, false
		}
		return val, 0, true
	}
	if stdin == nil {
		_, _ = fmt.Fprintln(stderr, "difflo auth set-key: stdin is unavailable")
		return "", 2, false
	}
	rawBytes, err := io.ReadAll(io.LimitReader(stdin, maxStdinSecretBytes+1))
	if err != nil {
		clear(rawBytes)
		_, _ = fmt.Fprintln(stderr, "difflo auth set-key: failed to read stdin")
		return "", 1, false
	}
	if len(rawBytes) > maxStdinSecretBytes {
		clear(rawBytes)
		_, _ = fmt.Fprintln(stderr, "difflo auth set-key: secret input exceeds maximum size")
		return "", 1, false
	}
	val := strings.TrimSpace(string(rawBytes))
	clear(rawBytes)
	if val == "" {
		_, _ = fmt.Fprintln(stderr, "difflo auth set-key: secret read from stdin must not be empty")
		return "", 1, false
	}
	return val, 0, true
}

func runAuthList(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("auth list", flag.ContinueOnError)
	cfgPath := fs.String("config", "", "Optional JSON configuration file path")
	dataDir := fs.String("data-dir", "", "Optional Difflo data directory")
	if code, ok := parseAuthFlagSet(fs, "list", args, stdout, stderr); !ok {
		return code
	}

	fv, _, _, err := openAuthVault(*cfgPath, *dataDir)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth list error: %s\n", scrubSecrets(err.Error()))
		return 1
	}
	rawKeys, err := fv.Keys()
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth list error: %s\n", scrubSecrets(err.Error()))
		return 1
	}
	keys := make([]string, 0, len(rawKeys))
	for _, k := range rawKeys {
		if strings.HasPrefix(k, libtvPendingKeyPrefix) || strings.HasPrefix(k, kling.PendingPrefix) || strings.HasPrefix(k, kling.BindingPrefix) {
			continue
		}
		keys = append(keys, k)
	}
	return writeAuthJSON(stdout, stderr, authListOutput{Keys: keys})
}

func runAuthDelete(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("auth delete", flag.ContinueOnError)
	keyFlag := fs.String("key", "", "Vault credential key name")
	cfgPath := fs.String("config", "", "Optional JSON configuration file path")
	dataDir := fs.String("data-dir", "", "Optional Difflo data directory")
	if code, ok := parseAuthFlagSet(fs, "delete", args, stdout, stderr); !ok {
		return code
	}
	cleanKey := strings.TrimSpace(*keyFlag)
	if cleanKey == "" {
		_, _ = fmt.Fprintln(stderr, "difflo auth delete: --key is required")
		return 2
	}

	fv, _, _, err := openAuthVault(*cfgPath, *dataDir)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth delete error: %s\n", scrubSecrets(err.Error()))
		return 1
	}
	if strings.HasPrefix(cleanKey, kling.BindingPrefix) {
		_, _ = fmt.Fprintln(stderr, "difflo auth delete: account bindings are preserved for task recovery")
		return 2
	}
	if err := kling.DeleteCredential(fv, cleanKey); err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth delete error: %s\n", scrubSecrets(err.Error()))
		return 1
	}
	return writeAuthJSON(stdout, stderr, authDeleteOutput{Status: "ok", Deleted: cleanKey})
}

func openAuthVault(cfgPath, dataDirFlag string) (*vault.FileVault, config.Config, string, error) {
	var cfg config.Config
	if resolvedCfg, _ := discoverConfigPath(cfgPath, dataDirFlag); resolvedCfg != "" {
		loaded, err := config.Load(resolvedCfg)
		if err != nil {
			return nil, config.Config{}, "", err
		}
		cfg = loaded
	}
	resolvedDir := filepath.Clean(firstNonEmptyAuth(dataDirFlag, cfg.DataDir, config.DefaultDataDir()))
	key, vaultSource, err := config.ResolveVaultKeyWithSource(resolvedDir)
	if err != nil {
		return nil, config.Config{}, "", err
	}
	fv, err := vault.NewFileVault(filepath.Join(resolvedDir, config.VaultFileName), key)
	clear(key)
	if err != nil {
		return nil, config.Config{}, "", err
	}
	cfg.DataDir = resolvedDir
	return fv, cfg, vaultSource, nil
}

func sanitizeFlagError(err error) string {
	if err == nil {
		return ""
	}
	raw := err.Error()
	if strings.HasPrefix(raw, "flag provided but not defined:") {
		return "unknown flag (see --help)"
	}
	return gateway.SanitizeMessage(quotedFlagValuePattern.ReplaceAllString(raw, `"`+vault.RedactedPlaceholder+`"`))
}

func scrubSecrets(msg string, secrets ...string) string {
	out := msg
	for _, s := range secrets {
		if s == "" {
			continue
		}
		out = strings.ReplaceAll(out, s, vault.RedactedPlaceholder)
		if esc := url.QueryEscape(s); esc != s && esc != "" {
			out = strings.ReplaceAll(out, esc, vault.RedactedPlaceholder)
		}
	}
	return gateway.SanitizeMessage(out)
}

func writeAuthJSON(stdout, stderr io.Writer, payload any, secrets ...string) int {
	raw, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth encode error: %s\n", scrubSecrets(err.Error(), secrets...))
		return 1
	}
	_, _ = fmt.Fprintln(stdout, scrubSecrets(string(raw), secrets...))
	return 0
}

func firstNonEmptyAuth(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func printAuthUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "Usage:")
	_, _ = fmt.Fprintln(w, "  difflo auth kling-login --account <id> [--region cn|global] [--allow-generation] [--browser | --listen | --callback-stdin | --check] [--config path] [--data-dir dir]")
	_, _ = fmt.Fprintln(w, "  difflo auth kling-login --account <id> [--region cn|global] --check-task-stdin [--config path] [--data-dir dir]")
	_, _ = fmt.Fprintln(w, "  difflo auth set-key --key <vault_key> [--value-env ENV | --stdin] [--config path] [--data-dir dir]")
	_, _ = fmt.Fprintln(w, "  difflo auth list [--config path] [--data-dir dir]")
	_, _ = fmt.Fprintln(w, "  difflo auth delete --key <vault_key> [--config path] [--data-dir dir]")
	_, _ = fmt.Fprintln(w, "  difflo auth libtv-login --account <id> [--endpoint URL] [--redirect-uri URL] [--callback-url URL] [--state STATE] [--verifier VERIFIER] [--client-id ID] [--config path] [--data-dir dir]")
	_, _ = fmt.Fprintln(w, "  difflo auth flow-login [--stdin | --file path] [--account id] [--proxy url] [--endpoint url] [--config path] [--data-dir dir]")
}
