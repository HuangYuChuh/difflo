package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/libtv"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	defaultLibTVHost         = libtv.DefaultMCPHost
	defaultLoopbackHost      = "127.0.0.1:3427"
	defaultOAuthCallbackPath = "/oauth/callback"
	libtvPendingKeyPrefix    = "libtv/oauth_pending/"
	libtvOAuthKeyPrefix      = "libtv/oauth/"
	libtvPendingTTL          = 15 * time.Minute
)

var pkceVerifierPattern = regexp.MustCompile(`^[A-Za-z0-9\-._~]{43,128}$`)

func defaultLibTVEndpointURL() string {
	return libtv.DefaultMCPEndpointURL()
}

func defaultLibTVRedirectURL() string {
	return (&url.URL{Scheme: "http", Host: defaultLoopbackHost, Path: defaultOAuthCallbackPath}).String()
}

type libtvLoginInitOutput struct {
	Status              string `json:"status"`
	AccountID           string `json:"account_id"`
	AuthorizeURL        string `json:"authorize_url"`
	State               string `json:"state"`
	ClientID            string `json:"client_id"`
	RedirectURI         string `json:"redirect_uri"`
	CodeChallenge       string `json:"code_challenge"`
	CodeChallengeMethod string `json:"code_challenge_method"`
}

type libtvLoginCompleteOutput struct {
	Status    string     `json:"status"`
	AccountID string     `json:"account_id"`
	VaultKey  string     `json:"vault_key"`
	ClientID  string     `json:"client_id"`
	TokenType string     `json:"token_type,omitempty"`
	Scope     string     `json:"scope,omitempty"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
}

type libtvPendingSession struct {
	AccountID     string    `json:"account_id"`
	Endpoint      string    `json:"endpoint"`
	TokenEndpoint string    `json:"token_endpoint"`
	Resource      string    `json:"resource,omitempty"`
	RedirectURI   string    `json:"redirect_uri"`
	ClientID      string    `json:"client_id"`
	ClientSecret  string    `json:"client_secret,omitempty"`
	State         string    `json:"state"`
	Verifier      string    `json:"verifier"`
	CreatedAt     time.Time `json:"created_at"`
}

type libtvLoginParams struct {
	accountID   string
	endpoint    string
	redirectURI string
	callbackURL string
	state       string
	verifier    string
	clientID    string
}

func runAuthLibTVLogin(ctx context.Context, args []string, stdout, stderr io.Writer, hooks serveHooks) int {
	if ctx == nil {
		ctx = context.Background()
	}
	fs := flag.NewFlagSet("auth libtv-login", flag.ContinueOnError)
	accountFlag := fs.String("account", "", "LibTV account ID")
	endpointFlag := fs.String("endpoint", "", "LibTV OAuth/MCP endpoint URL")
	redirectURIFlag := fs.String("redirect-uri", "", "OAuth 2.1 redirect URI")
	callbackURLFlag := fs.String("callback-url", "", "OAuth 2.1 callback URL containing code and state")
	stateFlag := fs.String("state", "", "OAuth 2.1 CSRF state")
	verifierFlag := fs.String("verifier", "", "PKCE code_verifier")
	clientIDFlag := fs.String("client-id", "", "OAuth 2.1 client_id")
	cfgPath := fs.String("config", "", "Optional JSON configuration file path")
	dataDir := fs.String("data-dir", "", "Optional Difflo data directory")
	bypassProxyFlag := fs.String("bypass-proxy", "", "Bypass system HTTP_PROXY/HTTPS_PROXY (true/false; defaults to config or true for libtv)")

	if code, ok := parseAuthFlagSet(fs, "libtv-login", args, stdout, stderr); !ok {
		return code
	}
	p := libtvLoginParams{
		accountID:   strings.TrimSpace(*accountFlag),
		endpoint:    strings.TrimSpace(*endpointFlag),
		redirectURI: strings.TrimSpace(*redirectURIFlag),
		callbackURL: strings.TrimSpace(*callbackURLFlag),
		state:       strings.TrimSpace(*stateFlag),
		verifier:    strings.TrimSpace(*verifierFlag),
		clientID:    strings.TrimSpace(*clientIDFlag),
	}
	if p.accountID == "" {
		_, _ = fmt.Fprintln(stderr, "difflo auth libtv-login: --account is required")
		return 2
	}
	if p.verifier != "" && !pkceVerifierPattern.MatchString(p.verifier) {
		_, _ = fmt.Fprintln(stderr, "difflo auth libtv-login: --verifier must conform to RFC 7636 (43-128 [A-Za-z0-9-._~] characters)")
		return 2
	}

	secrets := []string{p.verifier, p.callbackURL}
	fv, cfg, _, err := openAuthVault(*cfgPath, *dataDir)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth libtv-login error: %s\n", scrubSecrets(err.Error(), secrets...))
		return 1
	}
	oauthClientHTTP := hooks.oauthHTTPClient
	if oauthClientHTTP == nil {
		bypassProxy := cfg.Providers[libtv.ProviderName].ShouldBypassProxy(libtv.ProviderName)
		if rawBypass := strings.TrimSpace(*bypassProxyFlag); rawBypass != "" {
			switch strings.ToLower(rawBypass) {
			case "true", "1", "yes":
				bypassProxy = true
			case "false", "0", "no":
				bypassProxy = false
			default:
				_, _ = fmt.Fprintln(stderr, "difflo auth libtv-login: --bypass-proxy must be true or false")
				return 2
			}
		}
		oauthClientHTTP = libtv.NewHTTPClient(60*time.Second, bypassProxy)
	}
	oauth := libtv.NewOAuthClient(fv, oauthClientHTTP, nil)
	if p.callbackURL == "" {
		return runLibTVLoginInitiate(ctx, fv, oauth, cfg, p, stdout, stderr, secrets)
	}
	return runLibTVLoginExchange(ctx, fv, oauth, cfg, p, stdout, stderr, secrets)
}

func runLibTVLoginInitiate(
	ctx context.Context,
	fv *vault.FileVault,
	oauth *libtv.OAuthClient,
	cfg config.Config,
	p libtvLoginParams,
	stdout, stderr io.Writer,
	secrets []string,
) int {
	endpoint := firstNonEmptyAuth(p.endpoint, cfg.Providers[libtv.ProviderName].Endpoint, defaultLibTVEndpointURL())
	if err := validateOAuthEndpointURL(endpoint); err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth libtv-login: %s\n", scrubSecrets(err.Error(), secrets...))
		return 2
	}
	redirectURI := firstNonEmptyAuth(p.redirectURI, defaultLibTVRedirectURL())
	if _, err := validateCallbackOrRedirectURL(redirectURI); err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth libtv-login: invalid --redirect-uri (%s)\n", scrubSecrets(err.Error(), secrets...))
		return 2
	}
	meta, err := discoverLibTVMetadata(ctx, oauth, endpoint)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth libtv-login discovery error: %s\n", scrubSecrets(err.Error(), secrets...))
		return 1
	}

	clientID := p.clientID
	var clientSecret vault.SecretString
	if clientID == "" {
		if strings.TrimSpace(meta.RegistrationEndpoint) == "" {
			_, _ = fmt.Fprintln(stderr, "difflo auth libtv-login: server metadata has no registration_endpoint; specify --client-id")
			return 1
		}
		dcr, dcrErr := oauth.RegisterClient(ctx, meta.RegistrationEndpoint, libtv.DCRRequest{
			ClientName:   "difflo",
			RedirectURIs: []string{redirectURI},
		})
		if dcrErr != nil {
			_, _ = fmt.Fprintf(stderr, "difflo auth libtv-login dcr error: %s\n", scrubSecrets(dcrErr.Error(), secrets...))
			return 1
		}
		clientID, clientSecret = dcr.ClientID, dcr.ClientSecret
		secrets = append(secrets, clientSecret.Expose())
	}

	var pkce libtv.PKCEPair
	if p.verifier != "" {
		sum := sha256.Sum256([]byte(p.verifier))
		pkce = libtv.PKCEPair{
			Verifier:  vault.NewSecretString(p.verifier),
			Challenge: base64.RawURLEncoding.EncodeToString(sum[:]),
			Method:    "S256",
		}
	} else {
		if pkce, err = libtv.GeneratePKCEPair(); err != nil {
			_, _ = fmt.Fprintf(stderr, "difflo auth libtv-login pkce error: %s\n", scrubSecrets(err.Error(), secrets...))
			return 1
		}
		secrets = append(secrets, pkce.Verifier.Expose())
	}

	state := p.state
	if state == "" {
		if state, err = generateOAuthState(); err != nil {
			_, _ = fmt.Fprintf(stderr, "difflo auth libtv-login state error: %s\n", scrubSecrets(err.Error(), secrets...))
			return 1
		}
	}

	authorizeURL, err := libtv.BuildAuthorizeURL(meta, clientID, redirectURI, state, libtv.DefaultScopes, pkce)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth libtv-login authorize url error: %s\n", scrubSecrets(err.Error(), secrets...))
		return 1
	}

	rawPending, err := json.Marshal(libtvPendingSession{
		AccountID:     p.accountID,
		Endpoint:      endpoint,
		TokenEndpoint: meta.TokenEndpoint,
		Resource:      meta.Resource,
		RedirectURI:   redirectURI,
		ClientID:      clientID,
		ClientSecret:  clientSecret.Expose(),
		State:         state,
		Verifier:      pkce.Verifier.Expose(),
		CreatedAt:     time.Now().UTC(),
	})
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "difflo auth libtv-login: failed to encode pending session")
		return 1
	}
	saveErr := fv.Set(libtvPendingKeyPrefix+p.accountID, vault.NewSecretString(string(rawPending)))
	clear(rawPending)
	if saveErr != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth libtv-login persist error: %s\n", scrubSecrets(saveErr.Error(), secrets...))
		return 1
	}

	return writeAuthJSON(stdout, stderr, libtvLoginInitOutput{
		Status:              "authorization_required",
		AccountID:           p.accountID,
		AuthorizeURL:        authorizeURL,
		State:               state,
		ClientID:            clientID,
		RedirectURI:         redirectURI,
		CodeChallenge:       pkce.Challenge,
		CodeChallengeMethod: pkce.Method,
	}, secrets...)
}

func runLibTVLoginExchange(
	ctx context.Context,
	fv *vault.FileVault,
	oauth *libtv.OAuthClient,
	cfg config.Config,
	p libtvLoginParams,
	stdout, stderr io.Writer,
	secrets []string,
) int {
	pending, hasPending := loadLibTVPendingSession(fv, p.accountID)
	if hasPending {
		secrets = append(secrets, pending.Verifier, pending.ClientSecret)
	}

	parsedCB, err := validateCallbackOrRedirectURL(p.callbackURL)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "difflo auth libtv-login: invalid --callback-url")
		return 1
	}
	query := parsedCB.Query()
	code := strings.TrimSpace(query.Get("code"))
	secrets = append(secrets, code)
	if upstreamErr := strings.TrimSpace(query.Get("error")); upstreamErr != "" {
		_ = fv.Delete(libtvPendingKeyPrefix + p.accountID)
		msg := upstreamErr
		if desc := strings.TrimSpace(query.Get("error_description")); desc != "" {
			msg += " (" + desc + ")"
		}
		_, _ = fmt.Fprintf(stderr, "difflo auth libtv-login callback error: %s\n", scrubSecrets(msg, secrets...))
		return 1
	}
	if code == "" {
		_, _ = fmt.Fprintln(stderr, "difflo auth libtv-login: callback URL missing authorization code")
		return 1
	}

	cbState := strings.TrimSpace(query.Get("state"))
	cbBaseURI := (&url.URL{Scheme: parsedCB.Scheme, Host: parsedCB.Host, Path: parsedCB.Path}).String()

	var (
		clientID, verifier, redirectURI, tokenEndpoint, resource string
		clientSecret                                             vault.SecretString
	)
	if p.clientID != "" || p.verifier != "" {
		if p.clientID == "" || p.verifier == "" || p.state == "" {
			_, _ = fmt.Fprintln(stderr, "difflo auth libtv-login: stateless callback exchange requires --client-id, --verifier, and --state")
			return 2
		}
		if !constantTimeStateEqual(cbState, p.state) {
			_, _ = fmt.Fprintln(stderr, "difflo auth libtv-login: oauth state mismatch")
			return 1
		}
		redirectURI = firstNonEmptyAuth(p.redirectURI, cbBaseURI)
		if _, rErr := validateCallbackOrRedirectURL(redirectURI); rErr != nil || !sameRedirectTarget(cbBaseURI, redirectURI) {
			_, _ = fmt.Fprintln(stderr, "difflo auth libtv-login: callback URL does not match redirect_uri")
			return 1
		}
		clientID, verifier = p.clientID, p.verifier
		var pendingResource string
		if hasPending && pending.ClientID == clientID && constantTimeStateEqual(pending.State, p.state) {
			if pending.ClientSecret != "" {
				clientSecret = vault.NewSecretString(pending.ClientSecret)
			}
			pendingResource = strings.TrimSpace(pending.Resource)
		}
		endpoint := firstNonEmptyAuth(p.endpoint, cfg.Providers[libtv.ProviderName].Endpoint, defaultLibTVEndpointURL())
		if err := validateOAuthEndpointURL(endpoint); err != nil {
			_, _ = fmt.Fprintf(stderr, "difflo auth libtv-login: %s\n", scrubSecrets(err.Error(), secrets...))
			return 2
		}
		meta, discErr := discoverLibTVMetadata(ctx, oauth, endpoint)
		if discErr != nil {
			_, _ = fmt.Fprintf(stderr, "difflo auth libtv-login discovery error: %s\n", scrubSecrets(discErr.Error(), secrets...))
			return 1
		}
		tokenEndpoint = meta.TokenEndpoint
		resource = firstNonEmptyAuth(meta.Resource, pendingResource)
	} else {
		if !hasPending {
			_, _ = fmt.Fprintln(stderr, "difflo auth libtv-login: no pending session found; pass --client-id, --verifier, and --state or initiate login first")
			return 1
		}
		if pending.CreatedAt.IsZero() || time.Since(pending.CreatedAt) > libtvPendingTTL {
			_ = fv.Delete(libtvPendingKeyPrefix + p.accountID)
			_, _ = fmt.Fprintln(stderr, "difflo auth libtv-login: pending oauth session expired; re-run without --callback-url")
			return 1
		}
		if (p.state != "" && !constantTimeStateEqual(p.state, pending.State)) || !constantTimeStateEqual(cbState, pending.State) {
			_, _ = fmt.Fprintln(stderr, "difflo auth libtv-login: oauth state mismatch")
			return 1
		}
		redirectURI = firstNonEmptyAuth(p.redirectURI, pending.RedirectURI, defaultLibTVRedirectURL())
		if !sameRedirectTarget(cbBaseURI, redirectURI) {
			_, _ = fmt.Fprintln(stderr, "difflo auth libtv-login: callback URL does not match pending redirect_uri")
			return 1
		}
		clientID, verifier = pending.ClientID, pending.Verifier
		if clientID == "" || verifier == "" {
			_, _ = fmt.Fprintln(stderr, "difflo auth libtv-login: incomplete pending oauth session")
			return 1
		}
		if pending.ClientSecret != "" {
			clientSecret = vault.NewSecretString(pending.ClientSecret)
		}
		tokenEndpoint = strings.TrimSpace(pending.TokenEndpoint)
		resource = strings.TrimSpace(pending.Resource)
		if p.endpoint != "" || tokenEndpoint == "" {
			endpoint := firstNonEmptyAuth(p.endpoint, pending.Endpoint, cfg.Providers[libtv.ProviderName].Endpoint, defaultLibTVEndpointURL())
			if err := validateOAuthEndpointURL(endpoint); err != nil {
				_, _ = fmt.Fprintf(stderr, "difflo auth libtv-login: %s\n", scrubSecrets(err.Error(), secrets...))
				return 2
			}
			meta, discErr := discoverLibTVMetadata(ctx, oauth, endpoint)
			if discErr != nil {
				_, _ = fmt.Fprintf(stderr, "difflo auth libtv-login discovery error: %s\n", scrubSecrets(discErr.Error(), secrets...))
				return 1
			}
			tokenEndpoint = meta.TokenEndpoint
			resource = firstNonEmptyAuth(meta.Resource, resource)
		}
	}

	bundle, err := oauth.ExchangeCodeWithResource(ctx, tokenEndpoint, clientID, clientSecret, code, redirectURI, vault.NewSecretString(verifier), resource)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth libtv-login token exchange error: %s\n", scrubSecrets(err.Error(), secrets...))
		return 1
	}
	secrets = append(secrets, bundle.AccessToken.Expose(), bundle.RefreshToken.Expose())
	if err := oauth.SaveTokenBundle(p.accountID, bundle); err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth libtv-login save error: %s\n", scrubSecrets(err.Error(), secrets...))
		return 1
	}
	_ = fv.Delete(libtvPendingKeyPrefix + p.accountID)

	var expiresPtr *time.Time
	if !bundle.ExpiresAt.IsZero() {
		exp := bundle.ExpiresAt.UTC()
		expiresPtr = &exp
	}
	return writeAuthJSON(stdout, stderr, libtvLoginCompleteOutput{
		Status:    "authenticated",
		AccountID: p.accountID,
		VaultKey:  libtvOAuthKeyPrefix + p.accountID,
		ClientID:  clientID,
		TokenType: bundle.TokenType,
		Scope:     bundle.Scope,
		ExpiresAt: expiresPtr,
	}, secrets...)
}

func validateOAuthEndpointURL(rawURL string) error {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || parsed.Host == "" {
		return fmt.Errorf("invalid oauth endpoint URL")
	}
	switch strings.ToLower(parsed.Scheme) {
	case "https":
		return nil
	case "http":
		if isLoopbackHost(parsed.Hostname()) {
			return nil
		}
		return fmt.Errorf("plaintext http oauth endpoint is only allowed on loopback hosts")
	default:
		return fmt.Errorf("unsupported oauth endpoint scheme %q", parsed.Scheme)
	}
}

func validateCallbackOrRedirectURL(rawURL string) (*url.URL, error) {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || parsed.Scheme == "" || parsed.Fragment != "" {
		return nil, fmt.Errorf("invalid redirect or callback URI")
	}
	switch strings.ToLower(parsed.Scheme) {
	case "https":
		if parsed.Host == "" {
			return nil, fmt.Errorf("https redirect URI requires host")
		}
	case "http":
		if parsed.Host == "" || !isLoopbackHost(parsed.Hostname()) {
			return nil, fmt.Errorf("http redirect URI is only allowed on loopback hosts")
		}
	}
	return parsed, nil
}

func sameRedirectTarget(a, b string) bool {
	pa, errA := url.Parse(a)
	pb, errB := url.Parse(b)
	return errA == nil && errB == nil &&
		strings.EqualFold(pa.Scheme, pb.Scheme) &&
		strings.EqualFold(pa.Host, pb.Host) &&
		pa.Path == pb.Path
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func constantTimeStateEqual(a, b string) bool {
	return len(a) > 0 && subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func discoverLibTVMetadata(ctx context.Context, oauth *libtv.OAuthClient, rawEndpoint string) (libtv.AuthServerMetadata, error) {
	return oauth.DiscoverMetadata(ctx, strings.TrimSpace(rawEndpoint))
}

func loadLibTVPendingSession(fv *vault.FileVault, accountID string) (libtvPendingSession, bool) {
	secret, err := fv.Get(libtvPendingKeyPrefix + accountID)
	if err != nil {
		return libtvPendingSession{}, false
	}
	var pending libtvPendingSession
	if err := json.Unmarshal([]byte(secret.Expose()), &pending); err != nil {
		return libtvPendingSession{}, false
	}
	return pending, true
}

func generateOAuthState() (string, error) {
	buf := make([]byte, 16)
	if _, err := io.ReadFull(rand.Reader, buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}
