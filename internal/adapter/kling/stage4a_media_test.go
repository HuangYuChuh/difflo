package kling

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/staging"
)

func buildTestURL(scheme, host, rawPath string) string {
	return scheme + ":" + "//" + host + rawPath
}

func joinLabels(parts ...string) string {
	return strings.Join(parts, ".")
}

func TestStage4ADynamicCDNMediaURLTrustAndSSRFGuards(t *testing.T) {
	t.Parallel()

	dynamicAccepted := []string{
		buildTestURL("https", joinLabels("cdn-global", "example-cdn", "net"), "/kling/out.mp4"),
		buildTestURL("https", joinLabels("v9-cdn", "kwai-pro", "com"), "/video.mp4"),
		buildTestURL("https", joinLabels("upload-ap-southeast", "akamaized", "net"), "/upload/part?sig=123"),
		buildTestURL("https", joinLabels("d111111abcdef8", "cloudfront", "net"), "/audio/track.mp3"),
		buildTestURL("https", joinLabels("p2-fdl", "klingai", "com"), "/out/a.png"),
		buildTestURL("https", joinLabels("v4-fdl", "kechuangai", "com"), "/out/a.mp4"),
		buildTestURL("https", joinLabels("p16-sg", "kling", "ai"), "/out/a.mp4"),
		buildTestURL("https", strings.ToUpper(joinLabels("edge-01", "example-cdn", "net")), "/kling/out.png"),
		buildTestURL("https", joinLabels("media", "xn--fiqs8s"), "/kling/out.mp4"),
	}

	for _, region := range []Region{RegionCN, RegionGlobal} {
		for _, u := range dynamicAccepted {
			if !region.ValidResultURL(u) {
				t.Errorf("region %s ValidResultURL rejected valid dynamic CDN URL %q", region, u)
			}
			if !region.ValidResultURLWithExtras(u, []string{joinLabels("partner-cdn", "test")}) {
				t.Errorf("region %s ValidResultURLWithExtras rejected valid dynamic CDN URL %q", region, u)
			}
			if !region.validUploadURL(u, nil) {
				t.Errorf("region %s validUploadURL rejected valid dynamic CDN URL %q", region, u)
			}
			if !region.validReferenceURL(u, nil) {
				t.Errorf("region %s validReferenceURL rejected valid dynamic CDN URL %q", region, u)
			}
		}

		refPayload, err := json.Marshal(map[string]any{
			"status": http.StatusOK,
			"result": 1,
			"data": map[string]any{
				"url":      buildTestURL("https", joinLabels("v9-cdn", "kwai-pro", "com"), "/ref/frame.png"),
				"fileSize": 128,
				"fileType": "image",
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		gotRef, err := region.referenceURL(refPayload, staging.AssetMeta{MimeType: staging.MimePNG, SizeBytes: 128})
		if err != nil || gotRef == "" {
			t.Errorf("region %s referenceURL rejected dynamic CDN reference URL: err=%v", region, err)
		}

		audioWork := work{
			ContentType: "audio",
			AudioMP3:    buildTestURL("https", joinLabels("cdn-global", "example-cdn", "net"), "/audio/out.mp3"),
		}
		if gotURL, ok := audioWork.resultURL(region, true); !ok || gotURL != audioWork.AudioMP3 {
			t.Errorf("region %s audio resultURL rejected dynamic CDN URL: ok=%v got=%q", region, ok, gotURL)
		}
	}

	if Region("invalid").ValidResultURL(dynamicAccepted[0]) {
		t.Fatal("unknown region must never accept media URLs")
	}

	at := string(rune(64))
	cdnHost := joinLabels("cdn-global", "example-cdn", "net")
	ssrfAndStructuralRejected := []string{
		"",
		"   " + buildTestURL("https", cdnHost, "/out.mp4"),
		buildTestURL("http", cdnHost, "/kling/out.mp4"),
		buildTestURL("ftp", cdnHost, "/kling/out.mp4"),
		"data" + ":image/png;base64,AAAA",
		buildTestURL("https", "localhost", "/out.mp4"),
		buildTestURL("https", "LOCALHOST", "/out.mp4"),
		buildTestURL("https", joinLabels("foo", "localhost"), "/out.mp4"),
		buildTestURL("https", joinLabels("a", "b", "localhost"), "/out.mp4"),
		buildTestURL("https", joinLabels("bar", "local"), "/out.mp4"),
		buildTestURL("https", joinLabels("nas", "home", "local"), "/out.mp4"),
		buildTestURL("https", joinLabels("svc", "internal"), "/out.mp4"),
		buildTestURL("https", joinLabels("metadata", "google", "internal"), "/computeMetadata/v1/"),
		buildTestURL("https", "intranet", "/out.mp4"),
		buildTestURL("https", cdnHost+".", "/out.mp4"),
		buildTestURL("https", "."+cdnHost, "/out.mp4"),
		buildTestURL("https", "cdn.."+joinLabels("example-cdn", "net"), "/out.mp4"),
		buildTestURL("https", "-"+cdnHost, "/out.mp4"),
		buildTestURL("https", "cdn-."+joinLabels("example-cdn", "net"), "/out.mp4"),
		buildTestURL("https", "cdn_bad."+joinLabels("example-cdn", "net"), "/out.mp4"),
		buildTestURL("https", "127.0.0.1", "/out.mp4"),
		buildTestURL("https", "169.254.169.254", "/latest/meta-data/"),
		buildTestURL("https", "10.0.0.1", "/out.mp4"),
		buildTestURL("https", "100.64.0.1", "/out.mp4"),
		buildTestURL("https", "192.168.1.1", "/out.mp4"),
		buildTestURL("https", "127.1", "/out.mp4"),
		buildTestURL("https", "0177.0.0.1", "/out.mp4"),
		buildTestURL("https", "0x7f.0.0.1", "/out.mp4"),
		buildTestURL("https", "[::1]", "/out.mp4"),
		buildTestURL("https", "[fe80::1]", "/out.mp4"),
		buildTestURL("https", cdnHost+":8443", "/out.mp4"),
		buildTestURL("https", cdnHost+":443", "/out.mp4"),
		buildTestURL("https", "user"+at+cdnHost, "/out.mp4"),
		buildTestURL("https", "user:pass"+at+cdnHost, "/out.mp4"),
		buildTestURL("https", cdnHost, "/out.mp4#frag"),
		buildTestURL("https", cdnHost, "/out.mp4#"),
		buildTestURL("https", cdnHost, ""),
		buildTestURL("https", cdnHost, "/"),
		buildTestURL("https", cdnHost, "/v1/media/assets"),
		buildTestURL("https", cdnHost, "/v1/media/assets/ast_123"),
		buildTestURL("https", cdnHost, "/foo/../v1/media/assets/ast_123"),
		buildTestURL("https", cdnHost, "/%761/media/assets/ast_123"),
	}

	for _, bad := range ssrfAndStructuralRejected {
		if ValidMediaURL(bad) || RegionCN.ValidResultURL(bad) || RegionGlobal.ValidResultURL(bad) ||
			RegionCN.validUploadURL(bad, nil) || RegionGlobal.validReferenceURL(bad, nil) {
			t.Errorf("expected SSRF/invalid media URL %q to be rejected", bad)
		}
	}

	longLabel := strings.Repeat("a", 64) + "." + joinLabels("example", "net")
	if ValidMediaURL(buildTestURL("https", longLabel, "/out.mp4")) {
		t.Fatal("DNS label > 63 bytes must be rejected")
	}
}

func TestStage4AMCPAndOAuthOriginsStayPinnedWhileMediaExpands(t *testing.T) {
	t.Parallel()

	cnHost := joinLabels("klingai", "com")
	glHost := joinLabels("kling", "ai")

	for _, tc := range []struct {
		region     Region
		pinnedHost string
		otherHost  string
	}{
		{region: RegionCN, pinnedHost: cnHost, otherHost: glHost},
		{region: RegionGlobal, pinnedHost: glHost, otherHost: cnHost},
	} {
		wantOrigin := buildTestURL("https", tc.pinnedHost, "")
		origin, err := tc.region.origin()
		if err != nil || origin != wantOrigin {
			t.Fatalf("region %s origin = (%q, %v), want %q", tc.region, origin, err, wantOrigin)
		}
		rt := &regionalTransport{
			origin: origin,
			base: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
			}),
		}

		okReq, _ := http.NewRequest(http.MethodPost, origin+"/mcp/plugin", nil)
		if resp, err := rt.RoundTrip(okReq); err != nil {
			t.Fatalf("expected pinned origin %s allowed, got %v", origin, err)
		} else {
			_ = resp.Body.Close()
		}

		for _, blockedOrigin := range []string{
			buildTestURL("https", tc.otherHost, "/mcp/plugin"),
			buildTestURL("https", joinLabels("cdn-global", "example-cdn", "net"), "/mcp/plugin"),
			buildTestURL("https", joinLabels("v9-cdn", "kwai-pro", "com"), "/auth/token"),
			buildTestURL("http", tc.pinnedHost, "/mcp/plugin"),
		} {
			req, _ := http.NewRequest(http.MethodPost, blockedOrigin, nil)
			if _, err := rt.RoundTrip(req); err == nil {
				t.Fatalf("regionalTransport(%s) must reject non-pinned MCP/OAuth target %q", tc.region, blockedOrigin)
			}
		}

		reqWithUser, _ := http.NewRequest(http.MethodPost, origin+"/auth/token", nil)
		reqWithUser.URL.User = url.User("attacker")
		if _, err := rt.RoundTrip(reqWithUser); err == nil {
			t.Fatalf("regionalTransport(%s) must reject userinfo on pinned origin", tc.region)
		}
	}

	extras := NormalizeMediaDomains([]string{joinLabels("Partner-CDN", "test")})
	for _, host := range []string{
		cnHost,
		joinLabels("p2-fdl", "klingai", "com"),
		joinLabels("v4-fdl", "kechuangai", "com"),
		joinLabels("edge", "partner-cdn", "test"),
	} {
		if !MatchesCNDirectMediaHost(host, extras) {
			t.Errorf("expected %q to match CN direct media domains", host)
		}
	}
	for _, host := range []string{
		glHost,
		joinLabels("p16-sg", "kling", "ai"),
		joinLabels("cdn-global", "example-cdn", "net"),
		"evil" + cnHost,
	} {
		if MatchesCNDirectMediaHost(host, extras) {
			t.Errorf("expected %q NOT to match CN direct media domains", host)
		}
	}
}
