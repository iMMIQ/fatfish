package billing

import (
	"bytes"
	"cmp"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/gjson"

	"github.com/iMMIQ/fatfish/internal/store"
)

var bqTableIdentRe = regexp.MustCompile(`^[a-zA-Z0-9_-]+\.[a-zA-Z0-9_-]+\.[a-zA-Z0-9_-]+$`)

type serviceAccountKey struct {
	ClientEmail string `json:"client_email"`
	PrivateKey  string `json:"private_key"`
	TokenURI    string `json:"token_uri"`
	ProjectID   string `json:"project_id"`
}

func (s *Service) isBigQueryConfigured() bool {
	s.mu.RLock()
	bq := s.cfg.BigQuery
	s.mu.RUnlock()
	return bq.Enabled && strings.TrimSpace(bq.CredentialsFile) != "" && strings.TrimSpace(bq.Table) != ""
}

func parseRSAPrivateKeyPEM(pemStr string) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode([]byte(pemStr))
	if block == nil {
		return nil, errors.New("bigquery: invalid private_key PEM")
	}
	if k, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		if rk, ok := k.(*rsa.PrivateKey); ok {
			return rk, nil
		}
		return nil, errors.New("bigquery: private_key is not RSA")
	}
	return x509.ParsePKCS1PrivateKey(block.Bytes)
}

func (s *Service) gcpAccessToken(ctx context.Context, sa serviceAccountKey) (string, error) {
	now := time.Now()
	s.tokMu.Lock()
	if s.gcpToken != "" && now.Before(s.gcpTokenExp) {
		tok := s.gcpToken
		s.tokMu.Unlock()
		return tok, nil
	}
	s.tokMu.Unlock()

	priv, err := parseRSAPrivateKeyPEM(sa.PrivateKey)
	if err != nil {
		return "", err
	}
	s.mu.RLock()
	tokURL := cmp.Or(strings.TrimSpace(sa.TokenURI), s.oauthURL)
	if strings.Contains(s.oauthURL, "127.0.0.1") || strings.Contains(s.oauthURL, "localhost") {
		tokURL = s.oauthURL
	}
	cli := s.httpCli
	s.mu.RUnlock()

	hdr, _ := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT"})
	claims, _ := json.Marshal(map[string]any{
		"iss":   sa.ClientEmail,
		"scope": "https://www.googleapis.com/auth/bigquery.readonly",
		"aud":   tokURL,
		"iat":   now.Unix(),
		"exp":   now.Add(55 * time.Minute).Unix(),
	})
	signingInput := base64.RawURLEncoding.EncodeToString(hdr) + "." + base64.RawURLEncoding.EncodeToString(claims)
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, digest[:])
	if err != nil {
		return "", err
	}
	assertion := signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)

	form := url.Values{
		"grant_type": {"urn:ietf:params:oauth:grant-type:jwt-bearer"},
		"assertion":  {assertion},
	}
	reqCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, tokURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := cli.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("bigquery oauth HTTP %d", resp.StatusCode)
	}
	tok := gjson.GetBytes(raw, "access_token").String()
	expSec := max(gjson.GetBytes(raw, "expires_in").Int(), 300)
	if tok == "" {
		return "", errors.New("bigquery oauth empty access_token")
	}
	s.tokMu.Lock()
	s.gcpToken = tok
	s.gcpTokenExp = now.Add(time.Duration(expSec-120) * time.Second)
	s.tokMu.Unlock()
	return tok, nil
}

// SyncBigQuery fetches the current calendar month's official Google Cloud net billing data
// from a configured BigQuery Billing Export table (strictly read-only, zero SDK deps).
func (s *Service) SyncBigQuery(ctx context.Context) error {
	s.mu.RLock()
	bq := s.cfg.BigQuery
	bqBase := s.bqBaseURL
	loc := s.loc
	cli := s.httpCli
	s.mu.RUnlock()

	now := time.Now().In(loc)
	monthKey := now.Format("2006-01")
	invoiceMonth := now.Format("200601")

	saveErr := func(err error) error {
		_ = s.store.SaveBillingSnapshot(ctx, store.BillingSnapshot{
			Provider: "gcp_bigquery", PeriodKey: monthKey, ErrorText: err.Error(), FetchedAt: now.UnixMilli(),
		})
		return err
	}
	if !bqTableIdentRe.MatchString(strings.TrimSpace(bq.Table)) {
		return saveErr(errors.New("bigquery: invalid table identifier (expected project.dataset.table)"))
	}
	saRaw, err := os.ReadFile(strings.TrimSpace(bq.CredentialsFile))
	if err != nil {
		return saveErr(fmt.Errorf("bigquery: read credentials: %w", err))
	}
	var sa serviceAccountKey
	if err := json.Unmarshal(saRaw, &sa); err != nil {
		return saveErr(fmt.Errorf("bigquery: parse credentials: %w", err))
	}
	projectID := cmp.Or(strings.TrimSpace(bq.ProjectID), strings.TrimSpace(sa.ProjectID))
	if projectID == "" {
		return saveErr(errors.New("bigquery: project_id is required"))
	}
	tok, err := s.gcpAccessToken(ctx, sa)
	if err != nil {
		return saveErr(err)
	}

	sql := fmt.Sprintf(
		"SELECT service.description AS svc, sku.description AS sku, currency, "+
			"SUM(cost) AS gross_cost, "+
			"SUM(IFNULL((SELECT SUM(c.amount) FROM UNNEST(credits) c), 0)) AS credits "+
			"FROM `%s` WHERE invoice.month = '%s' AND cost_type = 'regular' "+
			"GROUP BY svc, sku, currency ORDER BY gross_cost DESC LIMIT 20",
		strings.TrimSpace(bq.Table), invoiceMonth,
	)
	reqBody := map[string]any{
		"query":        sql,
		"useLegacySql": false,
		"timeoutMs":    15000,
	}
	if l := strings.TrimSpace(bq.Location); l != "" {
		reqBody["location"] = l
	}
	payload, _ := json.Marshal(reqBody)
	qctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	endpoint := fmt.Sprintf("%s/projects/%s/queries", bqBase, url.PathEscape(projectID))
	req, err := http.NewRequestWithContext(qctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return saveErr(err)
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	resp, err := cli.Do(req)
	if err != nil {
		return saveErr(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return saveErr(fmt.Errorf("bigquery query HTTP %d", resp.StatusCode))
	}
	snap := BigQuerySnapshot{
		Month: monthKey, Currency: "USD", Configured: true, FetchedAt: now.In(loc).Format("01-02 15:04"),
	}
	for _, row := range gjson.GetBytes(raw, "rows").Array() {
		f := row.Get("f").Array()
		if len(f) < 5 {
			continue
		}
		svc := f[0].Get("v").String()
		sku := f[1].Get("v").String()
		if cur := f[2].Get("v").String(); cur != "" {
			snap.Currency = cur
		}
		gross, _ := strconv.ParseFloat(f[3].Get("v").String(), 64)
		cred, _ := strconv.ParseFloat(f[4].Get("v").String(), 64)
		net := gross + cred // credits are negative in GCP billing export
		snap.GrossCost += gross
		snap.Credits += cred
		snap.NetCost += net
		snap.TopSKUs = append(snap.TopSKUs, BigQuerySKUItem{
			Service: svc, SKU: sku, Cost: gross, Credits: cred, NetCost: net,
		})
	}
	b, _ := json.Marshal(snap)
	return s.store.SaveBillingSnapshot(ctx, store.BillingSnapshot{
		Provider: "gcp_bigquery", PeriodKey: monthKey, PayloadJSON: string(b), FetchedAt: now.UnixMilli(),
	})
}
