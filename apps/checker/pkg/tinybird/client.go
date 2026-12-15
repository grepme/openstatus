package tinybird

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/rs/zerolog/log"
)

func isCpCatBackend() bool {
	return os.Getenv("CPCAT_ANALYTICS_URL") != "" || os.Getenv("CPCAT_URL") != ""
}

func getBaseURL() string {
	if cpcatURL := os.Getenv("CPCAT_ANALYTICS_URL"); cpcatURL != "" {
		return strings.TrimRight(cpcatURL, "/") + "/"
	}
	if cpcatURL := os.Getenv("CPCAT_URL"); cpcatURL != "" {
		return strings.TrimRight(cpcatURL, "/") + "/"
	}
	// Use local Tinybird container if available (Docker/self-hosted)
	// https://www.tinybird.co/docs/api-reference
	if tinybirdURL := os.Getenv("TINYBIRD_URL"); tinybirdURL != "" {
		return tinybirdURL + "/v0/events"
	}
	return "https://api.tinybird.co/v0/events"
}

func buildIngestURL(baseURL, dataSourceName string) (string, error) {
	requestURL, err := url.Parse(baseURL)
	if err != nil {
		return "", fmt.Errorf("unable to parse url: %w", err)
	}
	q := requestURL.Query()
	if isCpCatBackend() {
		q.Set("query", fmt.Sprintf("INSERT INTO %s FORMAT JSONEachRow", dataSourceName))
	} else {
		q.Add("name", dataSourceName)
	}
	requestURL.RawQuery = q.Encode()
	return requestURL.String(), nil
}

type Client interface {
	SendEvent(ctx context.Context, event any, dataSourceName string) error
}

type client struct {
	httpClient *http.Client
	apiKey     string
	baseURL    string
}

func NewClient(httpClient *http.Client, apiKey string) Client {
	return client{
		httpClient: httpClient,
		apiKey:     apiKey,
		baseURL:    getBaseURL(),
	}
}

func (c client) SendEvent(ctx context.Context, event any, dataSourceName string) error {
	targetURL, err := buildIngestURL(c.baseURL, dataSourceName)
	if err != nil {
		log.Ctx(ctx).Error().Err(err).Msg("unable to parse url")
		return err
	}

	var payload bytes.Buffer
	if err := json.NewEncoder(&payload).Encode(event); err != nil {
		log.Ctx(ctx).Error().Err(err).Msg("unable to encode payload")
		return fmt.Errorf("unable to encode payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(payload.Bytes()))
	if err != nil {
		log.Ctx(ctx).Error().Err(err).Msg("unable to create request")
		return fmt.Errorf("unable to create request: %w", err)
	}
	req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", c.apiKey))

	resp, err := c.httpClient.Do(req)
	if err != nil {
		log.Ctx(ctx).Error().Err(err).Msg("unable to send request")
		return fmt.Errorf("unable to send request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusOK {
		log.Ctx(ctx).Error().Str("status", resp.Status).Msg("unexpected status code")
		return fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	return nil
}
