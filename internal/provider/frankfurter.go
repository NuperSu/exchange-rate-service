package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/shopspring/decimal"
)

const maxResponseBytes = 1 << 20 // 1 MiB

// FrankfurterClient fetches exchange rates from the Frankfurter API (https://api.frankfurter.dev).
type FrankfurterClient struct {
	baseURL    string
	httpClient *http.Client
}

// NewFrankfurterClient creates a Frankfurter API client with an explicit request timeout.
func NewFrankfurterClient(baseURL string, timeout time.Duration) *FrankfurterClient {
	return &FrankfurterClient{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		httpClient: &http.Client{
			Timeout: timeout,
		},
	}
}

type frankfurterRateResponse struct {
	Date  string      `json:"date"`
	Base  string      `json:"base"`
	Quote string      `json:"quote"`
	Rate  json.Number `json:"rate"`
}

// GetRate queries GET /v2/rate/{base}/{quote} and parses the exact decimal rate without float64 precision loss.
func (c *FrankfurterClient) GetRate(ctx context.Context, base, quote string) (decimal.Decimal, error) {
	base = strings.ToUpper(strings.TrimSpace(base))
	quote = strings.ToUpper(strings.TrimSpace(quote))

	endpoint := fmt.Sprintf(
		"%s/v2/rate/%s/%s",
		c.baseURL,
		url.PathEscape(base),
		url.PathEscape(quote),
	)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return decimal.Zero, &Error{
			Temporary: false,
			Message:   "build request",
			Err:       err,
		}
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "exchange-rate-service/1.0")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		// Context cancellation by caller is not retried; timeouts and transport errors are retryable.
		temporary := ctx.Err() == nil
		return decimal.Zero, &Error{
			Temporary: temporary,
			Message:   "request failed",
			Err:       err,
		}
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBytes))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		temporary := resp.StatusCode == http.StatusTooManyRequests ||
			resp.StatusCode == http.StatusRequestTimeout ||
			resp.StatusCode >= 500
		return decimal.Zero, &Error{
			Temporary:  temporary,
			StatusCode: resp.StatusCode,
			Message:    http.StatusText(resp.StatusCode),
		}
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return decimal.Zero, &Error{Temporary: ctx.Err() == nil, Message: "read response body", Err: err}
	}
	if len(body) > maxResponseBytes {
		return decimal.Zero, &Error{Message: "response body exceeds size limit"}
	}
	var payload frankfurterRateResponse
	if err := json.Unmarshal(body, &payload); err != nil {
		return decimal.Zero, &Error{Message: "decode response json", Err: err}
	}

	if payload.Base != "" && !strings.EqualFold(payload.Base, base) {
		return decimal.Zero, &Error{
			Temporary: false,
			Message:   fmt.Sprintf("unexpected base currency %q (want %q)", payload.Base, base),
		}
	}
	if payload.Quote != "" && !strings.EqualFold(payload.Quote, quote) {
		return decimal.Zero, &Error{
			Temporary: false,
			Message:   fmt.Sprintf("unexpected quote currency %q (want %q)", payload.Quote, quote),
		}
	}

	rateStr := strings.TrimSpace(payload.Rate.String())
	if rateStr == "" {
		return decimal.Zero, &Error{
			Temporary: false,
			Message:   "missing rate field in response",
		}
	}

	rate, err := decimal.NewFromString(rateStr)
	if err != nil {
		return decimal.Zero, &Error{
			Temporary: false,
			Message:   fmt.Sprintf("invalid decimal rate %q", rateStr),
			Err:       err,
		}
	}
	// Check PostgreSQL NUMERIC limits before expanding scientific notation.
	if rate.Exponent() < -16383 || int64(rate.NumDigits())+int64(rate.Exponent()) > 131072 {
		return decimal.Zero, &Error{Message: "rate exceeds PostgreSQL numeric range"}
	}
	if !rate.IsPositive() {
		return decimal.Zero, &Error{
			Temporary: false,
			Message:   fmt.Sprintf("non-positive rate %s", rate.String()),
		}
	}

	return rate, nil
}
