package provider

import (
	"context"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/shopspring/decimal"

	"exchange-rate-service/internal/domain"
)

const (
	maxAwesomeResponseBytes = 1 << 20 // 1 MiB

	// PostgreSQL NUMERIC limits without a declared precision or scale.
	maxNumericScale         = 16_383
	maxNumericIntegerDigits = 131_072
)

type AwesomeAPIClient struct {
	baseURL    string
	apiKey     string
	httpClient *http.Client
}

func NewAwesomeAPIClient(baseURL string, timeout time.Duration, apiKey string) *AwesomeAPIClient {
	return &AwesomeAPIClient{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		apiKey:  strings.TrimSpace(apiKey),
		httpClient: &http.Client{
			Timeout: timeout,
			// Keep the API key on the configured endpoint.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

type awesomeQuote struct {
	Base  string `json:"code"`
	Quote string `json:"codein"`
	Bid   string `json:"bid"`
	Ask   string `json:"ask"`
}

func (c *AwesomeAPIClient) GetRate(ctx context.Context, pair domain.CurrencyPair) (decimal.Decimal, error) {
	endpoint := c.baseURL + "/json/last/" + url.PathEscape(pair.Base+"-"+pair.Quote)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return decimal.Zero, &Error{Message: "build request", Err: err}
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "exchange-rate-service/1.0")
	if c.apiKey != "" {
		req.Header.Set("x-api-key", c.apiKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return decimal.Zero, &Error{Temporary: ctx.Err() == nil, Message: "request failed", Err: err}
	}
	defer func() { _ = resp.Body.Close() }()

	if status := resp.StatusCode; status != http.StatusOK {
		temporary := status == http.StatusTooManyRequests || status == http.StatusRequestTimeout || status >= 500
		return decimal.Zero, &Error{Temporary: temporary, StatusCode: status, Message: http.StatusText(status)}
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxAwesomeResponseBytes+1))
	if err != nil {
		return decimal.Zero, &Error{Temporary: ctx.Err() == nil, Message: "read response body", Err: err}
	}
	if len(body) > maxAwesomeResponseBytes {
		return decimal.Zero, &Error{Message: "response body exceeds size limit"}
	}

	var quotes map[string]awesomeQuote
	if err := json.Unmarshal(body, &quotes); err != nil {
		return decimal.Zero, &Error{Message: "decode response JSON", Err: err}
	}
	quote, ok := quotes[pair.Base+pair.Quote]
	if !ok || quote.Base != pair.Base || quote.Quote != pair.Quote {
		return decimal.Zero, &Error{Message: "missing or mismatched currency pair"}
	}
	return quote.midpoint()
}

func (q awesomeQuote) midpoint() (decimal.Decimal, error) {
	bid, ok := parsePrice(q.Bid)
	if !ok {
		return decimal.Zero, &Error{Message: "invalid bid"}
	}
	ask, ok := parsePrice(q.Ask)
	if !ok {
		return decimal.Zero, &Error{Message: "invalid ask"}
	}
	if bid.GreaterThan(ask) {
		return decimal.Zero, &Error{Message: "bid exceeds ask"}
	}

	// Multiplying by 0.5 is exact. Keep the extra decimal place only when needed.
	sum := bid.Add(ask)
	mid := sum.Mul(decimal.New(5, -1))
	if atQuoteScale := mid.Truncate(-sum.Exponent()); atQuoteScale.Equal(mid) {
		return atQuoteScale, nil
	}
	// A stored price must also fit decimal.Scan when we read price::text back.
	if int(mid.Exponent()) < -min(maxNumericScale, decimal.MaxDecodeExponent) {
		return decimal.Zero, &Error{Message: "midpoint exceeds supported decimal scale"}
	}
	return mid, nil
}

func parsePrice(raw string) (decimal.Decimal, bool) {
	price, err := decimal.NewFromString(raw)
	// Extreme exponents can cause large allocations when comparing or adding decimals.
	return price, err == nil && price.IsPositive() && price.Exponent() >= -maxNumericScale &&
		int64(price.NumDigits())+int64(price.Exponent()) <= maxNumericIntegerDigits
}
