package domain

import (
	"fmt"
	"slices"
	"strings"
)

// CurrencyPair represents a validated, normalized directed currency pair (e.g., EUR/MXN).
type CurrencyPair struct {
	Base  string
	Quote string
}

// String returns the canonical "BASE/QUOTE" format.
func (p CurrencyPair) String() string {
	return p.Base + "/" + p.Quote
}

// CurrencyValidator parses and validates currency pairs against a configured allowlist.
type CurrencyValidator struct {
	supported []string
}

// NormalizeCurrencyCode trims, uppercases, and validates a 3-letter ASCII ISO-4217 currency code.
func NormalizeCurrencyCode(raw string) (string, bool) {
	code := strings.TrimSpace(raw)
	if len(code) != 3 {
		return "", false
	}
	for i := range len(code) {
		c := code[i]
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z') {
			return "", false
		}
	}
	return strings.ToUpper(code), true
}

// NormalizeCurrencies validates, normalizes, and deduplicates a slice of ISO-4217 currency codes.
func NormalizeCurrencies(raw []string) ([]string, error) {
	normalized := make([]string, len(raw))
	for i, item := range raw {
		code, ok := NormalizeCurrencyCode(item)
		if !ok {
			return nil, fmt.Errorf("invalid currency code %q: must be 3 ASCII letters", item)
		}
		normalized[i] = code
	}
	slices.Sort(normalized)
	return slices.Compact(normalized), nil
}

// NewCurrencyValidator takes the normalized allowlist from NormalizeCurrencies.
func NewCurrencyValidator(currencies []string) *CurrencyValidator {
	return &CurrencyValidator{supported: slices.Clone(currencies)}
}

// Supported returns a copy of the enabled currency codes.
func (v *CurrencyValidator) Supported() []string {
	return slices.Clone(v.supported)
}

// ParseCurrencyPair validates syntax and normalizes a raw pair string like "eur/mxn" into "EUR/MXN"
// without checking an allowlist.
func ParseCurrencyPair(raw string) (CurrencyPair, error) {
	rawBase, rawQuote, ok := strings.Cut(raw, "/")
	if !ok {
		return CurrencyPair{}, fmt.Errorf("%w: expected BASE/QUOTE format (e.g., EUR/MXN)", ErrInvalidCurrencyPair)
	}

	base, baseOK := NormalizeCurrencyCode(rawBase)
	quote, quoteOK := NormalizeCurrencyCode(rawQuote)
	if !baseOK || !quoteOK {
		return CurrencyPair{}, fmt.Errorf("%w: currency codes must be 3 ASCII letters", ErrInvalidCurrencyPair)
	}
	if base == quote {
		return CurrencyPair{}, fmt.Errorf("%w: base and quote currencies must differ", ErrInvalidCurrencyPair)
	}

	return CurrencyPair{Base: base, Quote: quote}, nil
}

// Parse validates and normalizes a raw pair string like "eur/mxn" into "EUR/MXN" against the allowlist.
func (v *CurrencyValidator) Parse(raw string) (CurrencyPair, error) {
	pair, err := ParseCurrencyPair(raw)
	if err != nil {
		return CurrencyPair{}, err
	}

	for _, code := range []string{pair.Base, pair.Quote} {
		if !slices.Contains(v.supported, code) {
			return CurrencyPair{}, fmt.Errorf("%w: %s is not supported (allowed: %s)", ErrUnsupportedCurrency, code, strings.Join(v.supported, ", "))
		}
	}
	return pair, nil
}
