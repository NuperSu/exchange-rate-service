package domain

import (
	"fmt"
	"sort"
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
	supported     map[string]struct{}
	supportedList []string
}

// NormalizeCurrencyCode trims, uppercases, and validates a 3-letter ASCII ISO-4217 currency code.
func NormalizeCurrencyCode(raw string) (string, bool) {
	code := strings.ToUpper(strings.TrimSpace(raw))
	if !isAlpha3(code) {
		return "", false
	}
	return code, true
}

// NormalizeCurrencies validates, normalizes, and deduplicates a slice of ISO-4217 currency codes.
func NormalizeCurrencies(raw []string) ([]string, error) {
	seen := make(map[string]struct{}, len(raw))
	normalized := make([]string, 0, len(raw))
	for _, item := range raw {
		code, ok := NormalizeCurrencyCode(item)
		if !ok {
			return nil, fmt.Errorf("invalid currency code %q: must be 3 ASCII letters", item)
		}
		if _, dup := seen[code]; !dup {
			seen[code] = struct{}{}
			normalized = append(normalized, code)
		}
	}
	return normalized, nil
}

// NewCurrencyValidator builds a validator for the given ISO-4217 currency codes.
func NewCurrencyValidator(currencies []string) *CurrencyValidator {
	supported := make(map[string]struct{}, len(currencies))
	list := make([]string, 0, len(currencies))
	for _, c := range currencies {
		code, ok := NormalizeCurrencyCode(c)
		if !ok {
			continue
		}
		if _, exists := supported[code]; !exists {
			supported[code] = struct{}{}
			list = append(list, code)
		}
	}
	sort.Strings(list)
	return &CurrencyValidator{
		supported:     supported,
		supportedList: list,
	}
}

// Supported returns a sorted copy of the enabled currency codes.
func (v *CurrencyValidator) Supported() []string {
	out := make([]string, len(v.supportedList))
	copy(out, v.supportedList)
	return out
}

// Parse validates and normalizes a raw pair string like "eur/mxn" into "EUR/MXN".
func (v *CurrencyValidator) Parse(raw string) (CurrencyPair, error) {
	trimmed := strings.TrimSpace(raw)
	parts := strings.Split(trimmed, "/")
	if len(parts) != 2 {
		return CurrencyPair{}, fmt.Errorf("%w: expected BASE/QUOTE format (e.g., EUR/MXN)", ErrInvalidCurrencyPair)
	}

	base := strings.ToUpper(strings.TrimSpace(parts[0]))
	quote := strings.ToUpper(strings.TrimSpace(parts[1]))

	if !isAlpha3(base) || !isAlpha3(quote) {
		return CurrencyPair{}, fmt.Errorf("%w: currency codes must be 3 ASCII letters", ErrInvalidCurrencyPair)
	}
	if base == quote {
		return CurrencyPair{}, fmt.Errorf("%w: base and quote currencies must differ", ErrInvalidCurrencyPair)
	}

	if _, ok := v.supported[base]; !ok {
		return CurrencyPair{}, fmt.Errorf("%w: %s is not supported (allowed: %s)", ErrUnsupportedCurrency, base, strings.Join(v.supportedList, ", "))
	}
	if _, ok := v.supported[quote]; !ok {
		return CurrencyPair{}, fmt.Errorf("%w: %s is not supported (allowed: %s)", ErrUnsupportedCurrency, quote, strings.Join(v.supportedList, ", "))
	}

	return CurrencyPair{Base: base, Quote: quote}, nil
}

func isAlpha3(code string) bool {
	if len(code) != 3 {
		return false
	}
	for i := 0; i < 3; i++ {
		if code[i] < 'A' || code[i] > 'Z' {
			return false
		}
	}
	return true
}
