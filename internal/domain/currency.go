package domain

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// CurrencyPair lists the base currency first. EUR/MXN quotes pesos per euro.
type CurrencyPair struct {
	Base  string
	Quote string
}

func (p CurrencyPair) String() string {
	return p.Base + "/" + p.Quote
}

var currencyCode = regexp.MustCompile(`^[A-Za-z]{3}$`)

func normalizeCurrencyCode(raw string) (string, bool) {
	code := strings.TrimSpace(raw)
	// Check ASCII first because uppercasing can turn Unicode letters such as ſ into S.
	if !currencyCode.MatchString(code) {
		return "", false
	}
	return strings.ToUpper(code), true
}

// NormalizeCurrencies checks for three ASCII letters per code and returns sorted, unique uppercase codes.
func NormalizeCurrencies(raw []string) ([]string, error) {
	normalized := make([]string, len(raw))
	for i, item := range raw {
		code, ok := normalizeCurrencyCode(item)
		if !ok {
			return nil, fmt.Errorf("invalid currency code %q: must be 3 ASCII letters", item)
		}
		normalized[i] = code
	}
	slices.Sort(normalized)
	return slices.Compact(normalized), nil
}

// ParseCurrencyPair can read stored pairs even if the allowlist has changed.
func ParseCurrencyPair(raw string) (CurrencyPair, error) {
	rawBase, rawQuote, ok := strings.Cut(raw, "/")
	if !ok {
		return CurrencyPair{}, fmt.Errorf("%w: expected BASE/QUOTE format (e.g., EUR/MXN)", ErrInvalidCurrencyPair)
	}

	base, baseOK := normalizeCurrencyCode(rawBase)
	quote, quoteOK := normalizeCurrencyCode(rawQuote)
	if !baseOK || !quoteOK {
		return CurrencyPair{}, fmt.Errorf("%w: currency codes must be 3 ASCII letters", ErrInvalidCurrencyPair)
	}
	if base == quote {
		return CurrencyPair{}, fmt.Errorf("%w: base and quote currencies must differ", ErrInvalidCurrencyPair)
	}

	return CurrencyPair{Base: base, Quote: quote}, nil
}

// ParseSupportedPair checks a request against the normalized currency allowlist.
func ParseSupportedPair(raw string, supported []string) (CurrencyPair, error) {
	pair, err := ParseCurrencyPair(raw)
	if err != nil {
		return CurrencyPair{}, err
	}

	for _, code := range []string{pair.Base, pair.Quote} {
		if !slices.Contains(supported, code) {
			return CurrencyPair{}, fmt.Errorf("%w: %s is not supported (allowed: %s)", ErrUnsupportedCurrency, code, strings.Join(supported, ", "))
		}
	}
	return pair, nil
}
