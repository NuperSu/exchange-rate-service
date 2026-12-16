package domain

import (
	"testing"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

func TestParseSupportedPair(t *testing.T) {
	supported := []string{"USD", "EUR", "MXN"}
	for input, want := range map[string]CurrencyPair{"EUR/MXN": {"EUR", "MXN"}, " usd / mxn ": {"USD", "MXN"}} {
		got, err := ParseSupportedPair(input, supported)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	for want, inputs := range map[error][]string{
		ErrInvalidCurrencyPair: {"eur/EUR", "", "EURMXN", "EUR/", "/MXN", "EUR/MXN/USD", "EUR/EUR", "UſD/EUR", "EU1/MXN"},
		ErrUnsupportedCurrency: {"GBP/MXN", "EUR/JPY"},
	} {
		for _, input := range inputs {
			_, err := ParseSupportedPair(input, supported)
			require.ErrorIs(t, err, want, input)
		}
	}
}

func TestFormatPrice(t *testing.T) {
	for input, want := range map[string]string{
		"21.4500": "21.4500", "0.00005441700": "0.00005441700", "100": "100",
		"1e3": "1000", "0.0000": "0.0000", "1e-8": "0.00000001",
	} {
		require.Equal(t, want, FormatPrice(decimal.RequireFromString(input)), input)
	}
}
