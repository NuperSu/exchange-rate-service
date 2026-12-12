package domain

import (
	"errors"
	"testing"
)

func TestCurrencyValidatorParse(t *testing.T) {
	v := NewCurrencyValidator([]string{"USD", "EUR", "MXN"})

	tests := []struct {
		name    string
		input   string
		want    CurrencyPair
		wantErr error
	}{
		{
			name:  "valid uppercase",
			input: "EUR/MXN",
			want:  CurrencyPair{Base: "EUR", Quote: "MXN"},
		},
		{
			name:  "valid lowercase with spaces",
			input: " usd / mxn ",
			want:  CurrencyPair{Base: "USD", Quote: "MXN"},
		},
		{
			name:    "empty string",
			input:   "",
			wantErr: ErrInvalidCurrencyPair,
		},
		{
			name:    "missing slash",
			input:   "EURMXN",
			wantErr: ErrInvalidCurrencyPair,
		},
		{
			name:    "too many slashes",
			input:   "EUR/MXN/USD",
			wantErr: ErrInvalidCurrencyPair,
		},
		{
			name:    "same currency",
			input:   "EUR/EUR",
			wantErr: ErrInvalidCurrencyPair,
		},
		{
			name:    "non-ASCII long s uppercases to ASCII S",
			input:   "UſD/EUR",
			wantErr: ErrInvalidCurrencyPair,
		},
		{
			name:    "non-alpha currency",
			input:   "EU1/MXN",
			wantErr: ErrInvalidCurrencyPair,
		},
		{
			name:    "unsupported base",
			input:   "GBP/MXN",
			wantErr: ErrUnsupportedCurrency,
		},
		{
			name:    "unsupported quote",
			input:   "EUR/JPY",
			wantErr: ErrUnsupportedCurrency,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := v.Parse(tc.input)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("Parse(%q) error = %v, want %v", tc.input, err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Parse(%q) unexpected error: %v", tc.input, err)
			}
			if got != tc.want {
				t.Errorf("Parse(%q) = %+v, want %+v", tc.input, got, tc.want)
			}
		})
	}
}
