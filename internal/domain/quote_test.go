package domain

import (
	"testing"

	"github.com/shopspring/decimal"
)

func TestFormatPrice(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{input: "21.4500", want: "21.4500"},
		{input: "0.00005441700", want: "0.00005441700"},
		{input: "100", want: "100"},
		{input: "1e3", want: "1000"},
		{input: "0.0000", want: "0.0000"},
		{input: "1e-8", want: "0.00000001"},
	}

	for _, tc := range tests {
		t.Run(tc.input, func(t *testing.T) {
			price := decimal.RequireFromString(tc.input)
			if got := FormatPrice(price); got != tc.want {
				t.Errorf("FormatPrice(%q) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}
