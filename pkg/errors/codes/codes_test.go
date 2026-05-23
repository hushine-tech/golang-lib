package codes

import "testing"

func TestConstants(t *testing.T) {
	if Unknown != 10000 {
		t.Errorf("Unknown = %d, want 10000", Unknown)
	}
	if InvalidParam != 10001 {
		t.Errorf("InvalidParam = %d, want 10001", InvalidParam)
	}
	if Timeout != 10002 {
		t.Errorf("Timeout = %d, want 10002", Timeout)
	}
	if Internal != 10003 {
		t.Errorf("Internal = %d, want 10003", Internal)
	}
	if NotFound != 10004 {
		t.Errorf("NotFound = %d, want 10004", NotFound)
	}
	if Unauthorized != 10005 {
		t.Errorf("Unauthorized = %d, want 10005", Unauthorized)
	}
	if Forbidden != 10006 {
		t.Errorf("Forbidden = %d, want 10006", Forbidden)
	}
}

func TestPrefix(t *testing.T) {
	tests := []struct {
		code int
		want int
	}{
		{10001, 10},
		{10999, 10},
		{55123, 55},
		{99000, 99},
		{11500, 11},
	}
	for _, tt := range tests {
		if got := Prefix(tt.code); got != tt.want {
			t.Errorf("Prefix(%d) = %d, want %d", tt.code, got, tt.want)
		}
	}
}

func TestText(t *testing.T) {
	if got := Text(Unknown); got != "Unknown" {
		t.Errorf("Text(Unknown) = %q, want Unknown", got)
	}
	if got := Text(InvalidParam); got != "InvalidParam" {
		t.Errorf("Text(InvalidParam) = %q, want InvalidParam", got)
	}
	if got := Text(Internal); got != "Internal" {
		t.Errorf("Text(Internal) = %q, want Internal", got)
	}
	// Non-library code returns ""
	if got := Text(55001); got != "" {
		t.Errorf("Text(55001) = %q, want empty", got)
	}
	if got := Text(99999); got != "" {
		t.Errorf("Text(99999) = %q, want empty", got)
	}
}

func TestNoDuplicateValues(t *testing.T) {
	allCodes := []int{Unknown, InvalidParam, Timeout, Internal, NotFound, Unauthorized, Forbidden}
	seen := map[int]bool{}
	for _, c := range allCodes {
		if seen[c] {
			t.Errorf("duplicate code value: %d", c)
		}
		seen[c] = true
	}
}
