package rotation

import "testing"

func TestGuessLogTypeHandlesRotatedNames(t *testing.T) {
	tests := map[string]string{
		"system.log":                      "system",
		"ext_api_20260415_010203.log":     "ext_api",
		"grpc_access_20260415_010203.log": "grpc_access",
		"kafka_recv_20260415_010203.log":  "kafka_recv",
		"unknown.log":                     "root",
	}

	for filename, want := range tests {
		if got := GuessLogType(filename); got != want {
			t.Fatalf("GuessLogType(%q) = %q, want %q", filename, got, want)
		}
	}
}
