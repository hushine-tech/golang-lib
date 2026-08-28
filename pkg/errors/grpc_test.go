package errors

import (
	"encoding/json"
	stderrors "errors"
	"reflect"
	"testing"

	"github.com/hushine-tech/golang-lib/pkg/errors/codes"
	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestGRPCStatusRoundTripPreservesStructuredDetails(t *testing.T) {
	original := New(codes.InvalidParam, 400, "Python module 'google.cloud' is not available").WithDetails(map[string]string{
		"code":                    "STRATEGY_DEPENDENCY_UNAVAILABLE",
		"module":                  "google.cloud",
		"runtime_profile":         "platform-python-3.13",
		"runtime_profile_version": "1.0.0",
		"image_build_id":          "build-1",
		"message":                 "Python module 'google.cloud' is not available",
	})
	got := FromGRPCStatus(ToGRPCStatus(original))
	if !reflect.DeepEqual(got.Details, original.Details) {
		t.Fatalf("round-trip details = %#v, want %#v", got.Details, original.Details)
	}
	original.Details["module"] = "mutated"
	if got.Details["module"] != "google.cloud" {
		t.Fatalf("round-trip details share caller map: %#v", got.Details)
	}
}

func TestToGRPCStatusWithCodePreservesExplicitTransportCode(t *testing.T) {
	common := New(codes.InvalidParam, 400, "runtime profile mismatch").WithDetails(map[string]string{"code": "RUNTIME_DEPENDENCY_PROFILE_MISMATCH"})
	got := ToGRPCStatusWithCode(common, grpccodes.FailedPrecondition)
	if got.Code() != grpccodes.FailedPrecondition {
		t.Fatalf("gRPC code = %s, want FailedPrecondition", got.Code())
	}
	decoded := FromGRPCStatus(got)
	if decoded.Details["code"] != "RUNTIME_DEPENDENCY_PROFILE_MISMATCH" {
		t.Fatalf("decoded details = %#v", decoded.Details)
	}
}

func TestFromGRPCStatusErrorRoundTripPreservesExactTransportStatus(t *testing.T) {
	for _, code := range []grpccodes.Code{
		grpccodes.FailedPrecondition,
		grpccodes.PermissionDenied,
		grpccodes.Unavailable,
		grpccodes.ResourceExhausted,
	} {
		t.Run(code.String(), func(t *testing.T) {
			structured := ToGRPCStatusWithCode(
				New(codes.InvalidParam, 400, "structured transport failure").WithDetails(
					map[string]string{"reason": "round-trip"},
				),
				code,
			)
			decoded := FromGRPCStatus(structured)
			if got := status.Convert(decoded); !proto.Equal(got.Proto(), structured.Proto()) {
				t.Fatalf("structured status round trip = %v, want %v", got.Proto(), structured.Proto())
			}
			if got := ToGRPCStatus(decoded); !proto.Equal(got.Proto(), structured.Proto()) {
				t.Fatalf("structured CommonError re-encode = %v, want %v", got.Proto(), structured.Proto())
			}

			plain := status.New(code, "plain transport failure")
			fallback := FromGRPCStatus(plain)
			if got := status.Convert(fallback); !proto.Equal(got.Proto(), plain.Proto()) {
				t.Fatalf("fallback status round trip = %v, want %v", got.Proto(), plain.Proto())
			}
		})
	}
}

func TestDecodedCommonErrorRebuildsTransportStatusAfterVisibleMutation(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*CommonError)
	}{
		{
			name: "WithDetails",
			mutate: func(err *CommonError) {
				err.WithDetails(map[string]string{"reason": "enriched"})
			},
		},
		{
			name: "Message",
			mutate: func(err *CommonError) {
				err.Message = "current message"
			},
		},
		{
			name: "Code",
			mutate: func(err *CommonError) {
				err.Code = codes.Internal
			},
		},
		{
			name: "Details map",
			mutate: func(err *CommonError) {
				err.Details["reason"] = "direct mutation"
			},
		},
		{
			name: "Source",
			mutate: func(err *CommonError) {
				err.Source = "current-source"
			},
		},
		{
			name: "HTTPStatus",
			mutate: func(err *CommonError) {
				err.HTTPStatus = 409
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			origin := commonErrorStatusWithArbitraryDetail(t, grpccodes.FailedPrecondition)
			decoded := FromGRPCStatus(origin)
			test.mutate(decoded)

			got := status.Convert(decoded)
			if got.Code() != grpccodes.FailedPrecondition {
				t.Fatalf("transport code = %s, want FailedPrecondition", got.Code())
			}
			if got.Message() != decoded.Message {
				t.Fatalf("transport message = %q, want current %q", got.Message(), decoded.Message)
			}
			roundTrip := FromGRPCStatus(got)
			if roundTrip.Code != decoded.Code || roundTrip.Message != decoded.Message ||
				roundTrip.Source != decoded.Source || roundTrip.HTTPStatus != decoded.HTTPStatus ||
				!reflect.DeepEqual(roundTrip.Details, decoded.Details) {
				t.Fatalf("rebuilt CommonError = %#v, want current %#v", roundTrip, decoded)
			}
			if len(got.Details()) != 1 {
				t.Fatalf("rebuilt transport retained arbitrary origin details: %#v", got.Details())
			}
		})
	}
}

func TestDecodedCommonErrorShallowCopyDoesNotExposeStaleTransportStatus(t *testing.T) {
	origin := commonErrorStatusWithArbitraryDetail(t, grpccodes.PermissionDenied)
	decoded := FromGRPCStatus(origin)
	copy := *decoded
	copy.Message = "copy message"
	copy.Details = map[string]string{"reason": "copy"}

	copyStatus := status.Convert(&copy)
	if copyStatus.Code() != grpccodes.PermissionDenied || copyStatus.Message() != copy.Message {
		t.Fatalf("copy status = %v, want PermissionDenied with %q", copyStatus, copy.Message)
	}
	copyRoundTrip := FromGRPCStatus(copyStatus)
	if !reflect.DeepEqual(copyRoundTrip.Details, copy.Details) {
		t.Fatalf("copy status details = %#v, want %#v", copyRoundTrip.Details, copy.Details)
	}
	if got := status.Convert(decoded); !proto.Equal(got.Proto(), origin.Proto()) {
		t.Fatalf("copy mutation changed unchanged source status: got %v, want %v", got.Proto(), origin.Proto())
	}
}

func TestCommonErrorUnmarshalJSONClearsTransportStatusAndCause(t *testing.T) {
	decoded := FromGRPCStatus(commonErrorStatusWithArbitraryDetail(t, grpccodes.PermissionDenied))
	decoded.cause = stderrors.New("stale cause")
	replacement := New(codes.Internal, 503, "replacement").WithDetails(map[string]string{"reason": "json reuse"})
	data, err := json.Marshal(replacement)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, decoded); err != nil {
		t.Fatal(err)
	}

	if decoded.Unwrap() != nil {
		t.Fatalf("reused CommonError retained cause %v", decoded.Unwrap())
	}
	got := status.Convert(decoded)
	if got.Code() != grpccodes.Internal || got.Message() != replacement.Message {
		t.Fatalf("reused status = %v, want Internal with %q", got, replacement.Message)
	}
	roundTrip := FromGRPCStatus(got)
	if !reflect.DeepEqual(roundTrip.Details, replacement.Details) {
		t.Fatalf("reused status details = %#v, want %#v", roundTrip.Details, replacement.Details)
	}
}

func TestDecodedCommonErrorDoesNotExposeCachedTransportProto(t *testing.T) {
	origin := commonErrorStatusWithArbitraryDetail(t, grpccodes.ResourceExhausted)
	decoded := FromGRPCStatus(origin)
	first := decoded.GRPCStatus().Proto()
	first.Code = int32(grpccodes.Internal)
	first.Message = "mutated returned proto"
	first.Details = nil
	if got := decoded.GRPCStatus(); !proto.Equal(got.Proto(), origin.Proto()) {
		t.Fatalf("caller mutated cached transport status: got %v, want %v", got.Proto(), origin.Proto())
	}
}

func commonErrorStatusWithArbitraryDetail(t *testing.T, code grpccodes.Code) *status.Status {
	t.Helper()
	base := ToGRPCStatusWithCode(
		New(codes.InvalidParam, 400, "origin message").WithDetails(map[string]string{"reason": "origin"}),
		code,
	)
	withArbitraryDetail, err := base.WithDetails(wrapperspb.Int32(42))
	if err != nil {
		t.Fatal(err)
	}
	return withArbitraryDetail
}

func TestToGRPCStatus_KnownCodes(t *testing.T) {
	tests := []struct {
		code     int
		wantGRPC grpccodes.Code
	}{
		{codes.Internal, grpccodes.Internal},
		{codes.NotFound, grpccodes.NotFound},
		{codes.InvalidParam, grpccodes.InvalidArgument},
		{codes.Timeout, grpccodes.DeadlineExceeded},
		{codes.Unauthorized, grpccodes.Unauthenticated},
		{codes.Forbidden, grpccodes.PermissionDenied},
	}
	for _, tt := range tests {
		ce := New(tt.code, 500, "test")
		st := ToGRPCStatus(ce)
		if st.Code() != tt.wantGRPC {
			t.Errorf("ToGRPCStatus(code=%d): gRPC code = %v, want %v", tt.code, st.Code(), tt.wantGRPC)
		}
		if st.Message() != "test" {
			t.Errorf("message = %q, want test", st.Message())
		}
	}
}

func TestToGRPCStatus_UnknownCodeFallsBackToInternal(t *testing.T) {
	ce := New(55001, 500, "service error")
	st := ToGRPCStatus(ce)
	if st.Code() != grpccodes.Internal {
		t.Errorf("unknown code: gRPC code = %v, want Internal", st.Code())
	}
}

func TestToGRPCStatus_Nil(t *testing.T) {
	st := ToGRPCStatus(nil)
	if st.Code() != grpccodes.OK {
		t.Errorf("nil: gRPC code = %v, want OK", st.Code())
	}
}

func TestFromGRPCStatus_WithDetails(t *testing.T) {
	orig := &CommonError{
		Code:       codes.InvalidParam,
		Message:    "bad field",
		Source:     "svc-a",
		HTTPStatus: 400,
	}
	st := ToGRPCStatus(orig)
	got := FromGRPCStatus(st)

	if got.Code != orig.Code {
		t.Errorf("Code = %d, want %d", got.Code, orig.Code)
	}
	if got.Message != orig.Message {
		t.Errorf("Message = %q, want %q", got.Message, orig.Message)
	}
	if got.Source != orig.Source {
		t.Errorf("Source = %q, want %q", got.Source, orig.Source)
	}
	if got.HTTPStatus != orig.HTTPStatus {
		t.Errorf("HTTPStatus = %d, want %d", got.HTTPStatus, orig.HTTPStatus)
	}
}

func TestFromGRPCStatus_PlainStatusNoDetails(t *testing.T) {
	st := status.New(grpccodes.NotFound, "user not found")
	got := FromGRPCStatus(st)

	if got.Code != codes.NotFound {
		t.Errorf("Code = %d, want %d (NotFound)", got.Code, codes.NotFound)
	}
	if got.Message != "user not found" {
		t.Errorf("Message = %q", got.Message)
	}
	if got.HTTPStatus != 404 {
		t.Errorf("HTTPStatus = %d, want 404", got.HTTPStatus)
	}
}

func TestFromGRPCStatus_Nil(t *testing.T) {
	got := FromGRPCStatus(nil)
	if got != nil {
		t.Error("FromGRPCStatus(nil) should return nil")
	}
}

func TestFromGRPCStatus_OK(t *testing.T) {
	st := status.New(grpccodes.OK, "")
	got := FromGRPCStatus(st)
	if got != nil {
		t.Error("FromGRPCStatus(OK) should return nil")
	}
}

func TestRoundTrip(t *testing.T) {
	tests := []*CommonError{
		{Code: codes.Timeout, Message: "timeout", Source: "svc-b", HTTPStatus: 504},
		{Code: codes.InvalidParam, Message: "bad", Source: "svc-a", HTTPStatus: 400},
		{Code: codes.Internal, Message: "panic", Source: "middleware/grpc", HTTPStatus: 500},
	}
	for _, orig := range tests {
		st := ToGRPCStatus(orig)
		got := FromGRPCStatus(st)
		if got.Code != orig.Code {
			t.Errorf("round-trip Code: %d → %d", orig.Code, got.Code)
		}
		if got.Message != orig.Message {
			t.Errorf("round-trip Message: %q → %q", orig.Message, got.Message)
		}
		if got.Source != orig.Source {
			t.Errorf("round-trip Source: %q → %q", orig.Source, got.Source)
		}
		if got.HTTPStatus != orig.HTTPStatus {
			t.Errorf("round-trip HTTPStatus: %d → %d", orig.HTTPStatus, got.HTTPStatus)
		}
	}
}
