package errors

import (
	"encoding/json"
	stderrors "errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/hushine-tech/golang-lib/pkg/errors/codes"
)

func TestError_Format(t *testing.T) {
	e := New(codes.InvalidParam, http.StatusBadRequest, "invalid param")
	s := e.Error()
	if !strings.Contains(s, "10001") {
		t.Errorf("Error() = %q, should contain code", s)
	}
	if !strings.Contains(s, "invalid param") {
		t.Errorf("Error() = %q, should contain message", s)
	}
}

func TestError_WithCause(t *testing.T) {
	cause := fmt.Errorf("db connection failed")
	e := Wrap(cause, codes.Internal, http.StatusInternalServerError, "internal error")
	s := e.Error()
	if !strings.Contains(s, "db connection failed") {
		t.Errorf("Error() = %q, should contain cause", s)
	}
}

func TestError_NilSafe(t *testing.T) {
	var e *CommonError
	if e.Error() != "" {
		t.Errorf("nil CommonError.Error() should be empty")
	}
	if e.Unwrap() != nil {
		t.Errorf("nil CommonError.Unwrap() should be nil")
	}
}

func TestSatisfiesErrorInterface(t *testing.T) {
	var _ error = New(codes.Unknown, 500, "test")
}

func TestUnwrap(t *testing.T) {
	orig := fmt.Errorf("original")
	wrapped := Wrap(orig, codes.Internal, 500, "wrapper")
	if stderrors.Unwrap(wrapped) != orig {
		t.Error("Unwrap should return original error")
	}
}

func TestUnwrap_NoCause(t *testing.T) {
	e := New(codes.Unknown, 500, "no cause")
	if e.Unwrap() != nil {
		t.Error("Unwrap should return nil when no cause")
	}
}

func TestErrorsAs(t *testing.T) {
	ce := New(codes.InvalidParam, 400, "bad")
	wrapped := fmt.Errorf("context: %w", ce)

	var target *CommonError
	if !stderrors.As(wrapped, &target) {
		t.Fatal("errors.As should find CommonError")
	}
	if target.Code != codes.InvalidParam {
		t.Errorf("Code = %d, want %d", target.Code, codes.InvalidParam)
	}
}

func TestErrorsIs_SameCode(t *testing.T) {
	a := New(codes.NotFound, 404, "not found A")
	b := New(codes.NotFound, 404, "not found B")
	if !a.Is(b) {
		t.Error("CommonErrors with same Code should match via Is")
	}
}

func TestErrorsIs_DifferentCode(t *testing.T) {
	a := New(codes.NotFound, 404, "not found")
	b := New(codes.Internal, 500, "internal")
	if a.Is(b) {
		t.Error("CommonErrors with different Code should not match")
	}
}

func TestErrorsIs_ChainTraversal(t *testing.T) {
	a := New(codes.InvalidParam, 400, "a")
	b := Wrap(a, codes.Internal, 500, "b")
	c := Wrap(b, codes.Timeout, 504, "c")

	// c wraps b wraps a; errors.Is should find a via chain
	if !stderrors.Is(c, a) {
		t.Error("errors.Is(c, a) should be true via chain")
	}
}

func TestCode_Direct(t *testing.T) {
	ce := New(codes.InvalidParam, 400, "bad")
	if got := Code(ce); got != codes.InvalidParam {
		t.Errorf("Code = %d, want %d", got, codes.InvalidParam)
	}
}

func TestCode_WrappedChain(t *testing.T) {
	ce := New(codes.NotFound, 404, "not found")
	wrapped := fmt.Errorf("context: %w", ce)
	if got := Code(wrapped); got != codes.NotFound {
		t.Errorf("Code = %d, want %d", got, codes.NotFound)
	}
}

func TestCode_PlainError(t *testing.T) {
	plain := fmt.Errorf("plain error")
	if got := Code(plain); got != codes.Unknown {
		t.Errorf("Code = %d, want %d (Unknown)", got, codes.Unknown)
	}
}

func TestHTTPStatus_Extract(t *testing.T) {
	ce := New(codes.InvalidParam, 400, "bad")
	if got := HTTPStatus(ce); got != 400 {
		t.Errorf("HTTPStatus = %d, want 400", got)
	}
}

func TestHTTPStatus_PlainError(t *testing.T) {
	if got := HTTPStatus(fmt.Errorf("plain")); got != 0 {
		t.Errorf("HTTPStatus = %d, want 0", got)
	}
}

func TestHasCode(t *testing.T) {
	a := New(codes.InvalidParam, 400, "a")
	b := Wrap(a, codes.Internal, 500, "b")
	c := Wrap(b, codes.Timeout, 504, "c")

	if !HasCode(c, codes.Internal) {
		t.Error("HasCode(c, Internal) should be true")
	}
	if !HasCode(c, codes.InvalidParam) {
		t.Error("HasCode(c, InvalidParam) should be true")
	}
	if HasCode(c, 99999) {
		t.Error("HasCode(c, 99999) should be false")
	}
}

func TestSource(t *testing.T) {
	ce := &CommonError{Code: codes.Internal, Message: "err", Source: "order-service"}
	if got := Source(ce); got != "order-service" {
		t.Errorf("Source = %q, want order-service", got)
	}
}

func TestSource_PlainError(t *testing.T) {
	if got := Source(fmt.Errorf("plain")); got != "" {
		t.Errorf("Source = %q, want empty", got)
	}
}

func TestIsClientError(t *testing.T) {
	ce := New(codes.InvalidParam, 400, "bad")
	if !ce.IsClientError() {
		t.Error("400 should be client error")
	}
	if ce.IsServerError() {
		t.Error("400 should not be server error")
	}
}

func TestIsServerError(t *testing.T) {
	ce := New(codes.Internal, 500, "internal")
	if !ce.IsServerError() {
		t.Error("500 should be server error")
	}
	if ce.IsClientError() {
		t.Error("500 should not be client error")
	}
}

func TestJSON_Marshal(t *testing.T) {
	ce := &CommonError{
		Code:       codes.InvalidParam,
		Message:    "invalid param",
		Source:     "order-service",
		HTTPStatus: 400,
	}
	data, err := json.Marshal(ce)
	if err != nil {
		t.Fatal(err)
	}
	expected := `{"code":10001,"message":"invalid param","source":"order-service","http_status":400}`
	if string(data) != expected {
		t.Errorf("JSON = %s, want %s", data, expected)
	}
}

func TestJSON_Unmarshal(t *testing.T) {
	data := `{"code":10001,"message":"invalid param","source":"svc","http_status":400}`
	var ce CommonError
	if err := json.Unmarshal([]byte(data), &ce); err != nil {
		t.Fatal(err)
	}
	if ce.Code != 10001 {
		t.Errorf("Code = %d, want 10001", ce.Code)
	}
	if ce.Message != "invalid param" {
		t.Errorf("Message = %q", ce.Message)
	}
	if ce.Source != "svc" {
		t.Errorf("Source = %q", ce.Source)
	}
	if ce.HTTPStatus != 400 {
		t.Errorf("HTTPStatus = %d, want 400", ce.HTTPStatus)
	}
}

func TestJSON_CauseNotIncluded(t *testing.T) {
	cause := fmt.Errorf("secret cause")
	ce := Wrap(cause, codes.Internal, 500, "wrapper")
	data, _ := json.Marshal(ce)
	if strings.Contains(string(data), "secret cause") {
		t.Error("JSON should not include cause")
	}
}

func TestCommonErrorDetailsAreDefensivelyCopied(t *testing.T) {
	input := map[string]string{"module": "google.cloud", "runtime_profile": "platform-python-3.13"}
	common := New(codes.InvalidParam, 400, "dependency unavailable").WithDetails(input)
	input["module"] = "mutated-input"
	if common.Details["module"] != "google.cloud" {
		t.Fatalf("Details module = %q, want defensive input copy", common.Details["module"])
	}
	copy := common.DetailsCopy()
	copy["module"] = "mutated-copy"
	if common.Details["module"] != "google.cloud" {
		t.Fatalf("Details module = %q, want defensive output copy", common.Details["module"])
	}
}

func TestJSON_DetailsRoundTrip(t *testing.T) {
	original := New(codes.InvalidParam, 400, "dependency unavailable").WithDetails(map[string]string{
		"code":                    "STRATEGY_DEPENDENCY_UNAVAILABLE",
		"module":                  "google.cloud",
		"runtime_profile":         "platform-python-3.13",
		"runtime_profile_version": "1.0.0",
		"image_build_id":          "build-1",
	})
	data, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	var decoded CommonError
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded.Details, original.Details) {
		t.Fatalf("decoded details = %#v, want %#v", decoded.Details, original.Details)
	}
}

func TestMultiLayerWrap(t *testing.T) {
	a := New(55001, 400, "service-specific error")
	a.Source = "svc-a"

	b := Wrap(a, codes.Internal, 502, "gateway error")
	b.Source = "svc-b"

	c := Wrap(b, codes.Timeout, 504, "client timeout")
	c.Source = "svc-c"

	// Top-level
	if Code(c) != codes.Timeout {
		t.Errorf("Code(c) = %d, want Timeout", Code(c))
	}
	if HTTPStatus(c) != 504 {
		t.Errorf("HTTPStatus(c) = %d, want 504", HTTPStatus(c))
	}
	if Source(c) != "svc-c" {
		t.Errorf("Source(c) = %q, want svc-c", Source(c))
	}

	// Chain contains inner codes
	if !HasCode(c, 55001) {
		t.Error("HasCode(c, 55001) should be true")
	}
	if !HasCode(c, codes.Internal) {
		t.Error("HasCode(c, Internal) should be true")
	}
}

func TestNewf(t *testing.T) {
	ce := Newf(codes.InvalidParam, 400, "field %q is required", "name")
	if ce.Message != `field "name" is required` {
		t.Errorf("Message = %q", ce.Message)
	}
}

func TestWrapf(t *testing.T) {
	orig := fmt.Errorf("db error")
	ce := Wrapf(orig, codes.Internal, 500, "failed to query %s", "users")
	if ce.Message != "failed to query users" {
		t.Errorf("Message = %q", ce.Message)
	}
	if ce.Unwrap() != orig {
		t.Error("cause should be preserved")
	}
}
