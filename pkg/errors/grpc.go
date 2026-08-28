package errors

import (
	"encoding/json"

	"github.com/hushine-tech/golang-lib/pkg/errors/codes"
	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// codeToGRPC maps library error codes to gRPC codes.
var codeToGRPC = map[int]grpccodes.Code{
	codes.Unknown:      grpccodes.Unknown,
	codes.InvalidParam: grpccodes.InvalidArgument,
	codes.Timeout:      grpccodes.DeadlineExceeded,
	codes.Internal:     grpccodes.Internal,
	codes.NotFound:     grpccodes.NotFound,
	codes.Unauthorized: grpccodes.Unauthenticated,
	codes.Forbidden:    grpccodes.PermissionDenied,
}

// grpcToCode maps gRPC codes to library error codes (reverse).
var grpcToCode = map[grpccodes.Code]int{
	grpccodes.Unknown:          codes.Unknown,
	grpccodes.InvalidArgument:  codes.InvalidParam,
	grpccodes.DeadlineExceeded: codes.Timeout,
	grpccodes.Internal:         codes.Internal,
	grpccodes.NotFound:         codes.NotFound,
	grpccodes.Unauthenticated:  codes.Unauthorized,
	grpccodes.PermissionDenied: codes.Forbidden,
}

// grpcToHTTPStatus maps gRPC codes to HTTP status for fallback.
var grpcToHTTPStatus = map[grpccodes.Code]int{
	grpccodes.OK:                 200,
	grpccodes.InvalidArgument:    400,
	grpccodes.Unauthenticated:    401,
	grpccodes.PermissionDenied:   403,
	grpccodes.NotFound:           404,
	grpccodes.DeadlineExceeded:   504,
	grpccodes.Unimplemented:      501,
	grpccodes.Internal:           500,
	grpccodes.Unavailable:        503,
	grpccodes.Unknown:            500,
	grpccodes.ResourceExhausted:  429,
	grpccodes.FailedPrecondition: 400,
	grpccodes.AlreadyExists:      409,
}

// ToGRPCStatus converts a CommonError to a gRPC Status with the CommonError
// JSON embedded as a StringValue detail.
func ToGRPCStatus(ce *CommonError) *status.Status {
	if ce == nil {
		return status.New(grpccodes.OK, "")
	}
	return ce.GRPCStatus()
}

// GRPCStatus preserves an originating transport status exactly while the
// CommonError's visible fields remain unchanged. After enrichment or mutation,
// it rebuilds the status from the current fields while retaining the original
// transport code. Arbitrary non-CommonError details are not retained after a
// visible mutation.
func (ce *CommonError) GRPCStatus() *status.Status {
	if ce == nil {
		return status.New(grpccodes.OK, "")
	}
	if ce.grpcStatus != nil {
		if ce.grpcOrigin.matches(ce) {
			return status.FromProto(ce.grpcStatus.Proto())
		}
		return ToGRPCStatusWithCode(ce, ce.grpcStatus.Code())
	}
	grpcCode, ok := codeToGRPC[ce.Code]
	if !ok {
		grpcCode = grpccodes.Internal
	}
	return ToGRPCStatusWithCode(ce, grpcCode)
}

// ToGRPCStatusWithCode preserves an explicit transport status while carrying
// the same CommonError JSON detail used by ToGRPCStatus.
func ToGRPCStatusWithCode(ce *CommonError, grpcCode grpccodes.Code) *status.Status {
	if ce == nil {
		return status.New(grpccodes.OK, "")
	}

	st := status.New(grpcCode, ce.Message)

	data, err := json.Marshal(ce)
	if err != nil {
		return st
	}

	stWithDetails, err := st.WithDetails(&wrapperspb.StringValue{Value: string(data)})
	if err != nil {
		return st
	}
	return stWithDetails
}

// FromGRPCStatus extracts a CommonError from a gRPC Status.
// If the status contains an embedded CommonError detail, it reconstructs it.
// Otherwise, it creates a new CommonError from the gRPC code and message.
func FromGRPCStatus(st *status.Status) *CommonError {
	if st == nil || st.Code() == grpccodes.OK {
		return nil
	}

	// Try to extract embedded CommonError from details
	for _, detail := range st.Details() {
		if sv, ok := detail.(*wrapperspb.StringValue); ok {
			var ce CommonError
			if err := json.Unmarshal([]byte(sv.GetValue()), &ce); err == nil && ce.Code != 0 {
				ce.rememberGRPCStatus(st)
				return &ce
			}
		}
	}

	// Fallback: create CommonError from gRPC code
	code, ok := grpcToCode[st.Code()]
	if !ok {
		code = codes.Unknown
	}
	httpStatus := grpcToHTTPStatus[st.Code()]
	if httpStatus == 0 {
		httpStatus = 500
	}

	ce := &CommonError{
		Code:       code,
		Message:    st.Message(),
		HTTPStatus: httpStatus,
	}
	ce.rememberGRPCStatus(st)
	return ce
}

func (ce *CommonError) rememberGRPCStatus(st *status.Status) {
	ce.grpcStatus = status.FromProto(st.Proto())
	ce.grpcOrigin = snapshotCommonError(ce)
}
