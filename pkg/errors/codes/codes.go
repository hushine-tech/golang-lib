// Package codes defines global error code constants.
//
// Error code format: PPNNN
//   - PP  = 2-digit service prefix (10-99, supports 90 services)
//   - NNN = 3-digit sequence number (000-999, defined per service)
//
// This package defines only the library prefix (10).
// Services claim their own prefix (11-99) in their own codebases.
package codes

// Library prefix (10): common error codes used by golang-lib itself.
const (
	Unknown      = 10000 // 未知错误
	InvalidParam = 10001 // 参数无效
	Timeout      = 10002 // 超时
	Internal     = 10003 // 内部错误
	NotFound     = 10004 // 资源未找到
	Unauthorized = 10005 // 未认证
	Forbidden    = 10006 // 权限不足
)

var codeText = map[int]string{
	Unknown:      "Unknown",
	InvalidParam: "InvalidParam",
	Timeout:      "Timeout",
	Internal:     "Internal",
	NotFound:     "NotFound",
	Unauthorized: "Unauthorized",
	Forbidden:    "Forbidden",
}

// Prefix extracts the 2-digit service prefix from an error code.
// e.g. Prefix(10001) = 10, Prefix(55123) = 55.
func Prefix(code int) int {
	return code / 1000
}

// Text returns the human-readable name for a library-defined code (prefix 10).
// Returns "" for unknown or service-defined codes.
func Text(code int) string {
	return codeText[code]
}
