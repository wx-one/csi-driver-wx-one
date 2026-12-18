package wxone

import (
	"errors"
	"fmt"

	"github.com/vektah/gqlparser/v2/gqlerror"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// apiCode answers the error code the gateway put on a GraphQL error
// (extensions.code: NOT_FOUND, BAD_REQUEST, CONFLICT, FORBIDDEN, ...), "" if
// there is none.
func apiCode(err error) string {
	var list gqlerror.List
	if errors.As(err, &list) {
		for _, e := range list {
			if c, ok := e.Extensions["code"].(string); ok {
				return c
			}
		}
	}
	var one *gqlerror.Error
	if errors.As(err, &one) {
		if c, ok := one.Extensions["code"].(string); ok {
			return c
		}
	}
	return ""
}

// isNotFound tells whether the API answered that the object does not exist.
func isNotFound(err error) bool {
	return err != nil && apiCode(err) == "NOT_FOUND"
}

// apiError maps an API error to a gRPC status.
func apiError(err error, format string, args ...any) error {
	what := fmt.Sprintf(format, args...)
	switch apiCode(err) {
	case "NOT_FOUND":
		return status.Errorf(codes.NotFound, "%s: %v", what, err)
	case "BAD_REQUEST":
		return status.Errorf(codes.InvalidArgument, "%s: %v", what, err)
	case "CONFLICT":
		return status.Errorf(codes.FailedPrecondition, "%s: %v", what, err)
	case "FORBIDDEN":
		return status.Errorf(codes.PermissionDenied, "%s: %v", what, err)
	}
	return status.Errorf(codes.Internal, "%s: %v", what, err)
}
