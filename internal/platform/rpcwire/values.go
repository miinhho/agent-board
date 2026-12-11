package rpcwire

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type ErrorCode struct {
	Err  error
	Code codes.Code
}

func PublicError(err error, recognized ...ErrorCode) error {
	if err == nil {
		return nil
	}
	for _, item := range recognized {
		if errors.Is(err, item.Err) {
			return status.Error(item.Code, item.Err.Error())
		}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	return status.Error(codes.Internal, "component request failed")
}

func IncomingDuration(value *durationpb.Duration) (time.Duration, error) {
	if value == nil {
		return 0, nil
	}
	if err := value.CheckValid(); err != nil {
		return 0, status.Error(codes.InvalidArgument, "invalid duration")
	}
	result := value.AsDuration()
	if result < 0 || value.GetSeconds() != int64(result/time.Second) ||
		value.GetNanos() != int32(result%time.Second) {
		return 0, status.Error(codes.InvalidArgument, "duration outside supported range")
	}
	return result, nil
}

func IncomingTime(value *timestamppb.Timestamp) (time.Time, error) {
	if value == nil {
		return time.Time{}, nil
	}
	if err := value.CheckValid(); err != nil {
		return time.Time{}, status.Error(codes.InvalidArgument, "invalid timestamp")
	}
	return value.AsTime(), nil
}

func OptionalTime(value time.Time) *timestamppb.Timestamp {
	if value.IsZero() {
		return nil
	}
	return timestamppb.New(value)
}
