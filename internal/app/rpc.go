package app

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const delegationHeader = "x-agent-board-workspace-delegation"

type errorCode struct {
	err  error
	code codes.Code
}

func publicError(err error, recognized ...errorCode) error {
	if err == nil {
		return nil
	}
	for _, item := range recognized {
		if errors.Is(err, item.err) {
			return status.Error(item.code, item.err.Error())
		}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	return status.Error(codes.Internal, "component request failed")
}

func incomingDuration(value *durationpb.Duration) (time.Duration, error) {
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

func incomingTime(value *timestamppb.Timestamp) (time.Time, error) {
	if value == nil {
		return time.Time{}, nil
	}
	if err := value.CheckValid(); err != nil {
		return time.Time{}, status.Error(codes.InvalidArgument, "invalid timestamp")
	}
	return value.AsTime(), nil
}

func optionalTime(value time.Time) *timestamppb.Timestamp {
	if value.IsZero() {
		return nil
	}
	return timestamppb.New(value)
}
