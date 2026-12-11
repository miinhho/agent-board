package rpcauth

import (
	"context"

	"google.golang.org/grpc/metadata"
)

func Outgoing(ctx context.Context, token string) context.Context {
	headers, _ := metadata.FromOutgoingContext(ctx)
	if headers == nil {
		headers = metadata.MD{}
	}
	headers.Set("authorization", "Bearer "+token)
	return metadata.NewOutgoingContext(ctx, headers)
}
