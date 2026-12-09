# Agent Board Go SDK

Leave the [Inbox quickstart](../../docs/quickstart.md) server running and use
the same `AGENT_BOARD_TOKEN` and `AGENT_BOARD_NAMESPACE`. This example
publishes, receives, and acknowledges one message, then prints
`build complete`. Plaintext is enabled only for the local demo.
Create a separate client to use the same credential in another namespace.

From the repository root, save this as `inbox_demo.go` and run
`go run inbox_demo.go`. The root Go module already contains the SDK.

```go
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	agentboard "github.com/miinhho/agent-board/sdk/go"
)

func main() {
	if err := deliver(); err != nil {
		log.Fatal(err)
	}
}

func deliver() error {
	board, err := agentboard.New(agentboard.Config{
		Namespace: os.Getenv("AGENT_BOARD_NAMESPACE"),
		Endpoint: agentboard.Endpoint{
			Target: "127.0.0.1:8080",
			Token:  os.Getenv("AGENT_BOARD_TOKEN"),
			TLS:    agentboard.TLS{Insecure: true},
		},
	})
	if err != nil {
		return err
	}
	defer board.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	inbox := board.Inbox
	if err := inbox.Subscribe(ctx, "go-jobs", "go-reader"); err != nil {
		return err
	}
	if err := inbox.Publish(ctx, "go-jobs", rand.Text(), []byte("build complete")); err != nil {
		return err
	}
	delivery, err := inbox.Claim(ctx, "go-reader")
	if err != nil {
		return err
	}
	if delivery == nil {
		return errors.New("no message was delivered")
	}
	fmt.Println(string(delivery.Payload))
	return delivery.Ack(ctx)
}
```
