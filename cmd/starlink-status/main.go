// Command starlink-status queries a Starlink dish and prints its status as
// JSON. Point it at a real dish or at starlink-simulator.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/uloydev/starlink-client/client"
)

func main() {
	addr := flag.String("addr", client.DefaultAddr, "dish gRPC address")
	timeout := flag.Duration("timeout", 10*time.Second, "request timeout")
	flag.Parse()

	if err := run(*addr, *timeout); err != nil {
		fmt.Fprintf(os.Stderr, "starlink-status: %v\n", err)
		os.Exit(1)
	}
}

func run(addr string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	c, err := client.Dial(ctx, client.WithAddr(addr))
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer func() { _ = c.Close() }()

	status, err := c.GetStatus(ctx)
	if err != nil {
		return fmt.Errorf("get status: %w", err)
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(status); err != nil {
		return fmt.Errorf("encode: %w", err)
	}
	return nil
}
