package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"time"

	"github.com/lmittmann/tint"
	"github.com/ntentasd/raftlite"
	"golang.org/x/sync/errgroup"
)

func main() {
	level := slog.LevelInfo
	if v := os.Getenv("LOG_LEVEL"); v != "" {
		if err := level.UnmarshalText([]byte(v)); err != nil {
			fmt.Fprintf(os.Stderr, "invalid LOG_LEVEL %q: %v\n", v, err)
			os.Exit(1)
		}
	}
	logger := slog.New(
		tint.NewHandler(os.Stdout, &tint.Options{Level: level, TimeFormat: time.DateTime}),
	)
	slog.SetDefault(logger)

	tran := raftlite.NewTransport()

	ids := make([]raftlite.NodeID, 5)
	for i := range ids {
		ids[i] = raftlite.NodeID(fmt.Sprintf("n%d", i+1))
	}

	var nodes []*raftlite.Node
	for i, id := range ids {
		peers := slices.Concat(slices.Clone(ids[:i]), ids[i+1:])
		node := raftlite.NewNode(id, peers)
		nodes = append(nodes, node)
		tran.Register(node)
	}

	g := new(errgroup.Group)

	for _, node := range nodes {
		g.Go(func() error {
			node.Run(context.Background(), tran)
			return nil
		})
	}

	select {}
}
