package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/core"
)

type plan struct {
	K       int      `json:"k"`
	Holders []string `json:"holders"`
	Burst   int64    `json:"burst"`
	TPM     int64    `json:"tpm"`
}

func main() {
	tenants := flag.String("tenants", "config/tenants.yaml", "tenant quota file")
	nodes := flag.String("nodes", "gw-1,gw-2,gw-3,gw-4,gw-5", "NODES, comma-separated")
	sizing := flag.Int64("sizing", 0, "SIZING_PROMPT (0 = C's default)")
	flag.Parse()

	cfg, err := config.Load(*tenants)
	if err != nil {
		fail(err)
	}
	cc := core.Config{Nodes: strings.Split(*nodes, ","), SizingPrompt: *sizing}
	cc.Self = cc.Nodes[0]
	for _, t := range cfg.Tenants {
		cc.Tenants = append(cc.Tenants, core.Tenant{ID: t.ID, TPM: t.TPM, Burst: t.Burst, MaxTokens: t.MaxTokens})
	}
	slices.SortFunc(cc.Tenants, func(a, b core.Tenant) int { return strings.Compare(a.ID, b.ID) })
	plans, err := core.PlanTenants(cc)
	if err != nil {
		fail(err)
	}
	out := map[string]plan{}
	for _, p := range plans {
		out[p.ID] = plan{K: p.K, Holders: p.Holders(), Burst: p.Burst, TPM: p.TPM}
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(out); err != nil {
		fail(err)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "holders:", err)
	os.Exit(1)
}
