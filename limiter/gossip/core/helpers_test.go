package core

import "fmt"

func nodeNames(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("gw-%d", i+1)
	}
	return out
}

func draftTenants() []Tenant {
	return []Tenant{
		{ID: "tenant-large", TPM: 60000, Burst: 60000},
		{ID: "tenant-medium", TPM: 20000},
		{ID: "tenant-small", TPM: 5000},
		{ID: "tenant-tiny", TPM: 1000, MaxTokens: 256},
	}
}

func draftConfig(self string, n int) Config {
	return Config{Self: self, Nodes: nodeNames(n), Tenants: draftTenants(), Epoch: 1}
}
