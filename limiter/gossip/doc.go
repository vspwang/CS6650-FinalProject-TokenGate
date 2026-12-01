// Package gossip runs one Strategy C node: a loop goroutine that owns the
// core state, a sender goroutine, and blocking Reserve and Reconcile calls.
// NewSingleNode runs a node without a network. The design is in docs/gossip.md.
package gossip
