// Package core is Strategy C's state machine: per-tenant holder buckets,
// exact-size takes, settles, loans with a TTL, and restart quarantine. It does
// no I/O and reads no clock; the caller passes in messages and the time.
package core
