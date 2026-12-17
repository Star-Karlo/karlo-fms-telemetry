// Package caller carries which credential a command came in on, from the access
// check to the command log.
//
// The actor is typed by whoever calls, so on its own it proves nothing. The
// stored actor therefore starts with the name of the key that was really used:
// "developer:budi".
package caller

import (
	"context"
	"strings"
)

type ctxKey struct{}

// With notes the credential's name; "" (no keys configured, local dev) notes nothing.
func With(ctx context.Context, name string) context.Context {
	return context.WithValue(ctx, ctxKey{}, name)
}

// Actor is typed with the credential's name in front. A caller that already
// starts with its own name ("fms:user:42" on the key "fms") is kept as it is.
func Actor(ctx context.Context, typed string) string {
	name, _ := ctx.Value(ctxKey{}).(string)
	if name == "" || strings.HasPrefix(typed, name+":") {
		return typed
	}
	return name + ":" + typed
}
