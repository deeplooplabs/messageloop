//go:build !unix

package main

import "os"

// notifyAnnotations is a no-op on non-Unix platforms (no SIGUSR1).
func notifyAnnotations(ch chan<- os.Signal) {}
