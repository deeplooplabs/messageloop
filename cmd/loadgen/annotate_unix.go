//go:build unix

package main

import (
	"os"
	"os/signal"
	"syscall"
)

// notifyAnnotations subscribes ch to SIGUSR1, the timeline-marker signal
// raised by the campaign script around fault injections.
func notifyAnnotations(ch chan<- os.Signal) {
	signal.Notify(ch, syscall.SIGUSR1)
}
