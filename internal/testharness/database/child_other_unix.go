//go:build unix && !linux

package main

func adoptOrphans() error { return nil }
