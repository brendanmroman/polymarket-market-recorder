//go:build !windows

package main

func enableANSI() {
	// macOS and Linux support ANSI natively — nothing needed
}
