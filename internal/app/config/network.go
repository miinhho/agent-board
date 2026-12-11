package config

import (
	"errors"
	"net"
	"strconv"
	"strings"
)

func ValidateListen(address string, secure bool) error {
	if !ValidTCPAddress(address, true) {
		return errors.New("expected host:port")
	}
	if !secure && !loopback(address) {
		return errors.New("non-loopback listener requires TLS")
	}
	return nil
}

func ListenConflict(first, second string) bool {
	firstHost, firstPort, _ := net.SplitHostPort(first)
	secondHost, secondPort, _ := net.SplitHostPort(second)
	p, _ := strconv.ParseUint(firstPort, 10, 16)
	q, _ := strconv.ParseUint(secondPort, 10, 16)
	if p == 0 || p != q {
		return false
	}
	a, b := net.ParseIP(firstHost), net.ParseIP(secondHost)
	return a == nil || b == nil || a.IsUnspecified() || b.IsUnspecified() || a.Equal(b)
}

func ValidTCPAddress(address string, listen bool) bool {
	host, port, err := net.SplitHostPort(address)
	if err != nil || (!listen && host == "") || strings.ContainsAny(host, "/?#@\\\x00\r\n\t ") {
		return false
	}
	value, err := strconv.ParseUint(port, 10, 16)
	return err == nil && (value != 0 || listen)
}

func PeerTarget(address string) (target string, secure bool, err error) {
	if loopback(address) && ValidTCPAddress(address, false) {
		return address, false, nil
	}
	if target, ok := strings.CutPrefix(address, "tls://"); ok && ValidTCPAddress(target, false) {
		return target, true, nil
	}
	return "", false, errors.New("service address requires loopback host:port or tls://host:port")
}

func loopback(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
