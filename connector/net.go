package connector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var hostRE = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9.-]{0,251}[A-Za-z0-9])?$`)

const (
	maxProxyHead     = 8192
	proxyDialTimeout = 10 * time.Second
)

// Net opens outbound connections through the account's egress proxy, which
// decides the hosts a connector may reach. net/http already uses the proxy
// through http.ProxyFromEnvironment (the default transport); use Net for FIX
// and other protocols over TCP.
type Net struct{}

// OpenConnection opens a plain TCP tunnel to host:port. Wrap it in tls.Client
// yourself when the broker wants TLS. It gives up after 10 seconds, or
// earlier when ctx ends; the returned connection is no longer bound to ctx.
func (Net) OpenConnection(ctx context.Context, host string, port int) (net.Conn, error) {
	if !hostRE.MatchString(host) || port < 1 || port > 65535 {
		return nil, errors.New("bad host or port")
	}
	proxy := envOr("HTTPS_PROXY", os.Getenv("https_proxy"))
	if proxy == "" {
		return nil, errors.New("no egress proxy configured (HTTPS_PROXY)")
	}
	u, err := url.Parse(proxy)
	if err != nil || u.Scheme != "http" || u.Hostname() == "" || u.Port() == "" {
		return nil, errors.New("HTTPS_PROXY must be http://host:port")
	}
	ctx, cancel := context.WithTimeout(ctx, proxyDialTimeout)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", u.Host)
	if err != nil {
		return nil, fmt.Errorf("egress proxy: %w", err)
	}
	// a cancelled ctx unblocks the handshake below
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Unix(1, 0)) })
	err = proxyConnect(conn, net.JoinHostPort(host, strconv.Itoa(port)))
	if !stop() && err == nil {
		err = ctx.Err()
	}
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func proxyConnect(conn net.Conn, target string) error {
	if _, err := fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", target, target); err != nil {
		return fmt.Errorf("egress proxy: %w", err)
	}
	// One byte at a time: never read past the end of the answer, those bytes
	// belong to the broker.
	var head []byte
	b := make([]byte, 1)
	for !strings.HasSuffix(string(head[max(0, len(head)-4):]), "\r\n\r\n") {
		if len(head) >= maxProxyHead {
			return errors.New("the egress proxy's answer is too long")
		}
		if _, err := io.ReadFull(conn, b); err != nil {
			return fmt.Errorf("the egress proxy closed the connection: %w", err)
		}
		head = append(head, b[0])
	}
	line, _, _ := strings.Cut(string(head), "\r\n")
	if f := strings.Fields(line); len(f) < 2 || !strings.HasPrefix(f[0], "HTTP/1.") || f[1] != "200" {
		return fmt.Errorf("the egress proxy refused %s", target)
	}
	return nil
}
