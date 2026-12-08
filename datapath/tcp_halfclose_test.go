package datapath

import (
	"io"
	"net"
	"testing"
	"time"
)

// newRelayTCPPair returns connected TCP sockets with bounded test deadlines.
func newRelayTCPPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	deadline := time.Now().Add(5 * time.Second)
	listener.SetDeadline(deadline)
	first, err := net.DialTCP("tcp4", nil, listener.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { first.Close() })
	second, err := listener.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { second.Close() })
	first.SetDeadline(deadline)
	second.SetDeadline(deadline)
	return first, second
}

func TestRelayPreservesTCPHalfClose(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		name := "client-to-server"
		if reverse {
			name = "server-to-client"
		}
		t.Run(name, func(t *testing.T) {
			client, left := newRelayTCPPair(t)
			right, server := newRelayTCPPair(t)
			done := make(chan struct{})
			go func() {
				relay(left, right)
				close(done)
			}()
			sender, receiver := client, server
			if reverse {
				sender, receiver = server, client
			}
			if _, err := sender.Write([]byte("request")); err != nil {
				t.Fatal(err)
			}
			if err := sender.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			request, err := io.ReadAll(receiver)
			if err != nil || string(request) != "request" {
				t.Fatalf("request = %q, err = %v", request, err)
			}
			if _, err := receiver.Write([]byte("response after FIN")); err != nil {
				t.Fatal(err)
			}
			if err := receiver.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			response, err := io.ReadAll(sender)
			if err != nil || string(response) != "response after FIN" {
				t.Fatalf("response = %q, err = %v", response, err)
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("relay did not exit after both directions closed")
			}
		})
	}
}
