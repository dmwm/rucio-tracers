package main

// stompManager - Load-balanced access to the StompAMQ brokers, replacing
// github.com/vkuznet/lb-stomp.
//
// lb-stomp (go-stomp v2) reset its connections with a graceful
// Conn.Disconnect(), which blocks forever when the connection's process loop
// is no longer draining its write channel. That froze the producer for months
// while the pod stayed Running. Here every connection is dropped with
// MustDisconnect() (close the socket, never wait on the broker) and go-stomp
// v3 puts a timeout on every write, so a dead broker can only cost one send
// attempt.

import (
	"errors"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/go-stomp/stomp/v3"
	"github.com/go-stomp/stomp/v3/frame"
)

// StompConfig stores the parameters to reach one StompAMQ endpoint.
type StompConfig struct {
	URI                  string  // Stomp AMQ URI, host:port
	Login                string  // Stomp AMQ login name
	Password             string  // Stomp AMQ password
	Iterations           int     // send attempts before giving up on a message
	SendTimeout          int     // heartbeat send timeout, milliseconds
	RecvTimeout          int     // heartbeat recv timeout, milliseconds
	HeartBeatGracePeriod float64 // multiplier for the read heartbeat timeout
	Endpoint             string  // StompAMQ topic or queue
	ContentType          string  // content type of the messages sent
	Protocol             string  // network protocol: tcp, tcp4 or tcp6
	Verbose              int     // verbosity level
}

// StompManager keeps one connection per broker address. Connections are made
// lazily and dropped on the first error; the next send dials again.
type StompManager struct {
	Addresses []string
	Config    StompConfig
	mu        sync.Mutex
	conns     []*stomp.Conn
	next      int
}

// resolveURI resolves a host:port Stomp URI into the list of addr:port of
// every broker behind the alias.
func resolveURI(uri, protocol string) ([]string, error) {
	var out []string
	host, port, err := net.SplitHostPort(uri)
	if err != nil {
		return out, err
	}
	addrs, err := net.LookupIP(host)
	if err != nil {
		return out, err
	}
	for _, addr := range addrs {
		if addr.To4() != nil {
			if protocol == "tcp" || protocol == "tcp4" {
				out = append(out, net.JoinHostPort(addr.String(), port))
			}
		} else if protocol == "tcp" || protocol == "tcp6" {
			out = append(out, net.JoinHostPort(addr.String(), port))
		}
	}
	return out, nil
}

// NewStompManager resolves the broker addresses; it does not connect.
func NewStompManager(config StompConfig) (*StompManager, error) {
	if config.URI == "" || config.Login == "" || config.Password == "" {
		return nil, errors.New("stomp URI, login and password are required")
	}
	if config.Protocol == "" {
		config.Protocol = "tcp4"
	}
	if config.Iterations <= 0 {
		config.Iterations = 3
	}
	if config.HeartBeatGracePeriod == 0 {
		config.HeartBeatGracePeriod = 10
	}
	addrs, err := resolveURI(config.URI, config.Protocol)
	if err != nil {
		return nil, fmt.Errorf("unable to resolve %s: %v", config.URI, err)
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf("no %s addresses found for %s", config.Protocol, config.URI)
	}
	return &StompManager{
		Addresses: addrs,
		Config:    config,
		conns:     make([]*stomp.Conn, len(addrs)),
	}, nil
}

// Dial opens a new connection to one broker address.
func (s *StompManager) Dial(addr string) (*stomp.Conn, error) {
	sendTimeout := time.Duration(s.Config.SendTimeout) * time.Millisecond
	recvTimeout := time.Duration(s.Config.RecvTimeout) * time.Millisecond
	conn, err := stomp.Dial(s.Config.Protocol, addr,
		stomp.ConnOpt.Login(s.Config.Login, s.Config.Password),
		stomp.ConnOpt.HeartBeat(sendTimeout, recvTimeout),
		stomp.ConnOpt.HeartBeatGracePeriodMultiplier(s.Config.HeartBeatGracePeriod),
	)
	if err != nil {
		log.Printf("Unable to connect to '%s', error %v\n", addr, err)
		return nil, err
	}
	log.Printf("connected to StompAMQ server '%s'\n", addr)
	return conn, nil
}

// Send sends data to the endpoint, going round-robin over the brokers. A
// broker that fails is disconnected and the next one is tried, up to
// Config.Iterations attempts.
func (s *StompManager) Send(data []byte, opts ...func(*frame.Frame) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var err error
	for i := 0; i < s.Config.Iterations; i++ {
		idx := s.next % len(s.Addresses)
		s.next++
		addr := s.Addresses[idx]
		conn := s.conns[idx]
		if conn == nil {
			conn, err = s.Dial(addr)
			if err != nil {
				continue
			}
			s.conns[idx] = conn
		}
		err = conn.Send(s.Config.Endpoint, s.Config.ContentType, data, opts...)
		if err == nil {
			if s.Config.Verbose > 0 {
				log.Printf("send data to %s endpoint %s\n", addr, s.Config.Endpoint)
			}
			return nil
		}
		log.Printf("unable to send data to %s via %s, iteration %d, error %v\n", s.Config.Endpoint, addr, i, err)
		conn.MustDisconnect()
		s.conns[idx] = nil
	}
	return err
}

// Close drops every open connection without waiting on the brokers.
func (s *StompManager) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for idx, conn := range s.conns {
		if conn != nil {
			conn.MustDisconnect()
			s.conns[idx] = nil
		}
	}
}

// String represents the Stomp Manager.
func (s *StompManager) String() string {
	return fmt.Sprintf("<StompManager: addrs=%s, endpoint=%s, iters=%v, sendTimeout=%v, recvTimeout=%v, protocol=%s, verbose=%v>",
		strings.Join(s.Addresses, ","), s.Config.Endpoint, s.Config.Iterations, s.Config.SendTimeout, s.Config.RecvTimeout, s.Config.Protocol, s.Config.Verbose)
}
