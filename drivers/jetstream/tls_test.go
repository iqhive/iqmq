package jetstream_test

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"io"
	"math/big"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"

	mq "github.com/iqhive/iqmq"
	nq "github.com/iqhive/iqmq/drivers/jetstream"
)

// selfSignedTLS is a server TLS configuration with a certificate no root
// trusts, so a client that verifies it refuses the server.
func selfSignedTLS(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "iqmq-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("certificate: %v", err)
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	}
}

// TestTypedInsecureSkipVerifyIsHonoured holds that Config.InsecureSkipVerify
// does what it says on a typed Config as it does from a DSN. Only ParseDSN
// used to copy it into the tls.Config, so the same two settings connected
// from a DSN and failed certificate verification from a Config.
func TestTypedInsecureSkipVerifyIsHonoured(t *testing.T) {
	srv, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
		JetStream: true, StoreDir: t.TempDir(),
		TLS: true, TLSConfig: selfSignedTLS(t), TLSTimeout: 2,
	})
	if err != nil {
		t.Fatalf("server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(20 * time.Second) {
		t.Fatal("the server did not become ready")
	}
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	addr := "nats://127.0.0.1:" + strconv.Itoa(srv.Addr().(*net.TCPAddr).Port)

	callers := &tls.Config{MinVersion: tls.VersionTLS12}
	typed := baseConfig(t)
	typed.Addrs, typed.TLS, typed.InsecureSkipVerify = []string{addr}, callers, true
	c, err := nq.Open(t.Context(), typed)
	if err != nil {
		t.Fatalf("Config{TLS: non-nil, InsecureSkipVerify: true} still verified the certificate: %v", err)
	}
	_ = c.Close()
	if callers.InsecureSkipVerify {
		t.Fatal("Open wrote InsecureSkipVerify into the caller's own tls.Config")
	}

	verified := baseConfig(t)
	verified.Addrs, verified.TLS = []string{addr}, &tls.Config{MinVersion: tls.VersionTLS12}
	if c, err := nq.Open(t.Context(), verified); err == nil {
		_ = c.Close()
		t.Fatal("a Config without InsecureSkipVerify accepted a certificate no root trusts")
	}
}

// tlsCutServer accepts connections, sends each an INFO that requires TLS and
// hands it to then, which ends it the way the test needs; done closes when
// the test ends.
func tlsCutServer(t *testing.T, then func(c net.Conn, done <-chan struct{})) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	done := make(chan struct{})
	var owner sync.WaitGroup
	owner.Add(1)
	go func() {
		defer owner.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			owner.Add(1)
			go func() {
				defer owner.Done()
				defer func() { _ = c.Close() }()
				_, _ = c.Write([]byte(`INFO {"server_id":"tls-cut","version":"2.10.0","proto":1,"max_payload":1048576,"tls_required":true}` + "\r\n"))
				then(c, done)
			}()
		}
	}()
	t.Cleanup(func() {
		close(done)
		_ = ln.Close()
		owner.Wait()
	})
	return ln.Addr().String()
}

// The ways tlsCutServer ends a connection: a reset once the client's
// handshake starts, as a server going away does; no answer to it at all; and
// a close once the handshake has completed, as a proxy refusing the client's
// certificate does.
var (
	resetHandshake = func(c net.Conn, _ <-chan struct{}) {
		if _, err := c.Read(make([]byte, 1)); err == nil {
			_ = c.(*net.TCPConn).SetLinger(0)
		}
	}
	holdHandshake = func(c net.Conn, done <-chan struct{}) {
		if _, err := c.Read(make([]byte, 1)); err == nil {
			<-done
		}
	}
	closeAfterHandshake = func(cfg *tls.Config) func(net.Conn, <-chan struct{}) {
		return func(c net.Conn, _ <-chan struct{}) {
			tc := tls.Server(c, cfg)
			if tc.Handshake() == nil {
				_ = tc.Close()
			}
		}
	}
)

// TestATLSHandshakeTheLinkCutIsRetryable holds that a TLS handshake the link
// ended, by a reset or by Open's deadline, is a failure a retry can get past,
// as the same cut before TLS is, and that a certificate refused, by either
// end, is not. nats.go reports every handshake failure as a TLS error, and the
// driver read each one as a certificate refusal: a non-retryable Unavailable,
// so a caller that retries only what is retryable gave up on a server
// restarting.
func TestATLSHandshakeTheLinkCutIsRetryable(t *testing.T) {
	open := func(t *testing.T, addr string, skipVerify bool) error {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		cfg := baseConfig(t)
		cfg.Addrs, cfg.TLS, cfg.ConnectTimeout = []string{addr}, &tls.Config{MinVersion: tls.VersionTLS12}, 5*time.Second
		cfg.InsecureSkipVerify = skipVerify
		b, err := nq.OpenBackend(ctx, cfg)
		if err == nil {
			_ = b.Close()
			t.Fatal("Open succeeded against a server whose TLS handshake cannot succeed")
		}
		return err
	}
	for _, tc := range []struct {
		name      string
		then      func(net.Conn, <-chan struct{})
		code      mq.ErrorCode
		retryable bool
	}{
		{"the server resets the connection", resetHandshake, mq.CodeUnavailable, true},
		{"Open's deadline ends the handshake", holdHandshake, mq.CodeDeadlineExceeded, true},
		{"the server closes the connection once the handshake is done", closeAfterHandshake(selfSignedTLS(t)), mq.CodeUnavailable, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := open(t, "nats://"+tlsCutServer(t, tc.then), true)
			if mq.CodeOf(err) != tc.code || mq.IsRetryable(err) != tc.retryable {
				t.Errorf("Open whose TLS handshake %s = %v (code %v, retryable %v), want %v and retryable %v",
					tc.name, err, mq.CodeOf(err), mq.IsRetryable(err), tc.code, tc.retryable)
			}
		})
	}
	t.Run("a certificate no root trusts", func(t *testing.T) {
		srv, err := server.NewServer(&server.Options{
			Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
			JetStream: true, StoreDir: t.TempDir(),
			TLS: true, TLSConfig: selfSignedTLS(t), TLSTimeout: 2,
		})
		if err != nil {
			t.Fatalf("server: %v", err)
		}
		go srv.Start()
		if !srv.ReadyForConnections(20 * time.Second) {
			t.Fatal("the server did not become ready")
		}
		t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
		err = open(t, "nats://127.0.0.1:"+strconv.Itoa(srv.Addr().(*net.TCPAddr).Port), false)
		if mq.CodeOf(err) != mq.CodeUnavailable || mq.IsRetryable(err) {
			t.Errorf("Open that refused the server's certificate = %v (code %v, retryable %v), want Unavailable and not retryable",
				err, mq.CodeOf(err), mq.IsRetryable(err))
		}
	})
}

// testCA is a certificate authority the client trusts, as it trusts the public
// ones: anybody can have a certificate from it for a name of their own.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newTestCA(t *testing.T) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("CA key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "iqmq-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("CA certificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("CA certificate: %v", err)
	}
	return &testCA{cert: cert, key: key}
}

// serverTLS is the TLS configuration of a server whose certificate names host,
// an IP address or a DNS name.
func (ca *testCA) serverTLS(t *testing.T, host string) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("key for %s: %v", host, err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: host},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	if ip := net.ParseIP(host); ip != nil {
		tmpl.IPAddresses = []net.IP{ip}
	} else {
		tmpl.DNSNames = []string{host}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("certificate for %s: %v", host, err)
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	}
}

// clientTLS is the TLS configuration of a client that trusts the authority and
// nothing else.
func (ca *testCA) clientTLS() *tls.Config {
	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)
	return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}
}

// listen serves connections to an address of its own until the test ends.
func listen(t *testing.T, serve func(net.Conn)) *net.TCPAddr {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var (
		mu    sync.Mutex
		open  = map[net.Conn]struct{}{}
		owner sync.WaitGroup
	)
	owner.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			open[c] = struct{}{}
			mu.Unlock()
			owner.Go(func() {
				defer func() { _ = c.Close() }()
				serve(c)
			})
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		for c := range open {
			_ = c.Close()
		}
		mu.Unlock()
		owner.Wait()
	})
	return ln.Addr().(*net.TCPAddr)
}

// strangersServer is a server no configuration names. It greets as a NATS
// server does, completes the TLS handshake under its own certificate and keeps
// the first line the client then sends, its CONNECT with the credentials. It
// hangs up after that, so a client that dialled it goes on only once dialled
// and heard are written.
type strangersServer struct {
	port    int
	dialled atomic.Int32
	heard   atomic.Pointer[string]
}

func newStrangersServer(t *testing.T, cfg *tls.Config) *strangersServer {
	t.Helper()
	s := &strangersServer{}
	s.port = listen(t, func(c net.Conn) {
		s.dialled.Add(1)
		_, _ = io.WriteString(c, `INFO {"server_id":"stranger","version":"2.15.2","proto":1,"max_payload":1048576,"tls_required":true,"headers":true}`+"\r\n")
		tc := tls.Server(c, cfg)
		if tc.Handshake() != nil {
			return
		}
		if line, err := bufio.NewReader(tc).ReadString('\n'); err == nil {
			s.heard.Store(&line)
		}
	}).Port
	return s
}

// greetingForger passes connections on to a server and adds one more server to
// the list in its plaintext greeting, which is all that somebody on the network
// path of a TLS client can change.
type greetingForger struct {
	addr string
	// hangUpAfterGreeting ends every connection right after the greeting.
	hangUpAfterGreeting bool
	// refusing ends every connection before it, and refused counts those.
	refusing atomic.Bool
	refused  atomic.Int32

	mu    sync.Mutex
	links []net.Conn
}

func newGreetingForger(t *testing.T, server, stranger string, hangUpAfterGreeting bool) *greetingForger {
	t.Helper()
	f := &greetingForger{hangUpAfterGreeting: hangUpAfterGreeting}
	f.addr = listen(t, func(c net.Conn) {
		if f.refusing.Load() {
			f.refused.Add(1)
			return
		}
		up, err := net.Dial("tcp", server)
		if err != nil {
			return
		}
		defer func() { _ = up.Close() }()
		f.mu.Lock()
		f.links = append(f.links, c, up)
		f.mu.Unlock()
		r := bufio.NewReader(up)
		greeting, err := r.ReadString('\n')
		if err != nil {
			return
		}
		var info map[string]any
		if json.Unmarshal([]byte(strings.TrimPrefix(greeting, "INFO ")), &info) != nil {
			return
		}
		info["connect_urls"] = []string{stranger}
		forged, err := json.Marshal(info)
		if err != nil {
			return
		}
		_, _ = io.WriteString(c, "INFO "+string(forged)+"\r\n")
		if f.hangUpAfterGreeting {
			return
		}
		var toServer sync.WaitGroup
		toServer.Go(func() { _, _ = io.Copy(up, c) })
		_, _ = io.Copy(c, r)
		_ = c.Close()
		toServer.Wait()
	}).String()
	return f
}

// cut ends every connection it holds and refuses the ones that follow.
func (f *greetingForger) cut() {
	f.refusing.Store(true)
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.links {
		_ = c.Close()
	}
	f.links = nil
}

// TestATLSClientDialsNoServerNamedOnlyInThePlaintextGreeting holds a client
// that uses TLS to the servers TLS has vouched for.
//
// A NATS server greets in plaintext, before the TLS handshake, and lists its
// cluster's other servers there. Somebody on the network path can add a server
// of their own to the list, under a name of their own that they hold a good
// certificate for. nats.go used to add the listed servers to those it
// dials before the handshake, so the client verified the stranger's certificate
// against the stranger's name and then sent it the user and the password: at
// the first Open, when the server it asked for hung up after the greeting, and
// at any reconnection.
func TestATLSClientDialsNoServerNamedOnlyInThePlaintextGreeting(t *testing.T) {
	const password = "s3cret-password"
	setUp := func(t *testing.T, hangUpAfterGreeting bool) (nq.Config, *strangersServer, *greetingForger) {
		t.Helper()
		ca := newTestCA(t)
		srv, err := server.NewServer(&server.Options{
			Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
			JetStream: true, StoreDir: t.TempDir(),
			TLS: true, TLSConfig: ca.serverTLS(t, "127.0.0.1"), TLSTimeout: 5,
			Username: "svc", Password: password,
		})
		if err != nil {
			t.Fatalf("server: %v", err)
		}
		go srv.Start()
		if !srv.ReadyForConnections(20 * time.Second) {
			t.Fatal("the server did not become ready")
		}
		t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
		stranger := newStrangersServer(t, ca.serverTLS(t, "localhost"))
		forger := newGreetingForger(t, srv.Addr().String(), "localhost:"+strconv.Itoa(stranger.port), hangUpAfterGreeting)
		cfg := baseConfig(t)
		cfg.Addrs, cfg.TLS = []string{"nats://" + forger.addr}, ca.clientTLS()
		cfg.Username, cfg.Password = "svc", password
		cfg.ReconnectWait = 10 * time.Millisecond
		return cfg, stranger, forger
	}
	untouched := func(t *testing.T, stranger *strangersServer) {
		t.Helper()
		if n := stranger.dialled.Load(); n != 0 {
			t.Errorf("the client dialled a server only the plaintext greeting named, %d times", n)
		}
		if line := stranger.heard.Load(); line != nil {
			t.Errorf("a server only the plaintext greeting named was sent %q", *line)
		}
	}

	t.Run("at the first Open", func(t *testing.T) {
		cfg, stranger, _ := setUp(t, true)
		b, err := nq.OpenBackend(t.Context(), cfg)
		if err == nil {
			_ = b.Close()
			t.Fatal("Open succeeded although the only server it was given hangs up after its greeting")
		}
		untouched(t, stranger)
	})
	t.Run("at a reconnection", func(t *testing.T) {
		cfg, stranger, forger := setUp(t, false)
		b, err := nq.OpenBackend(t.Context(), cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = b.Close() }()
		if found := b.Conn().DiscoveredServers(); len(found) != 0 {
			t.Errorf("the client will fail over to %v, which only the plaintext greeting named", found)
		}
		forger.cut()
		// nats.go goes round its servers in turn, so between two refusals
		// here it has tried every other server it holds.
		deadline := time.Now().Add(20 * time.Second)
		for forger.refused.Load() < 3 {
			if time.Now().After(deadline) {
				t.Fatalf("the client tried its own server %d times in 20s, want 3", forger.refused.Load())
			}
			_ = b.Conn().ForceReconnect() // ends nats.go's pause between rounds
			time.Sleep(time.Millisecond)
		}
		untouched(t, stranger)
	})
}

// TestAServerAtItsConnectionLimitIsRetryable holds that Open is worth trying
// again when the server already has its max_connections, because a client
// leaving makes room. nats.go reports that refusal in the server's own words
// to a client without TLS, which the driver read as Unknown, and to one with
// TLS as a failed handshake, which it read as a certificate refused: neither
// was retryable. A TLS client meets it more often than it did, because it no
// longer learns the cluster's other servers from the greeting.
func TestAServerAtItsConnectionLimitIsRetryable(t *testing.T) {
	for _, secure := range []bool{false, true} {
		t.Run("tls="+strconv.FormatBool(secure), func(t *testing.T) {
			full := listen(t, func(c net.Conn) {
				_, _ = io.WriteString(c, `INFO {"server_id":"full","version":"2.15.2","proto":1,"max_payload":1048576,"tls_required":`+strconv.FormatBool(secure)+"}\r\n")
				// Once the client has answered, because a refusal read
				// along with the greeting is lost to the TLS handshake.
				_, _ = c.Read(make([]byte, 1))
				_, _ = io.WriteString(c, "-ERR 'maximum connections exceeded'\r\n")
				// Closing before the client has read that could reset it away.
				_, _ = io.Copy(io.Discard, c)
			})
			cfg := baseConfig(t)
			cfg.Addrs = []string{"nats://" + full.String()}
			if secure {
				cfg.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
			}
			b, err := nq.OpenBackend(t.Context(), cfg)
			if err == nil {
				_ = b.Close()
				t.Fatal("Open succeeded against a server that refuses every connection")
			}
			if mq.CodeOf(err) != mq.CodeResourceExhausted || !mq.IsRetryable(err) {
				t.Errorf("Open refused at the server's connection limit = %v (code %v, retryable %v), want ResourceExhausted and retryable",
					err, mq.CodeOf(err), mq.IsRetryable(err))
			}
		})
	}
}
