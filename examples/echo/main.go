// Command echo runs a loopback-only demonstration host and a separate gowebsocket process.
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/assurrussa/gowebsocket/pusher/control"
)

const (
	appID    = "demo"
	appKey   = "echo-demo"
	loopback = "127.0.0.1:0"
)

func main() {
	useTLS := flag.Bool("tls", false, "use the test certificate for WSS and signed HTTPS publication")
	flag.Parse()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, *useTLS)
	cancel()
	if err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, useTLS bool) error {
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", loopback)
	if err != nil {
		return err
	}
	defer listener.Close()
	origin := "http://" + listener.Addr().String()
	d := &demo{secret: rand.Text(), publisher: &http.Client{Timeout: 5 * time.Second}}
	if _, err := rand.Read(d.key[:]); err != nil {
		return err
	}
	authorizerToken, controlToken := rand.Text()+rand.Text(), rand.Text()+rand.Text()
	authorizer, err := control.NewAuthorizationHandler(appID, authorizerToken, d.authorize)
	if err != nil {
		return err
	}
	public := map[string]string{"address": loopback}
	if useTLS {
		public["certFile"], public["keyFile"] = "cert.pem", "key.pem"
		cert, err := os.ReadFile("cert.pem")
		if err != nil {
			return err
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(cert) {
			return errors.New("invalid test certificate")
		}
		d.publisher.Transport = &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	}
	defer d.publisher.CloseIdleConnections()
	config, err := json.Marshal(map[string]any{
		"public": public, "control": map[string]string{"address": loopback}, "allowedOrigins": []string{origin},
		"apps": []map[string]string{{
			"id": appID, "key": appKey, "secret": d.secret, "controlToken": controlToken,
			"authorizerOrigin": origin, "authorizerToken": authorizerToken,
		}},
	})
	if err != nil {
		return err
	}
	file, err := os.CreateTemp("", "gowebsocket-echo-*.json")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, err = file.Write(config)
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	return d.serve(ctx, listener, origin, controlToken, file.Name(), authorizer, useTLS)
}

func (d *demo) serve(
	ctx context.Context, listener net.Listener, origin, token, configPath string, auth http.Handler, useTLS bool,
) (err error) {
	child, stop := context.WithCancel(ctx)
	defer stop()
	cmd := exec.CommandContext(child, "./gowebsocket", "-config", configPath)
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = 12 * time.Second
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	ports := make(chan int, 2)
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		readPorts(stderr, ports)
	}()
	defer func() {
		stop()
		<-exited
		if waitErr := cmd.Wait(); waitErr != nil && !errors.Is(waitErr, context.Canceled) {
			err = errors.Join(err, waitErr)
		}
	}()
	timeout := time.NewTimer(10 * time.Second)
	defer timeout.Stop()
	var addresses [2]int
	for i := range addresses {
		select {
		case addresses[i] = <-ports:
		case <-exited:
			return errors.New("gateway exited during startup")
		case <-timeout.C:
			return errors.New("gateway startup timed out")
		case <-ctx.Done():
			return nil
		}
	}
	d.control, err = control.NewClient("http://127.0.0.1:"+strconv.Itoa(addresses[1]), appID, token)
	if err != nil {
		return err
	}
	d.endpoint = "http://127.0.0.1:" + strconv.Itoa(addresses[0])
	if useTLS {
		d.endpoint = "https://127.0.0.1:" + strconv.Itoa(addresses[0])
	}
	server := &http.Server{
		Handler: d.routes(origin, addresses[0], useTLS, auth), ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: time.Minute,
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	_, _ = io.WriteString(os.Stdout, origin+"\n")
	select {
	case <-ctx.Done():
	case <-exited:
		if ctx.Err() == nil {
			err = errors.New("gateway stopped unexpectedly")
		}
	case err = <-done:
		return err
	}
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return errors.Join(err, server.Shutdown(shutdown))
}

// Like the capacity example, let the OS assign both ports and read the public
// and control addresses in startup order. Keep draining stderr until exit.
func readPorts(stderr io.Reader, ports chan<- int) {
	scanner := bufio.NewScanner(stderr)
	remaining := 2
	for scanner.Scan() {
		line := scanner.Text()
		if remaining > 0 && strings.Contains(line, "gowebsocket listening") {
			if _, rest, ok := strings.Cut(line, "address=127.0.0.1:"); ok {
				raw, _, _ := strings.Cut(rest, " ")
				if port, err := strconv.Atoi(raw); err == nil {
					ports <- port
					remaining--
					continue
				}
			}
		}
		log.Print(line)
	}
	if err := scanner.Err(); err != nil {
		log.Printf("gateway output: %v", err)
	}
}
