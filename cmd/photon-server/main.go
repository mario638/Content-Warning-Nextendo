package main

import (
	"errors"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"contentwarning-photon/internal/photon"
)

func main() {
	nsListen := flag.String("nameserver", ":5058", "UDP address the name server listens on")
	masterListen := flag.String("master", ":5055", "UDP address the master server listens on")
	gameListen := flag.String("game", ":5056", "UDP address the game server listens on")
	advertise := flag.String("advertise", "", "address clients reach this machine on; leave empty for 127.0.0.1")
	region := flag.String("region", "eu", "region code the name server announces")
	verbose := flag.Bool("verbose", false, "log each session and, once per second, the rate of repeated events")
	trace := flag.Bool("trace", false, "log every datagram, command and message (very noisy, needs -verbose context)")
	flag.Parse()

	logger := log.New(os.Stdout, "", log.LstdFlags|log.Lmicroseconds)
	host := *advertise
	if host == "" {
		host = "127.0.0.1"
	}
	masterAddr := net.JoinHostPort(host, port(*masterListen, "5055"))
	gameAddr := net.JoinHostPort(host, port(*gameListen, "5056"))

	cfg := func(listen string) photon.Config {
		return photon.Config{ListenAddr: listen, Verbose: *verbose, Trace: *trace}
	}

	tokens := photon.NewTokenStore()
	cluster := photon.NewCluster(tokens, gameAddr, logger)
	servers := []*photon.Server{
		photon.NewNameServer(cfg(*nsListen), *region, masterAddr, tokens, logger).Server(),
		photon.NewRealtime(cfg(*masterListen), photon.PhaseMaster, cluster, logger).Server(),
		photon.NewRealtime(cfg(*gameListen), photon.PhaseGame, cluster, logger).Server(),
	}
	for _, srv := range servers {
		if err := srv.Listen(); err != nil {
			logger.Fatalf("%s: %v", srv.Name(), err)
		}
	}

	logger.Printf("name server %s, master %s, game %s", net.JoinHostPort(host, port(*nsListen, "5058")), masterAddr, gameAddr)
	logger.Printf("hosts entry: %s ns.photonengine.io", host)

	errCh := make(chan error, len(servers))
	for _, srv := range servers {
		go func(srv *photon.Server) { errCh <- srv.Serve() }(srv)
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, net.ErrClosed) {
			logger.Fatalf("server stopped: %v", err)
		}
	case <-stop:
		logger.Printf("shutting down")
	}
	for _, srv := range servers {
		srv.Close()
	}
}

func port(listen, fallback string) string {
	if _, p, err := net.SplitHostPort(listen); err == nil && p != "" {
		return p
	}
	return fallback
}
