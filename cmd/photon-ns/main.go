package main

import (
	"flag"
	"log"
	"os"

	"contentwarning-photon/internal/photon"
)

func main() {
	listen := flag.String("listen", ":5058", "UDP address for the name server")
	master := flag.String("master", "127.0.0.1:27017", "master server address announced to clients (host:port)")
	region := flag.String("region", "eu", "region code announced to clients")
	verbose := flag.Bool("verbose", false, "log every datagram, command and message")
	flag.Parse()

	logger := log.New(os.Stdout, "", log.LstdFlags|log.Lmicroseconds)
	ns := photon.NewNameServer(photon.Config{
		ListenAddr: *listen,
		Verbose:    *verbose,
	}, *region, *master, photon.NewTokenStore(), logger)
	logger.Printf("hosts entry: %s ns.photonengine.io", hostsHint(*listen))
	if err := ns.Server().ListenAndServe(); err != nil {
		logger.Fatal(err)
	}
}

func hostsHint(listen string) string {
	host, _, err := splitHostPort(listen)
	if err != nil || host == "" || host == "0.0.0.0" || host == "::" {
		return "127.0.0.1"
	}
	return host
}

func splitHostPort(addr string) (string, string, error) {
	for i := len(addr) - 1; i >= 0; i-- {
		if addr[i] == ':' {
			return addr[:i], addr[i+1:], nil
		}
	}
	return addr, "", nil
}
