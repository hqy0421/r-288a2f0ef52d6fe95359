package main

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"flag"
	"fmt"
	"log"
	"math/big"
	"net/http"
	"os"
	"sync/atomic"
	"time"
)

func main() {
	var address, tlsAddress, name string
	flag.StringVar(&address, "listen", ":18081", "HTTP listen address")
	flag.StringVar(&tlsAddress, "tls-listen", "", "optional HTTPS listen address")
	flag.StringVar(&name, "name", "fixture", "service name")
	flag.Parse()
	var healthy atomic.Bool
	healthy.Store(true)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if !healthy.Load() {
			http.Error(w, "unhealthy", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"service":%q,"scheme":%q,"status":"ok"}`+"\n", name, r.URL.Scheme)
	})
	mux.HandleFunc("PUT /healthz", func(w http.ResponseWriter, r *http.Request) {
		healthy.Store(r.URL.Query().Get("healthy") != "false")
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "%s:%s\n", name, time.Now().UTC().Format(time.RFC3339Nano))
	})
	server := &http.Server{Addr: address, Handler: mux, ReadHeaderTimeout: 3 * time.Second}
	go func() {
		log.Printf("fixture %s listening on %s pid=%d", name, address, os.Getpid())
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server: %v", err)
		}
	}()
	if tlsAddress != "" {
		certificate, err := selfSignedCertificate()
		if err != nil {
			log.Fatalf("generate tls certificate: %v", err)
		}
		tlsServer := &http.Server{Addr: tlsAddress, Handler: mux, ReadHeaderTimeout: 3 * time.Second,
			TLSConfig: &tls.Config{Certificates: []tls.Certificate{certificate}}}
		go func() {
			log.Printf("fixture %s TLS listening on %s pid=%d", name, tlsAddress, os.Getpid())
			if err := tlsServer.ListenAndServeTLS("", ""); err != nil && err != http.ErrServerClosed {
				log.Fatalf("https server: %v", err)
			}
		}()
	}
	select {}
}

// selfSignedCertificate builds an ephemeral in-memory certificate so the
// fixture can offer an HTTPS health port without shipping key material.
func selfSignedCertificate() (tls.Certificate, error) {
	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return tls.Certificate{}, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return tls.Certificate{}, err
	}
	template := x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "fixture"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost", "fixture"},
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &privateKey.PublicKey, privateKey)
	if err != nil {
		return tls.Certificate{}, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(privateKey)
	if err != nil {
		return tls.Certificate{}, err
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	return tls.X509KeyPair(certPEM, keyPEM)
}
