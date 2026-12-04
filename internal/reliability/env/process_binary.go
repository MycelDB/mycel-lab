package env

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"debug/buildinfo"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

const maxProcessBinaryBytes = 256 << 20

type processBinaryEvidence struct {
	SHA256      string `json:"sha256"`
	GOOS        string `json:"goos"`
	GOARCH      string `json:"goarch"`
	GoVersion   string `json:"goVersion"`
	Version     string `json:"version"`
	VCSRevision string `json:"vcsRevision,omitempty"`
	VCSModified *bool  `json:"vcsModified,omitempty"`
}

func stageProcessBinary(ctx context.Context, source, dest string) (*processBinaryEvidence, error) {
	info, err := os.Lstat(source)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 || info.Size() <= 0 || info.Size() > maxProcessBinaryBytes {
		return nil, errors.New("process binary must be a regular executable file (not a symlink), at most 256 MiB")
	}
	in, err := os.Open(source)
	if err != nil {
		return nil, errors.New("open selected process binary")
	}
	defer in.Close()
	if selected, err := in.Stat(); err != nil || !os.SameFile(info, selected) {
		return nil, errors.New("selected process binary changed before staging")
	}
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o500)
	if err != nil {
		return nil, errors.New("create staged process binary")
	}
	h := sha256.New()
	n, copyErr := io.Copy(io.MultiWriter(out, h), io.LimitReader(processContextReader{ctx: ctx, r: in}, maxProcessBinaryBytes+1))
	if errors.Join(copyErr, out.Close()) != nil || n != info.Size() {
		return nil, errors.New("copy selected process binary")
	}
	build, err := buildinfo.ReadFile(dest)
	if err != nil || build.Path != "github.com/myceldb/mycel/cmd/myceld" || !strings.EqualFold(build.Main.Path, "github.com/myceldb/mycel") {
		return nil, errors.New("process binary is not a Go myceld build")
	}
	evidence := &processBinaryEvidence{SHA256: hex.EncodeToString(h.Sum(nil)), GoVersion: build.GoVersion, Version: build.Main.Version}
	for _, setting := range build.Settings {
		switch setting.Key {
		case "GOOS":
			evidence.GOOS = setting.Value
		case "GOARCH":
			evidence.GOARCH = setting.Value
		case "vcs.revision":
			if _, err := hex.DecodeString(setting.Value); err == nil && (len(setting.Value) == 40 || len(setting.Value) == 64) {
				evidence.VCSRevision = setting.Value
			}
		case "vcs.modified":
			if setting.Value == "true" || setting.Value == "false" {
				v := setting.Value == "true"
				evidence.VCSModified = &v
			}
		}
	}
	if evidence.GOOS != runtime.GOOS || evidence.GOARCH != runtime.GOARCH {
		return nil, errors.New("process binary GOOS/GOARCH does not match this host")
	}
	return evidence, nil
}

type processContextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r processContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

func makeProcessSigningKey() string {
	var key [32]byte
	rand.Read(key[:])
	return base64.StdEncoding.EncodeToString(key[:])
}

// Pin a run-specific trust root even on loopback; a binder that wins the handoff
// must never receive a bootstrap password or an actor token. Each voter has
// a distinct key; only the public leaves are shared for inter-voter TLS.
func writeProcessPeerRoots(path string, nodes []*processNode) error {
	var bundle []byte
	for _, n := range nodes {
		leaf, err := os.ReadFile(n.caFile())
		if err != nil {
			return errors.New("load process peer trust anchor")
		}
		bundle = append(bundle, leaf...)
	}
	if err := os.WriteFile(path, bundle, 0o600); err != nil {
		return errors.New("write process peer trust bundle")
	}
	return nil
}

func writeProcessTLS(dir string) error {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return errors.New("generate process TLS key")
	}
	now := time.Now()
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: now.Add(-5 * time.Minute), NotAfter: now.Add(24 * time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		return errors.New("generate process TLS certificate")
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return errors.New("encode process TLS key")
	}
	if os.WriteFile(filepath.Join(dir, "cert.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600) != nil ||
		os.WriteFile(filepath.Join(dir, "key.pem"), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600) != nil {
		return errors.New("write private process TLS files")
	}
	return nil
}
