package provision

import (
	"context"
	"testing"

	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
	mycel "github.com/myceldb/mycel-go-sdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
)

func TestNativeProvisioningBorrowsOnlyExactEndpoints(t *testing.T) {
	addrs := []string{"127.0.0.1:32101", "127.0.0.1:32102"}
	opts := Options{DaemonAddrs: addrs, VerifiedEndpoints: map[string]VerifiedEndpoint{}}
	for i, addr := range addrs {
		// Construct a client without making any RPCs or opening a listener.
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		opts.VerifiedEndpoints[addr] = VerifiedEndpoint{Admin: &mycel.AdminClient{Conn: conn}, TLSCAFile: []string{"voter-0.pem", "voter-1.pem"}[i]}
	}
	for _, addr := range addrs {
		admin, release, err := openScenarioAdmin(context.Background(), addr, opts)
		if err != nil || admin != opts.VerifiedEndpoints[addr].Admin {
			t.Fatalf("did not borrow the exact endpoint: %v", err)
		}
		release()
		if admin.Conn.GetState() != connectivity.Idle {
			t.Fatal("borrowed admin was closed or dialed")
		}
	}
	// Even a valid client belonging to a different address must not be used.
	opts.VerifiedEndpoints[addrs[1]] = opts.VerifiedEndpoints[addrs[0]]
	if _, err := PlanScenario(spec.ResolvedScenario{}, opts); err == nil {
		t.Fatal("native planning accepted a mismatched endpoint")
	}
	delete(opts.VerifiedEndpoints, addrs[1])
	if _, _, err := openScenarioAdmin(context.Background(), addrs[1], opts); err == nil {
		t.Fatal("native provisioning accepted an unverified endpoint")
	}
}
