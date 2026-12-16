package provision

import (
	"context"
	"errors"
	"fmt"
	"net/netip"

	mycel "github.com/myceldb/mycel-go-sdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

// CrashWriterOnLoopback finds the single writer assigned to an exact managed
// address. It never selects an actor for a different route.
func CrashWriterOnLoopback(assignments []ActorAssignment, addr string) (int, error) {
	ep, err := netip.ParseAddrPort(addr)
	if err != nil || !ep.Addr().IsLoopback() || ep.Port() == 0 {
		return -1, errors.New("crash read requires a managed loopback endpoint")
	}
	index := -1
	for i, a := range assignments {
		if a.DaemonAddr != addr || a.BehaviorType != "graph-transaction" {
			continue
		}
		if index >= 0 || a.ActorID == "" || a.PrincipalID == "" || a.Username == "" || a.Password == "" || a.SpaceID == "" || a.DomainID == "" {
			return -1, errors.New("crash read requires one complete original writer assignment per route")
		}
		index = i
	}
	if index < 0 {
		return -1, errors.New("crash read found no writer on the original route")
	}
	return index, nil
}

// FreshCrashReadAccess creates an independent auth session for a crash read
// on an already validated assignment. Use only the returned access token:
// shared rotating refresh tokens must stay owned by the workload clients.
func FreshCrashReadAccess(ctx context.Context, a ActorAssignment, clientName string, addSecrets func(...string)) (ActorAssignment, error) {
	cfg := mycel.Config{Addr: a.DaemonAddr, ClientName: clientName}
	opts := append(a.ApplyTLS(&cfg), grpc.WithNoProxy(), grpc.WithDisableRetry())
	client, err := mycel.Dial(ctx, cfg, opts...)
	if err != nil {
		return ActorAssignment{}, fmt.Errorf("connect (%s)", status.Code(err))
	}
	defer client.Close()
	login, err := client.Login(ctx, a.Username, a.Password)
	if err != nil {
		return ActorAssignment{}, fmt.Errorf("login (%s)", status.Code(err))
	}
	access := client.AccessToken()
	if addSecrets != nil {
		addSecrets(access, login.GetRefreshToken())
	}
	if a.PrincipalID == "" || login.GetPrincipal().GetPrincipalId() != a.PrincipalID || access == "" {
		return ActorAssignment{}, errors.New("login did not return an access token for the original writer principal")
	}
	a.Username, a.Password = "", ""
	a.AccessToken, a.RefreshToken = access, ""
	a.TokenExpires = client.AccessTokenExpireTime()
	return a, nil
}
