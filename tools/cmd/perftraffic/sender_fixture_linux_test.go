package main

import (
	"context"
	"testing"

	"github.com/gomaja/go-m3ua"
	"github.com/gomaja/go-sctp"
)

// runSenderWithoutTransportCongestion isolates accounting/drain tests from the
// independent backlog-derived local-user gate, using the public configuration.
func runSenderWithoutTransportCongestion(t *testing.T, ctx context.Context, config commandConfig) (combinedResult, error) {
	t.Helper()
	endpointConfig := senderEndpointConfig(config)
	endpointConfig.TransportCongestion = &m3ua.TransportCongestionConfig{Disabled: true}
	endpoint, err := m3ua.NewEndpoint(endpointConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = endpoint.Close() }()
	return runDirectSender(ctx, config, endpoint)
}

type cohortConnector struct{ m3uaConnector }

func (connector cohortConnector) Dial(ctx context.Context, network string, local, remote *sctp.Addr, config *m3ua.AssociationConfig) (*m3ua.Association, error) {
	copied := *config
	copied.TAck = cohortTAck
	return connector.m3uaConnector.Dial(ctx, network, local, remote, &copied)
}
