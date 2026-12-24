package m3ua

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

// Include both association workers and the Linux SCTP transport in each sample.
func BenchmarkSCTPLoopback(b *testing.B) {
	asp, sgp := socketBufferPeers(b, NewListenerConfig(mcSGPConfig()), mcASPConfig(1))
	ctx, cancel := context.WithTimeout(b.Context(), 20*time.Second)
	defer cancel()
	req := DataRequest{AS: associationScope(asp, 1), ProtocolData: testProtocolData(bytes.Repeat([]byte{0x5a}, 128))}
	b.SetBytes(int64(len(req.ProtocolData.Data)))
	for b.Loop() {
		if _, err := asp.WriteData(req); err != nil {
			b.Fatal(err)
		}
		msg, err := sgp.ReadData(ctx)
		if err != nil {
			b.Fatal(err)
		}
		if !bytes.Equal(msg.ProtocolData.Data, req.ProtocolData.Data) {
			b.Fatal("DATA payload changed")
		}
	}
}

// Race a blocked read and a stream of successful writes with local close.
// The peer's first delivery proves that both socket workers are running.
func TestConcurrentReadWriteCloseSCTP(t *testing.T) {
	asp, sgp := socketBufferPeers(t, NewListenerConfig(mcSGPConfig()), mcASPConfig(1))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	req := DataRequest{AS: associationScope(asp, 1), ProtocolData: testProtocolData([]byte("pending"))}
	reading := make(chan struct{})
	readDone := make(chan error, 1)
	go func() {
		close(reading)
		_, err := asp.ReadData(ctx)
		readDone <- err
	}()
	<-reading
	writeDone := make(chan error, 1)
	go func() {
		for {
			if _, err := asp.WriteDataContext(ctx, req); err != nil {
				writeDone <- err
				return
			}
		}
	}()
	first, err := sgp.ReadData(ctx)
	if err != nil || !bytes.Equal(first.ProtocolData.Data, req.ProtocolData.Data) {
		t.Fatalf("first transfer: %v", err)
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- asp.Close() }()
	for name, c := range map[string]<-chan error{"close": closeDone, "read": readDone, "write": writeDone} {
		select {
		case err := <-c:
			if name == "close" && err != nil {
				t.Errorf("Close: %v", err)
			}
			if name == "read" && !errors.Is(err, ErrNotEstablished) {
				t.Errorf("ReadData: %v", err)
			}
			if errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("%s reached test deadline", name)
			}
		case <-ctx.Done():
			t.Fatalf("%s blocked during Close", name)
		}
	}
	if _, err := asp.WriteData(req); err == nil {
		t.Fatal("DATA admitted after Close")
	}
}
