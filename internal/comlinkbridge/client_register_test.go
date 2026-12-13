package comlinkbridge

import (
	"context"
	"net"
	"testing"
)

func TestClientRegister(t *testing.T) {
	tests := []struct {
		name           string
		requested      int
		serverResponse string
		expectedMax    int
	}{
		{
			name:           "echoed max_calls",
			requested:      16,
			serverResponse: `{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"{\"number\":\"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\",\"max_calls\":16}"}]}}`,
			expectedMax:    16,
		},
		{
			name:           "omitted max_calls with requested 32",
			requested:      32,
			serverResponse: `{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"{\"number\":\"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\"}"}]}}`,
			expectedMax:    32,
		},
		{
			name:           "omitted max_calls with requested 0",
			requested:      0,
			serverResponse: `{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"{\"number\":\"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\"}"}]}}`,
			expectedMax:    1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			serverConn, clientConn := net.Pipe()
			defer serverConn.Close()
			defer clientConn.Close()

			ctx := context.Background()

			go func() {
				buf := make([]byte, 4096)
				// Read initialize
				_, _ = serverConn.Read(buf)
				// Write initialize response
				_, _ = serverConn.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"capabilities":{"experimental":{"comlink.fyi/events":{"version":1}}}}}
`))
				// Read initialized notification
				_, _ = serverConn.Read(buf)

				// Read register request
				_, _ = serverConn.Read(buf)
				// Write register response
				_, _ = serverConn.Write([]byte(tc.serverResponse + "\n"))
			}()

			cli, err := ConnectPipes(ctx, clientConn, clientConn, ClientOptions{})
			if err != nil {
				t.Fatalf("ConnectPipes failed: %v", err)
			}
			defer cli.Close()

			num, maxCalls, err := cli.Register(ctx, tc.requested)
			if err != nil {
				t.Fatalf("Register failed: %v", err)
			}
			if maxCalls != tc.expectedMax {
				t.Errorf("expected max_calls %d, got %d", tc.expectedMax, maxCalls)
			}
			if num == "" {
				t.Errorf("expected non-empty number")
			}
		})
	}
}

func TestLocalPairingConfig(t *testing.T) {
	t.Setenv("NECTERE_COMLINK_HANDSET", "/handset")
	t.Setenv("NECTERE_COMLINK_STATE", "/state")
	t.Setenv("NECTERE_COMLINK_LOCAL_CONFIG", " /state/local.json ")
	cfg, ok := ConfigFromEnv()
	if !ok || cfg.LocalConfig != "/state/local.json" {
		t.Fatal("missing local pairing config")
	}
	cfg.LocalConfig = "relative"
	if _, err := ConnectSubprocess(context.Background(), cfg, ClientOptions{}); err == nil || err.Error() != "comlinkbridge: absolute local pairing config required" {
		t.Fatal("relative config accepted", err)
	}
}
