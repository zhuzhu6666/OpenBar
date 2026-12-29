package mt5conn

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"github.com/voorz/mtapi"
	"time"
)

const bybitPin = "837757f4fc38c36f8ae096a44c3a5fe83fc2cbf8c2ca1d5ee6edbd5a1218c455"

func Verify(s tls.ConnectionState) error {
	if len(s.PeerCertificates) > 0 {
		leaf := s.PeerCertificates[0]
		now := time.Now()
		if fmt.Sprintf("%x", sha256.Sum256(leaf.Raw)) == bybitPin && !now.Before(leaf.NotBefore) && now.Before(leaf.NotAfter) {
			return nil
		}
	}
	return fmt.Errorf("MT5: TLS certificate mismatch or expired")
}

// Dial pins the self-signed Live-2 leaf before authentication.
func Dial(ctx context.Context, id uint64, pass string, reconnect bool) (*mtapi.Client, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true, VerifyConnection: Verify}
	return mtapi.Dial(ctx, mtapi.Config{Server: "Bybit-Live-2", Host: "13.159.106.181:443", Login: id, Password: pass, TLSConfig: cfg, AutoReconnect: reconnect, Timeout: 15 * time.Second})
}
