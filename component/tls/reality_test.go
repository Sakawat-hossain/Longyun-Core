package tls

import (
	"crypto/ecdh"
	"crypto/rand"
	"testing"
)

func TestRealityMLKEMAutoNegotiateAndLegacyFallback(t *testing.T) {
	clearRealityMLKEMCache()
	priv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &RealityConfig{PublicKey: priv.PublicKey()}
	key := realityCacheKey(cfg, "example.com")

	if !cfg.shouldUseMLKEM(key) {
		t.Fatal("expected PQ X25519MLKEM768 auto-negotiation enabled by default")
	}

	markRealityMLKEMLegacy(key)
	if cfg.shouldUseMLKEM(key) {
		t.Fatal("expected legacy fallback once server rejected X25519MLKEM768")
	}

	disabledCfg := &RealityConfig{
		PublicKey:             priv.PublicKey(),
		DisableX25519MLKEM768: true,
	}
	if disabledCfg.shouldUseMLKEM(realityCacheKey(disabledCfg, "other.com")) {
		t.Fatal("expected DisableX25519MLKEM768 to suppress PQ key share")
	}
}
