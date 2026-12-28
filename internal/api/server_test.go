package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/clock"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/corridor"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/crypto"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/domain"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/fixed"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/orchestrator"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/rails"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/wal"
)

func setupTestServer(t *testing.T, at time.Time) (*Server, *clock.FakeClock, []byte) {
	t.Helper()
	clk := clock.NewFakeClock(at)
	reg := corridor.DefaultRegistry()
	rtgs := rails.NewFiatRTGSRail("rtgs", clk, reg)
	dvp := rails.NewTokenizedTreasuryRail("dvp", clk)
	xrpl := rails.NewXRPLEscrowRail("xrpl", clk)
	evm := rails.NewEVMHTLCRail("evm", clk, 6)

	pool := int64(50_000_000) * fixed.Scale
	rtgs.Credit("BOC_TORONTO", "CNH", pool)
	dvp.Credit("RBC_TREASURY", "USTB", pool)
	xrpl.Credit("RIPPLE_HUB", "RLUSD", pool)
	evm.Credit("CIRCLE_MINT", "USDC", pool)

	secret := []byte("api-test-secret")
	orch, err := orchestrator.New(orchestrator.Config{
		Clock:         clk,
		Corridors:     reg,
		WAL:           wal.NewMemoryWAL(),
		WebhookSecret: secret,
		Rails: map[domain.RailType]rails.RailAdapter{
			domain.RailFiatRTGS:          rtgs,
			domain.RailTokenizedTreasury: dvp,
			domain.RailXRPLEscrow:        xrpl,
			domain.RailEVMHTLC:           evm,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	supply := map[string]int64{"CNH": pool, "USTB": pool, "RLUSD": pool, "USDC": pool}
	return NewServer(orch, clk, supply), clk, secret
}

func TestAPISettlementLifecycleIdempotencyAndWebhooks(t *testing.T) {
	srv, clk, secret := setupTestServer(t, time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC))
	h := srv.Handler()

	// 1. /healthz & /corridors
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("healthz code=%d", rr.Code)
	}
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/v1/corridors", nil))
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "CNH-RMB-CLEARING") {
		t.Fatalf("corridors unexpected: code=%d body=%s", rr.Code, rr.Body.String())
	}

	// 2. Submit PvP settlement (201 Created).
	body, _ := json.Marshal(domain.SettlementRequest{
		Mode: domain.ModePvP,
		LegA: domain.LegSpec{CorridorID: "CNH-RMB-CLEARING", Rail: domain.RailFiatRTGS, Asset: "CNH", AmountMicro: 7_200_000 * fixed.Scale, Sender: "BOC_TORONTO", Receiver: "RIPPLE_HUB"},
		LegB: domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 1_000_000 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "BOC_TORONTO"},
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/settlements", bytes.NewReader(body))
	req.Header.Set("Idempotency-Key", "api-key-1")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusCreated {
		t.Fatalf("submit expected 201, got %d body=%s", rr.Code, rr.Body.String())
	}
	var created struct {
		Saga domain.SagaRecord `json:"saga"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.Saga.State != domain.StateSettled {
		t.Fatalf("expected SETTLED, got %s", created.Saga.State)
	}

	// 3. Exact replay -> 200 OK.
	req2 := httptest.NewRequest(http.MethodPost, "/v1/settlements", bytes.NewReader(body))
	req2.Header.Set("Idempotency-Key", "api-key-1")
	rr2 := httptest.NewRecorder()
	h.ServeHTTP(rr2, req2)
	if rr2.Code != http.StatusOK {
		t.Fatalf("replay expected 200, got %d", rr2.Code)
	}

	// 4. Payload mismatch with same Idempotency-Key -> 409 Conflict.
	diffBody, _ := json.Marshal(domain.SettlementRequest{
		Mode: domain.ModePvP,
		LegA: domain.LegSpec{CorridorID: "CNH-RMB-CLEARING", Rail: domain.RailFiatRTGS, Asset: "CNH", AmountMicro: 999 * fixed.Scale, Sender: "BOC_TORONTO", Receiver: "RIPPLE_HUB"},
		LegB: domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 140 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "BOC_TORONTO"},
	})
	req3 := httptest.NewRequest(http.MethodPost, "/v1/settlements", bytes.NewReader(diffBody))
	req3.Header.Set("Idempotency-Key", "api-key-1")
	rr3 := httptest.NewRecorder()
	h.ServeHTTP(rr3, req3)
	if rr3.Code != http.StatusConflict {
		t.Fatalf("conflict expected 409, got %d", rr3.Code)
	}

	// 5. Cut-off breach -> 422 Unprocessable Entity.
	clk.Set(time.Date(2026, 12, 28, 21, 50, 0, 0, time.UTC)) // 16:50 EST
	reqCut := httptest.NewRequest(http.MethodPost, "/v1/settlements", bytes.NewReader(body))
	reqCut.Header.Set("Idempotency-Key", "api-key-cutoff")
	rrCut := httptest.NewRecorder()
	h.ServeHTTP(rrCut, reqCut)
	if rrCut.Code != http.StatusUnprocessableEntity {
		t.Fatalf("cutoff expected 422, got %d body=%s", rrCut.Code, rrCut.Body.String())
	}

	// 6. Webhook HMAC validation (401 invalid, 200 valid, 200 duplicate).
	cbPayload := []byte(`{"saga_id":"` + created.Saga.ID + `","leg_role":"B","event_type":"RELEASE_FINALIZED","tx_id":"tx1","block_hash":"bh1"}`)
	badCB := httptest.NewRequest(http.MethodPost, "/v1/callbacks/XRPL_ESCROW", bytes.NewReader(cbPayload))
	badCB.Header.Set("X-Webhook-Signature", "bad")
	rrBad := httptest.NewRecorder()
	h.ServeHTTP(rrBad, badCB)
	if rrBad.Code != http.StatusUnauthorized {
		t.Fatalf("bad hmac expected 401, got %d", rrBad.Code)
	}

	sig := crypto.SignWebhookHMAC(secret, cbPayload)
	goodCB := httptest.NewRequest(http.MethodPost, "/v1/callbacks/XRPL_ESCROW", bytes.NewReader(cbPayload))
	goodCB.Header.Set("X-Webhook-Signature", sig)
	rrGood := httptest.NewRecorder()
	h.ServeHTTP(rrGood, goodCB)
	if rrGood.Code != http.StatusOK {
		t.Fatalf("good hmac expected 200, got %d body=%s", rrGood.Code, rrGood.Body.String())
	}

	dupCB := httptest.NewRequest(http.MethodPost, "/v1/callbacks/XRPL_ESCROW", bytes.NewReader(cbPayload))
	dupCB.Header.Set("X-Webhook-Signature", sig)
	rrDup := httptest.NewRecorder()
	h.ServeHTTP(rrDup, dupCB)
	if rrDup.Code != http.StatusOK || !strings.Contains(rrDup.Body.String(), `"duplicate":true`) {
		t.Fatalf("duplicate webhook expected duplicate=true, got %d body=%s", rrDup.Code, rrDup.Body.String())
	}

	// 7. /v1/audit/invariants & /metrics
	rrInv := httptest.NewRecorder()
	h.ServeHTTP(rrInv, httptest.NewRequest(http.MethodGet, "/v1/audit/invariants", nil))
	if rrInv.Code != http.StatusOK || !strings.Contains(rrInv.Body.String(), `"healthy":true`) {
		t.Fatalf("invariants unhealthy: code=%d body=%s", rrInv.Code, rrInv.Body.String())
	}
	rrMet := httptest.NewRecorder()
	h.ServeHTTP(rrMet, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rrMet.Code != http.StatusOK || !strings.Contains(rrMet.Body.String(), "pvp_sagas_settled_total 1") ||
		!strings.Contains(rrMet.Body.String(), "pvp_duplicate_callbacks_dropped_total 1") {
		t.Fatalf("unexpected /metrics output:\n%s", rrMet.Body.String())
	}
}
