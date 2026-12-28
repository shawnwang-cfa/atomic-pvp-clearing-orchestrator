// Package api exposes a zero-dependency Go 1.24 net/http REST API,
// HMAC-SHA256 authenticated rail webhook receiver, corridor status endpoints,
// live invariant auditor, and Prometheus text-format metrics.
package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/clock"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/corridor"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/crypto"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/domain"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/idempotency"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/orchestrator"
)

// Server wires HTTP routes to an Orchestrator instance.
type Server struct {
	orch          *orchestrator.Orchestrator
	clk           clock.Clock
	initialSupply map[string]int64
	mux           *http.ServeMux
}

// NewServer builds an HTTP Server ready for ListenAndServe or httptest.
func NewServer(orch *orchestrator.Orchestrator, clk clock.Clock, initialSupply map[string]int64) *Server {
	if clk == nil {
		clk = clock.RealClock{}
	}
	sup := make(map[string]int64, len(initialSupply))
	for k, v := range initialSupply {
		sup[k] = v
	}
	s := &Server{
		orch:          orch,
		clk:           clk,
		initialSupply: sup,
		mux:           http.NewServeMux(),
	}
	s.routes()
	return s
}

// Handler returns the root http.Handler.
func (s *Server) Handler() http.Handler { return s.mux }

func (s *Server) routes() {
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /metrics", s.handleMetrics)
	s.mux.HandleFunc("POST /v1/settlements", s.handleSubmitSettlement)
	s.mux.HandleFunc("GET /v1/settlements", s.handleListSettlements)
	s.mux.HandleFunc("GET /v1/settlements/{id}", s.handleGetSettlement)
	s.mux.HandleFunc("POST /v1/settlements/{id}/reconcile", s.handleReconcile)
	s.mux.HandleFunc("POST /v1/callbacks/{rail}", s.handleCallback)
	s.mux.HandleFunc("GET /v1/corridors", s.handleCorridors)
	s.mux.HandleFunc("GET /v1/audit/invariants", s.handleInvariants)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	railMap := s.orch.Rails()
	names := make([]string, 0, len(railMap))
	for rt := range railMap {
		names = append(names, string(rt))
	}
	slices.Sort(names)
	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "ok",
		"rails":   names,
		"wal_lsn": s.orch.WALLastLSN(),
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	m := s.orch.Metrics()
	rep := s.orch.VerifyInvariants(s.initialSupply)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)

	var b strings.Builder
	writeCounter(&b, "pvp_sagas_submitted_total", "Total PvP/DvP atomic sagas submitted.", m.Submitted)
	writeCounter(&b, "pvp_sagas_settled_total", "Total sagas settled atomically across both legs.", m.Settled)
	writeCounter(&b, "pvp_sagas_refunded_total", "Total sagas safely refunded with zero stuck principal.", m.Refunded)
	writeCounter(&b, "pvp_sagas_aborted_total", "Total sagas aborted pre-lock (e.g. RTGS cut-off breach).", m.Aborted)
	writeCounter(&b, "pvp_forward_recoveries_total", "Total post-reveal forward-recovery events.", m.ForwardRecoveries)
	writeCounter(&b, "pvp_reorgs_detected_total", "Total blockchain reorganizations detected and mitigated.", m.ReorgsDetected)
	writeCounter(&b, "pvp_duplicate_callbacks_dropped_total", "Total duplicate rail callbacks dropped.", m.DuplicateCallbacks)
	writeCounter(&b, "pvp_rpc_retries_total", "Total RPC disconnect retries handled.", m.RPCRetries)

	fmt.Fprintln(&b, "# HELP pvp_active_escrow_locked_micro_units Active escrowed principal per asset (must be 0 at rest).")
	fmt.Fprintln(&b, "# TYPE pvp_active_escrow_locked_micro_units gauge")
	assets := make([]string, 0, len(rep.EscrowedByAsset))
	for a := range rep.EscrowedByAsset {
		assets = append(assets, a)
	}
	slices.Sort(assets)
	for _, a := range assets {
		fmt.Fprintf(&b, "pvp_active_escrow_locked_micro_units{asset=%q} %d\n", a, rep.EscrowedByAsset[a])
	}
	_, _ = io.WriteString(w, b.String())
}

func (s *Server) handleSubmitSettlement(w http.ResponseWriter, r *http.Request) {
	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idemKey == "" {
		writeError(w, http.StatusBadRequest, "missing Idempotency-Key header")
		return
	}
	var req domain.SettlementRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	req.IdempotencyKey = idemKey

	rec, replay, err := s.orch.SubmitAndExecute(r.Context(), req)
	if err != nil {
		switch {
		case errors.Is(err, idempotency.ErrIdempotencyConflict):
			writeError(w, http.StatusConflict, err.Error())
		case errors.Is(err, corridor.ErrCutoffBufferBreached),
			errors.Is(err, corridor.ErrCorridorClosed),
			errors.Is(err, corridor.ErrUnknownCorridor),
			errors.Is(err, crypto.ErrUnsafeTimelockWindow):
			writeJSON(w, http.StatusUnprocessableEntity, map[string]any{
				"error": err.Error(),
				"saga":  rec,
			})
		case errors.Is(err, orchestrator.ErrInvalidSettlementRequest),
			errors.Is(err, orchestrator.ErrRailNotConfigured):
			writeError(w, http.StatusBadRequest, err.Error())
		default:
			writeJSON(w, http.StatusAccepted, map[string]any{
				"saga":    rec,
				"warning": err.Error(),
			})
		}
		return
	}
	status := http.StatusCreated
	if replay {
		status = http.StatusOK
	}
	writeJSON(w, status, map[string]any{
		"saga":              rec,
		"idempotent_replay": replay,
	})
}

func (s *Server) handleListSettlements(w http.ResponseWriter, r *http.Request) {
	stateFilter := domain.SagaState(strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("state"))))
	sagas := s.orch.ListSagas(stateFilter)
	writeJSON(w, http.StatusOK, map[string]any{
		"count": len(sagas),
		"sagas": sagas,
	})
}

func (s *Server) handleGetSettlement(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	rec, err := s.orch.GetSaga(id)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

func (s *Server) handleReconcile(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	rec, err := s.orch.Step(r.Context(), id)
	if errors.Is(err, orchestrator.ErrSagaNotFound) {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	resp := map[string]any{"saga": rec}
	if err != nil {
		resp["warning"] = err.Error()
	}
	writeJSON(w, http.StatusOK, resp)
}

type callbackBody struct {
	SagaID      string `json:"saga_id"`
	LegRole     string `json:"leg_role"`
	EventType   string `json:"event_type"`
	TxID        string `json:"tx_id"`
	LockID      string `json:"lock_id,omitempty"`
	BlockHash   string `json:"block_hash"`
	PreimageHex string `json:"preimage_hex,omitempty"`
}

func (s *Server) handleCallback(w http.ResponseWriter, r *http.Request) {
	railStr := strings.ToUpper(strings.TrimSpace(r.PathValue("rail")))
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, "failed to read body")
		return
	}
	var body callbackBody
	if err := json.Unmarshal(raw, &body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid callback JSON: "+err.Error())
		return
	}
	res, err := s.orch.HandleCallback(r.Context(), orchestrator.RailCallback{
		SagaID:       body.SagaID,
		Rail:         domain.RailType(railStr),
		LegRole:      body.LegRole,
		EventType:    body.EventType,
		TxID:         body.TxID,
		LockID:       body.LockID,
		BlockHash:    body.BlockHash,
		PreimageHex:  body.PreimageHex,
		RawPayload:   raw,
		SignatureHex: r.Header.Get("X-Webhook-Signature"),
	})
	if errors.Is(err, orchestrator.ErrInvalidSignature) {
		writeError(w, http.StatusUnauthorized, err.Error())
		return
	}
	if errors.Is(err, orchestrator.ErrSagaNotFound) {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	if err != nil {
		writeJSON(w, http.StatusAccepted, map[string]any{"result": res, "warning": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleCorridors(w http.ResponseWriter, _ *http.Request) {
	now := s.clk.Now()
	writeJSON(w, http.StatusOK, map[string]any{
		"evaluated_at": now.UTC(),
		"corridors":    s.orch.Corridors().StatusAll(now),
	})
}

func (s *Server) handleInvariants(w http.ResponseWriter, _ *http.Request) {
	rep := s.orch.VerifyInvariants(s.initialSupply)
	code := http.StatusOK
	if !rep.Healthy {
		code = http.StatusInternalServerError
	}
	writeJSON(w, code, rep)
}

func writeCounter(b *strings.Builder, name, help string, val uint64) {
	fmt.Fprintf(b, "# HELP %s %s\n", name, help)
	fmt.Fprintf(b, "# TYPE %s counter\n", name)
	fmt.Fprintf(b, "%s %d\n", name, val)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
