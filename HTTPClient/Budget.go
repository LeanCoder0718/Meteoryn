package httpclient

import (
	"context"
	"sync/atomic"
)

// ============================================================
// RETRY BUDGET POR JOB (vía context.Context)
// ============================================================
//
// RetryBudget limita el número TOTAL de reintentos que un job
// (flujo completo, no un solo Spec) puede consumir. Sin él, cada
// s.Do() tiene su propio presupuesto de MaxRetries y un pipeline
// de N requests puede disparar N×MaxRetries intentos en cascada
// — problemático cuando el fallo es sistémico (proxy caído).
//
// Uso:
//
//	budget := httpclient.NewRetryBudget(6)
//	jobCtx := httpclient.WithRetryBudget(ctx, budget)
//	// ... s.Do(jobCtx, spec) consume del mismo contador ...
//
// Cuando el presupuesto llega a 0, los siguientes reintentos se
// cortan y se devuelve el último resultado/error disponible.

// RetryBudget es un contador atómico de reintentos restantes.
type RetryBudget struct {
	remaining atomic.Int64
}

// NewRetryBudget crea un presupuesto de `max` reintentos totales.
// max <= 0 equivale a presupuesto ilimitado (TryConsume siempre true
// pero con semántica de "sin límite" — preferible no crear el budget).
func NewRetryBudget(max int) *RetryBudget {
	b := &RetryBudget{}
	b.remaining.Store(int64(max))
	return b
}

// WithRetryBudget asocia el presupuesto al contexto.
func WithRetryBudget(ctx context.Context, b *RetryBudget) context.Context {
	if ctx == nil || b == nil {
		return ctx
	}
	return context.WithValue(ctx, retryBudgetKey{}, b)
}

type retryBudgetKey struct{}

// RetryBudgetFrom recupera el presupuesto del contexto (nil si no hay).
func RetryBudgetFrom(ctx context.Context) *RetryBudget {
	if ctx == nil {
		return nil
	}
	b, _ := ctx.Value(retryBudgetKey{}).(*RetryBudget)
	return b
}

// TryConsume intenta gastar un reintento. Devuelve false cuando el
// presupuesto está agotado.
func (b *RetryBudget) TryConsume() bool {
	if b == nil {
		return true // sin budget: ilimitado
	}
	for {
		cur := b.remaining.Load()
		if cur <= 0 {
			return false
		}
		if b.remaining.CompareAndSwap(cur, cur-1) {
			return true
		}
	}
}

// Remaining informa cuántos reintentos quedan (para observabilidad).
func (b *RetryBudget) Remaining() int64 { return b.remaining.Load() }
