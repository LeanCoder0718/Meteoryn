package httpclient

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	parametros "github.com/LeanCoder0718/Meteoryn/HTTPClient/Parametros"
)

// ============================================================
// LIFECYCLE â€” POOL DE SESIONES CON SALUD Y ROTACIÃ“N
// ============================================================
//
// LifecycleManager mantiene un pool de SessionHandle reutilizables.
// Cada handle envuelve una Session (transporte + jar + proxy +
// stickyID propios) con metadatos de ciclo de vida:
//
//	- MaxRequestsPerSession: peticiones mÃ¡ximas antes de rotar.
//	- MaxSessionAge:         edad mÃ¡xima antes de rotar.
//	- MaxConsecutiveErrors:  errores seguidos antes de destruir.
//	- AutoResetOnRelease:    limpia cookies al liberar (entre combos).
//	- EnablePreWarm:         crea sesiÃ³n de reemplazo en background.
//
// Las sesiones NO sanas se retiran a una drainQueue que las cierra
// de forma asÃ­ncrona, sin bloquear al worker que la descartÃ³.

// SessionHandle envuelve una Session con metadatos de ciclo de vida.
type SessionHandle struct {
	Session         *Session
	ID              string
	CreatedAt       time.Time
	RequestCount    atomic.Uint64
	SuccessCount    atomic.Uint64
	ConsecutiveErrs atomic.Uint32
	IsRetired       atomic.Bool
}

// NewSessionHandle envuelve una sesiÃ³n reciÃ©n creada.
func NewSessionHandle(s *Session) *SessionHandle {
	return &SessionHandle{
		Session:   s,
		ID:        NewStickyID(),
		CreatedAt: time.Now(),
	}
}

// IsHealthy evalÃºa si la sesiÃ³n cumple la polÃ­tica de LifecycleConfig.
func (h *SessionHandle) IsHealthy(cfg parametros.LifecycleConfig) bool {
	if h == nil || h.IsRetired.Load() || h.Session == nil {
		return false
	}
	if cfg.MaxRequestsPerSession > 0 && h.RequestCount.Load() >= cfg.MaxRequestsPerSession {
		return false
	}
	if cfg.MaxSessionAge > 0 && time.Since(h.CreatedAt) >= cfg.MaxSessionAge {
		return false
	}
	if cfg.MaxConsecutiveErrors > 0 && h.ConsecutiveErrs.Load() >= cfg.MaxConsecutiveErrors {
		return false
	}
	return true
}

// LifecycleManager administra el pool de sesiones.
type LifecycleManager struct {
	cfg         *parametros.Config
	sessionOpts []SessionOption
	pool        chan *SessionHandle
	drainQueue  chan *SessionHandle

	closed    atomic.Bool
	wg        sync.WaitGroup
	prewarmWg sync.WaitGroup
	drainMu   sync.Mutex // serializa envÃ­os a drainQueue vs Close()

	createdCount atomic.Uint64
	reusedCount  atomic.Uint64
	retiredCount atomic.Uint64
	preWarmCount atomic.Uint64
}

// NewLifecycleManager construye el gestor. poolSize acota el canal de
// sesiones en espera; la creaciÃ³n bajo demanda no tiene tope propio
// (la concurrencia real la limita workers.Pool).
func NewLifecycleManager(cfg *parametros.Config, poolSize int, sessionOpts ...SessionOption) (*LifecycleManager, error) {
	if cfg == nil {
		cfg = parametros.Default()
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("lifecycle: config invÃ¡lida: %w", err)
	}
	if poolSize <= 0 {
		poolSize = 10
	}

	m := &LifecycleManager{
		cfg:         cfg.Clone(),
		sessionOpts: append([]SessionOption{}, sessionOpts...),
		pool:        make(chan *SessionHandle, poolSize*4),
		drainQueue:  make(chan *SessionHandle, poolSize*4),
	}

	m.wg.Add(1)
	go m.drainWorker()

	return m, nil
}

// Acquire obtiene una sesiÃ³n sana: primero del pool (reuso), si no
// crea una nueva. Nunca bloquea indefinidamente: el ctx solo se
// consulta antes de crear.
func (m *LifecycleManager) Acquire(ctx context.Context) (*SessionHandle, error) {
	if m.closed.Load() {
		return nil, parametros.ErrPoolClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	for {
		select {
		case h := <-m.pool:
			if h.IsHealthy(m.cfg.Lifecycle) {
				m.reusedCount.Add(1)
				return h, nil
			}
			// SesiÃ³n insana: retirarla y reintentar la adquisiciÃ³n
			// (otra del pool o una nueva).
			m.retire(h)
		default:
			return m.createHandle()
		}
	}
}

// createHandle construye una sesiÃ³n nueva.
func (m *LifecycleManager) createHandle() (*SessionHandle, error) {
	s, err := NewSession(m.cfg, m.sessionOpts...)
	if err != nil {
		return nil, err
	}
	m.createdCount.Add(1)
	return NewSessionHandle(s), nil
}

// Release devuelve la sesiÃ³n al pool o la retira si estÃ¡ insana.
// execErr != nil cuenta como fallo para MaxConsecutiveErrors.
// Debe llamarse exactamente una vez por Acquire.
func (m *LifecycleManager) Release(h *SessionHandle, execErr error) {
	if h == nil {
		return
	}
	if m.closed.Load() {
		// Manager cerrado: la sesiÃ³n checked-out no vuelve al pool;
		// hay que cerrarla inline o su transporte/conexiones quedan
		// huÃ©rfanas hasta que el proceso termine.
		if h.Session != nil {
			h.Session.Close()
		}
		return
	}

	h.RequestCount.Add(1)
	if execErr == nil {
		h.SuccessCount.Add(1)
		h.ConsecutiveErrs.Store(0)
	} else {
		for {
			cur := h.ConsecutiveErrs.Load()
			if h.ConsecutiveErrs.CompareAndSwap(cur, cur+1) {
				break
			}
		}
	}

	// AutoResetOnRelease: la sesiÃ³n vuelve al pool ya limpia â€”
	// cookies borradas y, si RotateIdentityOnReset, huella nueva
	// (builder + stickyID + conexiÃ³n). AsÃ­ el prÃ³ximo Acquire
	// recibe una sesiÃ³n lista sin estado del combo anterior.
	if execErr == nil && m.cfg.Lifecycle.AutoResetOnRelease && h.Session != nil {
		if h.Session.Jar() != nil {
			h.Session.Jar().Clear()
		}
		_ = h.Session.RestoreBaseProxy()
		if m.cfg.Lifecycle.RotateIdentityOnReset {
			_ = h.Session.RebuildIdentity()
		}
	}

	if !h.IsHealthy(m.cfg.Lifecycle) {
		m.retire(h)
		return
	}

	// Devolver al pool bajo drainMu: Close() drena el canal con el
	// mismo lock, asÃ­ ninguna sesiÃ³n puede aterrizar en el pool
	// despuÃ©s del drain (fuga de transporte). Si estÃ¡ lleno o el
	// manager cerrÃ³ entretanto, retirar/cerrar.
	m.drainMu.Lock()
	if m.closed.Load() {
		m.drainMu.Unlock()
		if h.Session != nil {
			h.Session.Close()
		}
		return
	}
	select {
	case m.pool <- h:
		m.drainMu.Unlock()
	default:
		m.drainMu.Unlock()
		m.retire(h)
	}
}

// retire marca la sesiÃ³n como retirada y la envÃ­a al drain asÃ­ncrono.
func (m *LifecycleManager) retire(h *SessionHandle) {
	if h == nil || !h.IsRetired.CompareAndSwap(false, true) {
		return
	}
	m.retiredCount.Add(1)

	m.drainMu.Lock()
	if m.closed.Load() {
		// Close() ya drenÃ³/cerrÃ³ el canal: cerrar inline.
		m.drainMu.Unlock()
		if h.Session != nil {
			h.Session.Close()
		}
		return
	}
	select {
	case m.drainQueue <- h:
		m.drainMu.Unlock()
	default:
		m.drainMu.Unlock()
		// Drain saturado: cerrar inline para no filtrar sesiones.
		if h.Session != nil {
			h.Session.Close()
		}
	}

	// Prewarm: crear reemplazo en background si estÃ¡ habilitado.
	// El envÃ­o al pool va bajo drainMu + recheck de closed: si el
	// manager cerrÃ³ mientras la sesiÃ³n se creaba, se cierra inline
	// en vez de quedar varada en el canal (fuga).
	if m.cfg.Lifecycle.EnablePreWarm {
		m.drainMu.Lock()
		if m.closed.Load() {
			m.drainMu.Unlock()
			return
		}
		m.prewarmWg.Add(1)
		m.drainMu.Unlock()

		m.preWarmCount.Add(1)
		go func() {
			defer m.prewarmWg.Done()
			nh, err := m.createHandle()
			if err != nil || nh == nil {
				return
			}
			m.drainMu.Lock()
			defer m.drainMu.Unlock()
			if m.closed.Load() {
				if nh.Session != nil {
					nh.Session.Close()
				}
				return
			}
			select {
			case m.pool <- nh:
			default:
				if nh.Session != nil {
					nh.Session.Close()
				}
			}
		}()
	}
}

// drainWorker cierra sesiones retiradas de forma asÃ­ncrona.
func (m *LifecycleManager) drainWorker() {
	defer m.wg.Done()
	for h := range m.drainQueue {
		if h != nil && h.Session != nil {
			h.Session.Close()
		}
	}
}

// FlushSessions purga todas las sesiones en espera y devuelve
// cuÃ¡ntas se cerraron. Ãštil entre rondas de reintento.
func (m *LifecycleManager) FlushSessions() int {
	if m.closed.Load() {
		return 0
	}
	closed := 0
	for {
		select {
		case h := <-m.pool:
			if h != nil {
				if h.Session != nil {
					h.Session.Close()
				}
				h.IsRetired.Store(true)
			}
			closed++
		default:
			return closed
		}
	}
}

// Stats devuelve contadores del gestor.
func (m *LifecycleManager) Stats() (created, reused, retired, prewarmed uint64) {
	return m.createdCount.Load(), m.reusedCount.Load(), m.retiredCount.Load(), m.preWarmCount.Load()
}

// PoolLen estima cuÃ¡ntas sesiones sanas hay en espera.
func (m *LifecycleManager) PoolLen() int { return len(m.pool) }

// Close cierra el manager: drena el pool, vacÃ­a el drainQueue y
// espera al worker de drenaje.
func (m *LifecycleManager) Close() {
	if !m.closed.CompareAndSwap(false, true) {
		return
	}

	// Cerrar todas las sesiones en espera y las retiradas pendientes.
	// drainMu se mantiene durante TODO el drenaje: los envÃ­os a
	// pool/drainQueue (Release, retire, prewarm) recheckean closed
	// bajo el mismo lock, asÃ­ ninguna sesiÃ³n puede quedar varada en
	// un canal ya drenado.
	m.drainMu.Lock()
	for {
		select {
		case h := <-m.pool:
			if h != nil && h.Session != nil {
				h.Session.Close()
			}
		default:
			goto poolDrained
		}
	}
poolDrained:
	for {
		select {
		case h := <-m.drainQueue:
			if h != nil && h.Session != nil {
				h.Session.Close()
			}
		default:
			close(m.drainQueue)
			m.drainMu.Unlock()
			m.wg.Wait()
			m.prewarmWg.Wait()
			return
		}
	}
}
