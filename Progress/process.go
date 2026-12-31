package progress

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	GeoRoute "github.com/LeanCoder0718/Meteoryn/HTTPClient/Geo"
)

// ProcessOption define una opciÃ³n funcional para personalizar la ejecuciÃ³n de Process.
type ProcessOption func(*processConfig)

type processConfig struct {
	numWorkers            int
	workload              WorkloadType
	chunkSize             int
	maxLineBytes          int
	memoryLimitMB         int
	fineCheckpoint        bool
	maxRetries            int
	inlineRetries         int
	inlineRetryBackoff    time.Duration
	inlineRetryMaxBackoff time.Duration
	rateLimitRPS          int
	rateLimitBurst        int
	enableAutoTune        bool
	enableKeyboard        bool
	enableGeoSorting      bool
	geoSchedulingMode     GeoRoute.SchedulingMode
	metricsCounter        MetricsCounterInterface
	metricsCollector      *Collector
	tracker               *Tracker
	controlPlane          *Plane
	chunkPool             *ChunkPool
	resultHandler         ResultHandler
	lineHandler           func(lr LineResult) error
	retryClassifier       IsRetryableError
	injectCountryContext  bool
	onRoundTransition     func(round int, failedCount int)
	onProgressUpdate      func(stats Stats, lps uint64, workers int)
	rampUpDelay           time.Duration
	rampUpDelaySet        bool
	keyboardCb            KeyboardActionCallback
}

// WithGeoSorting configura la agrupaciÃ³n y ordenamiento secuencial por paÃ­s en slices en memoria.
func WithGeoSorting(enabled bool, mode ...GeoRoute.SchedulingMode) ProcessOption {
	return func(c *processConfig) {
		c.enableGeoSorting = enabled
		if len(mode) > 0 {
			c.geoSchedulingMode = mode[0]
		}
	}
}

// WithWorkers define exactamente el nÃºmero de workers pedido por el usuario (>0 sin recortes).
func WithWorkers(n int) ProcessOption {
	return func(c *processConfig) { c.numWorkers = n }
}

// WithWorkload define el perfil de carga cuando NumWorkers <= 0: WorkloadCPU (NumCPU) o WorkloadIO (NumCPU*8).
func WithWorkload(w WorkloadType) ProcessOption {
	return func(c *processConfig) { c.workload = w }
}

// WithChunkSize define el tamaÃ±o mÃ¡ximo inicial de lÃ­neas por chunk (default 1000).
func WithChunkSize(sz int) ProcessOption {
	return func(c *processConfig) { c.chunkSize = sz }
}

// WithMaxChunkSize define el tamaÃ±o mÃ¡ximo permitido por chunk en el scheduler y reader (default 1000).
func WithMaxChunkSize(sz int) ProcessOption {
	return func(c *processConfig) { c.chunkSize = sz }
}

// WithMaxLineBytes configura el lÃ­mite mÃ¡ximo por lÃ­nea al leer archivos (default 1 MB).
func WithMaxLineBytes(n int) ProcessOption {
	return func(c *processConfig) { c.maxLineBytes = n }
}

// WithMemoryLimitMB configura el tope en MB de datos vivos en colas y chunks no procesados (default 512 MB).
func WithMemoryLimitMB(mb int) ProcessOption {
	return func(c *processConfig) { c.memoryLimitMB = mb }
}

// WithFineCheckpoint habilita o deshabilita el tracking por lÃ­nea en Tracker (default false).
func WithFineCheckpoint(enabled bool) ProcessOption {
	return func(c *processConfig) { c.fineCheckpoint = enabled }
}

// WithMaxRetries define el nÃºmero de rondas de reintento en lotes (default 1).
// Estas rondas son el red de seguridad para lÃ­neas que ya agotaron sus
// reintentos en caliente (WithInlineRetries) o fallaron sin clasificar.
func WithMaxRetries(r int) ProcessOption {
	return func(c *processConfig) { c.maxRetries = r }
}

// WithInlineRetries habilita reintentos en caliente: cuando una lÃ­nea falla con
// un error reintentable, el MISMO worker la reintenta ahÃ­ mismo con backoff
// exponencial (base 100ms Ã—2 por intento, techo 5s) en vez de dejarla esperando
// a la siguiente ronda multi-pass. Cada lÃ­nea se reintenta de forma totalmente
// independiente; si agota los intentos, cae a la siguiente ronda como siempre.
// attempts = reintentos extra por lÃ­nea (0 = desactivado, default).
// Usa el mismo clasificador de WithRetryClassifier; si no se definiÃ³, todos
// los errores se consideran reintentables.
func WithInlineRetries(attempts int) ProcessOption {
	return func(c *processConfig) {
		if attempts < 0 {
			attempts = 0
		}
		c.inlineRetries = attempts
	}
}

// WithInlineRetryBackoff ajusta el backoff de los reintentos en caliente.
// base = espera del primer reintento (se duplica por intento), max = techo.
// Si se omite, defaults: 100ms base / 5s max.
func WithInlineRetryBackoff(base, max time.Duration) ProcessOption {
	return func(c *processConfig) {
		c.inlineRetryBackoff = base
		c.inlineRetryMaxBackoff = max
	}
}

// WithRateLimit configura limitaciÃ³n de tasa por segundo (RPS) mediante Token Bucket.
func WithRateLimit(rps int, burst ...int) ProcessOption {
	return func(c *processConfig) {
		c.rateLimitRPS = rps
		if len(burst) > 0 {
			c.rateLimitBurst = burst[0]
		}
	}
}

// WithAutoTune habilita o deshabilita el escalado ascendente automÃ¡tico cuando NumWorkers <= 0 (default false si el usuario pidiÃ³ N).
func WithAutoTune(enabled bool) ProcessOption {
	return func(c *processConfig) { c.enableAutoTune = enabled }
}

// WithKeyboard habilita o deshabilita los atajos de teclado en Windows (P/C/G/S/+/-).
func WithKeyboard(enabled bool, cb ...KeyboardActionCallback) ProcessOption {
	return func(c *processConfig) {
		c.enableKeyboard = enabled
		if len(cb) > 0 {
			c.keyboardCb = cb[0]
		}
	}
}

// WithMetricsCounter vincula un contador de mÃ©tricas externo como RABCOUNT.
func WithMetricsCounter(counter MetricsCounterInterface) ProcessOption {
	return func(c *processConfig) { c.metricsCounter = counter }
}

// WithResultHandler asigna un manejador invocado por cada bloque de resultados emitido.
func WithResultHandler(h ResultHandler) ProcessOption {
	return func(c *processConfig) { c.resultHandler = h }
}

// WithLineResultHandler asigna un callback invocado por cada lÃ­nea individual procesada.
func WithLineResultHandler(h func(lr LineResult) error) ProcessOption {
	return func(c *processConfig) { c.lineHandler = h }
}

// WithOnRoundTransition asigna un callback invocado al transicionar entre rondas de reintento.
func WithOnRoundTransition(fn func(round int, failedCount int)) ProcessOption {
	return func(c *processConfig) { c.onRoundTransition = fn }
}

// WithProgressUpdate asigna un callback periÃ³dico para recibir estadÃ­sticas en tiempo real.
func WithProgressUpdate(fn func(stats Stats, lps uint64, workers int)) ProcessOption {
	return func(c *processConfig) { c.onProgressUpdate = fn }
}

// WithRetryClassifier asigna el clasificador de errores para reintentos.
func WithRetryClassifier(fn IsRetryableError) ProcessOption {
	return func(c *processConfig) { c.retryClassifier = fn }
}

// WithCountryContext hace que el ctx entregado a ProcessFuncCtx ya incluya
// el paÃ­s detectado de la lÃ­nea (GeoRoute.WithCountry), sin que el caller
// tenga que envolverlo manualmente con line.Context(ctx). Pensado para
// consumirlo con httpclient.Session + WithGeoRouting: basta llamar
// session.Do(ctx, spec) dentro del processFn para que el proxy cambie de
// paÃ­s automÃ¡ticamente segÃºn la lÃ­nea. Solo aplica a ProcessCtx/NewWorkerPoolCtx.
func WithCountryContext() ProcessOption {
	return func(c *processConfig) { c.injectCountryContext = true }
}

// WithRampUpDelay asigna el intervalo de arranque suave por lote (si se omite y NumWorkers > 200, default 5ms).
func WithRampUpDelay(d time.Duration) ProcessOption {
	return func(c *processConfig) {
		c.rampUpDelay = d
		c.rampUpDelaySet = true
	}
}

func defaultProcessConfig() *processConfig {
	return &processConfig{
		numWorkers:        0,
		workload:          WorkloadIO,
		chunkSize:         DefaultMaxChunkSize,
		maxLineBytes:      DefaultMaxLineBytes,
		memoryLimitMB:     DefaultMemoryLimitMB,
		fineCheckpoint:    false,
		maxRetries:        1,
		enableAutoTune:    true,
		enableKeyboard:    true,
		enableGeoSorting:  GeoRoute.ActiveApplyGeo,
		geoSchedulingMode: GeoRoute.ModeLargestFirst,
	}
}

func autoTuneInitialWorkers(workload WorkloadType) int {
	return defaultWorkersForWorkload(workload)
}

type countryGroup struct {
	cc    GeoRoute.CountryCode
	items []string
}

// SortCombosByCountry agrupa y ordena una lista de combos segÃºn su paÃ­s y el modo indicado.
func SortCombosByCountry(combos []string, mode GeoRoute.SchedulingMode) ([]string, []string) {
	if len(combos) == 0 {
		return nil, nil
	}
	detector := GeoRoute.NewCountryDetector(50000)
	groupsMap := make(map[GeoRoute.CountryCode][]string, 16)

	for _, line := range combos {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		cc := detector.Detect(trimmed)
		if cc == "" {
			cc = GeoRoute.Unknown
		}
		groupsMap[cc] = append(groupsMap[cc], trimmed)
	}

	groups := make([]countryGroup, 0, len(groupsMap))
	for cc, items := range groupsMap {
		groups = append(groups, countryGroup{cc: cc, items: items})
	}

	sort.SliceStable(groups, func(i, j int) bool {
		isUnkI := groups[i].cc.IsUnknown() || groups[i].cc == "XX"
		isUnkJ := groups[j].cc.IsUnknown() || groups[j].cc == "XX"
		if isUnkI != isUnkJ {
			return !isUnkI
		}
		if mode == GeoRoute.ModeSmallestFirst {
			if len(groups[i].items) != len(groups[j].items) {
				return len(groups[i].items) < len(groups[j].items)
			}
		} else if mode == GeoRoute.ModeAlphabetical {
			return groups[i].cc < groups[j].cc
		} else {
			if len(groups[i].items) != len(groups[j].items) {
				return len(groups[i].items) > len(groups[j].items)
			}
		}
		return groups[i].cc < groups[j].cc
	})

	totalCount := 0
	for _, grp := range groups {
		totalCount += len(grp.items)
	}

	orderedCombos := make([]string, 0, totalCount)
	orderedCountries := make([]string, 0, totalCount)

	for _, grp := range groups {
		ccStr := string(grp.cc)
		if grp.cc.IsUnknown() {
			ccStr = "XX"
		}
		for _, item := range grp.items {
			orderedCombos = append(orderedCombos, item)
			orderedCountries = append(orderedCountries, ccStr)
		}
	}

	return orderedCombos, orderedCountries
}

func sortLinesByCountry(lines []Line, mode GeoRoute.SchedulingMode) []Line {
	if len(lines) <= 1 {
		return lines
	}
	detector := GeoRoute.NewCountryDetector(50000)
	type lineGroup struct {
		cc    GeoRoute.CountryCode
		items []Line
	}
	groupsMap := make(map[GeoRoute.CountryCode][]Line, 16)

	for _, l := range lines {
		raw := string(l.Content)
		var detectedCC GeoRoute.CountryCode
		if l.Country != "" {
			detectedCC = GeoRoute.CountryCode(l.Country)
		} else {
			detectedCC = detector.Detect(raw)
			if detectedCC == "" {
				detectedCC = GeoRoute.Unknown
			}
		}
		l.Country = string(detectedCC)
		if detectedCC.IsUnknown() {
			l.Country = "XX"
		}
		groupsMap[detectedCC] = append(groupsMap[detectedCC], l)
	}

	groups := make([]lineGroup, 0, len(groupsMap))
	for cc, items := range groupsMap {
		groups = append(groups, lineGroup{cc: cc, items: items})
	}

	sort.SliceStable(groups, func(i, j int) bool {
		isUnkI := groups[i].cc.IsUnknown() || groups[i].cc == "XX"
		isUnkJ := groups[j].cc.IsUnknown() || groups[j].cc == "XX"
		if isUnkI != isUnkJ {
			return !isUnkI
		}
		if mode == GeoRoute.ModeSmallestFirst {
			if len(groups[i].items) != len(groups[j].items) {
				return len(groups[i].items) < len(groups[j].items)
			}
		} else if mode == GeoRoute.ModeAlphabetical {
			return groups[i].cc < groups[j].cc
		} else {
			if len(groups[i].items) != len(groups[j].items) {
				return len(groups[i].items) > len(groups[j].items)
			}
		}
		return groups[i].cc < groups[j].cc
	})

	out := make([]Line, 0, len(lines))
	for _, grp := range groups {
		out = append(out, grp.items...)
	}
	return out
}

func estimateSliceAvgLineBytes(lines []string) int {
	if len(lines) == 0 {
		return 128
	}
	n := len(lines)
	if n > 32 {
		n = 32
	}
	total := 0
	for i := 0; i < n; i++ {
		total += len(lines[i])
	}
	avg := total / n
	if avg < 16 {
		avg = 16
	}
	return avg
}

func estimateLinesAvgBytes(lines []Line) int {
	if len(lines) == 0 {
		return 128
	}
	n := len(lines)
	if n > 32 {
		n = 32
	}
	total := 0
	for i := 0; i < n; i++ {
		total += len(lines[i].Content)
	}
	avg := total / n
	if avg < 16 {
		avg = 16
	}
	return avg
}

// resolveReader transforma cualquier origen soportado en un ChunkReader streaming optimizado.
// Para archivos en disco (string), SIEMPRE usa FileReader en una Ãºnica goroutine de streaming sin cargar el archivo en RAM.
func resolveReader(source interface{}, cfg *processConfig, pool *ChunkPool, budget *memoryBudget, sched *AdaptiveScheduler) (ChunkReader, int, error) {
	chunkSize := cfg.chunkSize
	if chunkSize <= 0 {
		chunkSize = DefaultMaxChunkSize
	}

	rOpts := ReaderOptions{
		BufferSize:   DefaultReaderBufferSize,
		ChunkSize:    chunkSize,
		MaxLineBytes: cfg.maxLineBytes,
		ChunkPool:    pool,
		Scheduler:    sched,
		MemoryBudget: budget,
	}

	switch s := source.(type) {
	case string:
		fi, err := os.Stat(s)
		if err != nil {
			return nil, 128, fmt.Errorf("progress: error accediendo al archivo fuente: %w", err)
		}
		if fi.IsDir() {
			return nil, 128, fmt.Errorf("progress: la ruta es un directorio: %s", s)
		}
		r, err := NewFileReader(s, rOpts)
		if err != nil {
			return nil, 128, err
		}
		return r, r.SampleAvgLineBytes(), nil

	case []string:
		avg := estimateSliceAvgLineBytes(s)
		if cfg.enableGeoSorting {
			orderedCombos, orderedCountries := SortCombosByCountry(s, cfg.geoSchedulingMode)
			return NewSliceReaderWithCountries(orderedCombos, orderedCountries, rOpts), avg, nil
		}
		return NewSliceReader(s, rOpts), avg, nil

	case []Line:
		avg := estimateLinesAvgBytes(s)
		if cfg.enableGeoSorting {
			orderedLines := sortLinesByCountry(s, cfg.geoSchedulingMode)
			return NewLinesReader(orderedLines, rOpts), avg, nil
		}
		return NewLinesReader(s, rOpts), avg, nil

	case ChunkReader:
		return s, 128, nil

	default:
		return nil, 128, fmt.Errorf("progress: tipo de origen no soportado: %T (esperado string, []string, []Line o ChunkReader)", source)
	}
}

// startAutoTuner ajusta Ãºnicamente el escalado ascendente suave si el caller dejÃ³ NumWorkers <= 0.
// Nunca llama a RemoveWorkers por CPU/latencia alta ni reduce por debajo de lo pedido por el usuario.
func startAutoTuner(ctx context.Context, pipe *Pipeline, col *Collector, maxWorkers int) {
	if pipe == nil || col == nil {
		return
	}
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		var lastProcessed uint64
		var consecutiveGoodSamples int

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if pipe.IsPaused() {
					continue
				}

				current := pipe.CurrentWorkers()
				processed := col.TotalProcessedLines()
				delta := processed - lastProcessed
				lastProcessed = processed

				if delta > 0 {
					lat := col.LatencySummary()

					step := current / 20
					if step < 5 {
						step = 5
					}
					if step > 100 {
						step = 100
					}

					if lat.P90Ms < 600 && current < maxWorkers {
						consecutiveGoodSamples++
						if consecutiveGoodSamples >= 3 {
							pipe.AddWorkers(step)
							consecutiveGoodSamples = 0
						}
					} else {
						consecutiveGoodSamples = 0
					}
				}
			}
		}
	}()
}

// Process ejecuta el procesamiento masivo de combos/lÃ­neas con paralelismo real en Go.
// Si WithWorkers(N) fija N > 0, se lanzan exactamente N workers sin recortes ocultos.
func Process(ctx context.Context, source interface{}, fn ProcessFunc, opts ...ProcessOption) (Stats, error) {
	var ctxFn ProcessFuncCtx
	if fn != nil {
		ctxFn = func(_ context.Context, line *Line) ([]byte, error) {
			return fn(line)
		}
	}
	return ProcessCtx(ctx, source, ctxFn, opts...)
}

// ProcessCtx ejecuta el procesamiento masivo pasando el context.Context de ejecuciÃ³n a cada invocaciÃ³n de fn.
func ProcessCtx(ctx context.Context, source interface{}, fn ProcessFuncCtx, opts ...ProcessOption) (Stats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg := defaultProcessConfig()
	for _, opt := range opts {
		opt(cfg)
	}

	userRequestedWorkers := cfg.numWorkers > 0
	if cfg.numWorkers <= 0 {
		cfg.numWorkers = autoTuneInitialWorkers(cfg.workload)
	}
	if cfg.chunkSize <= 0 {
		cfg.chunkSize = DefaultMaxChunkSize
	}
	if cfg.maxLineBytes <= 0 {
		cfg.maxLineBytes = DefaultMaxLineBytes
	}
	if cfg.memoryLimitMB <= 0 {
		cfg.memoryLimitMB = DefaultMemoryLimitMB
	}

	budget := newMemoryBudget(cfg.memoryLimitMB)
	chunkPool := NewChunkPool(cfg.chunkSize)
	sched := NewAdaptiveScheduler(AdaptiveSchedulerOptions{
		NumWorkers:   cfg.numWorkers,
		MinChunkSize: 1,
		MaxChunkSize: cfg.chunkSize,
		MemoryBudget: budget,
	})

	reader, avgLineBytes, err := resolveReader(source, cfg, chunkPool, budget, sched)
	if err != nil {
		return Stats{}, err
	}

	tracker := NewTracker()
	plane := NewPlane(tracker)
	collector := NewCollector(cfg.metricsCounter, 500*time.Millisecond, nil)

	var limiter RateLimiter
	if cfg.rateLimitRPS > 0 {
		burst := cfg.rateLimitBurst
		if burst <= 0 {
			burst = cfg.rateLimitRPS
		}
		limiter = NewTokenBucketLimiter(cfg.rateLimitRPS, burst)
	}

	workerOpts := WorkerOptions{
		NumWorkers:            cfg.numWorkers,
		Workload:              cfg.workload,
		ForceWorkers:          true,
		MemoryLimitMB:         cfg.memoryLimitMB,
		AvgLineBytes:          avgLineBytes,
		FineCheckpoint:        cfg.fineCheckpoint,
		InlineRetryAttempts:   cfg.inlineRetries,
		InlineRetryBackoff:    cfg.inlineRetryBackoff,
		InlineRetryMaxBackoff: cfg.inlineRetryMaxBackoff,
		InlineRetryClassifier: cfg.retryClassifier,
		InjectCountryContext:  cfg.injectCountryContext,
		ControlPlane:          plane,
		Checkpoint:            tracker,
		Collector:             collector,
		ChunkPool:             chunkPool,
		Scheduler:             sched,
		RateLimiter:           limiter,
		RampUpDelay:           cfg.rampUpDelay,
		RampUpDelaySet:        cfg.rampUpDelaySet,
		MemoryBudget:          budget,
	}

	workerPool := NewWorkerPoolCtx(workerOpts, fn)

	var liveSuccess, liveFailed atomic.Uint64
	origHandler := cfg.resultHandler
	sinkHandler := func(res *ChunkResult) error {
		if res != nil {
			var s, f uint64
			for _, lr := range res.Results {
				if lr.Success {
					s++
				} else {
					f++
				}
			}
			if s > 0 {
				liveSuccess.Add(s)
			}
			if f > 0 {
				liveFailed.Add(f)
			}
		}
		if origHandler != nil {
			if err := origHandler(res); err != nil {
				return err
			}
		}
		if cfg.lineHandler != nil && res != nil {
			for _, lr := range res.Results {
				if err := cfg.lineHandler(lr); err != nil {
					return err
				}
			}
		}
		return nil
	}

	sink := NewWriterSink(sinkHandler)
	sink.SetMemoryBudget(budget)

	builder := Build(reader, workerPool, sink).
		WithCheckpoint(tracker).
		WithControlPlane(plane).
		WithCollector(collector).
		WithMaxRetries(cfg.maxRetries)

	if srcPath, ok := source.(string); ok {
		builder.WithSourcePath(srcPath)
	}

	if cfg.retryClassifier != nil {
		builder.WithRetryClassifier(cfg.retryClassifier)
	}
	if cfg.onRoundTransition != nil {
		builder.OnRoundTransition(cfg.onRoundTransition)
	}

	pipe := builder.Pipeline()
	defer pipe.Cleanup()

	runCtx, runCancel := context.WithCancel(ctx)
	defer runCancel()

	if cfg.enableKeyboard {
		pipe.StartKeyboardListener(runCtx, cfg.keyboardCb)
	}

	// Solo escalar automÃ¡ticamente hacia arriba si el caller no fijÃ³ manualmente un NumWorkers > 0
	if cfg.enableAutoTune && !userRequestedWorkers {
		maxCap := cfg.numWorkers * 2
		if maxCap < 1000 {
			maxCap = 1000
		}
		startAutoTuner(runCtx, pipe, collector, maxCap)
	}

	if cfg.onProgressUpdate != nil {
		go func() {
			ticker := time.NewTicker(500 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-runCtx.Done():
					return
				case <-ticker.C:
					succ := liveSuccess.Load()
					fail := liveFailed.Load()
					total := collector.TotalProcessedLines()
					if succ+fail > total {
						total = succ + fail
					}
					cfg.onProgressUpdate(
						Stats{
							TotalLines:   total,
							SuccessLines: succ,
							FailedLines:  fail,
						},
						collector.LinesPerSecond(),
						pipe.CurrentWorkers(),
					)
				}
			}
		}()
	}

	return pipe.Run(runCtx)
}
