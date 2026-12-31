package files

import (
	Geo "github.com/LeanCoder0718/Meteoryn/HTTPClient/Geo"
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
)

// UIConfig sincroniza colores, divisor e idioma con el tema de UI del proyecto.
type UIConfig struct {
	English bool
	Divider string
	Primary func(a ...interface{}) string
	Border  func(a ...interface{}) string
	Accent  func(a ...interface{}) string
	White   func(a ...interface{}) string
	Success func(a ...interface{}) string
	Info    func(a ...interface{}) string
}

var (
	uiCfgMu sync.RWMutex
	uiCfg   = defaultUIConfig()
)

func defaultUIConfig() UIConfig {
	id := func(a ...interface{}) string { return fmt.Sprint(a...) }
	return UIConfig{
		English: true,
		Divider: "  " + strings.Repeat("─", 60),
		Primary: id,
		Border:  id,
		Accent:  id,
		White:   id,
		Success: id,
		Info:    id,
	}
}

// SetUIConfig actualiza la paleta/tema utilizado por los selectores interactivos.
func SetUIConfig(cfg UIConfig) {
	uiCfgMu.Lock()
	defer uiCfgMu.Unlock()
	def := defaultUIConfig()
	if cfg.Divider == "" {
		cfg.Divider = def.Divider
	}
	if cfg.Primary == nil {
		cfg.Primary = def.Primary
	}
	if cfg.Border == nil {
		cfg.Border = def.Border
	}
	if cfg.Accent == nil {
		cfg.Accent = def.Accent
	}
	if cfg.White == nil {
		cfg.White = def.White
	}
	if cfg.Success == nil {
		cfg.Success = def.Success
	}
	if cfg.Info == nil {
		cfg.Info = def.Info
	}
	uiCfg = cfg
}

func getUIConfig() UIConfig {
	uiCfgMu.RLock()
	c := uiCfg
	uiCfgMu.RUnlock()
	return c
}

// PrintDivider imprime una línea separadora visual coherente con el tema configurado.
func PrintDivider() {
	cfg := getUIConfig()
	fmt.Println()
	fmt.Println(cfg.Divider)
	fmt.Println()
}

// OpenCombo solicita un archivo de combos mediante diálogo del sistema o stdin.
func OpenCombo() string {
	path, ok := openFileDialog("Select Combo File", "Text files (*.txt)\x00*.txt\x00All files (*.*)\x00*.*\x00\x00")
	if ok && path != "" {
		return strings.TrimSpace(path)
	}
	return promptLine("Combo file path")
}

// OpenProxy solicita un archivo de proxies y carga las líneas válidas no vacías.
func OpenProxy() (string, []string, error) {
	path, ok := openFileDialog("Select Proxy File", "Text files (*.txt)\x00*.txt\x00All files (*.*)\x00*.*\x00\x00")
	if !ok || path == "" {
		path = promptLine("Proxy file path (leave empty for proxyless)")
	}
	path = strings.TrimSpace(path)
	if path == "" {
		return "", nil, nil
	}
	lines, err := LoadComboFromFile(path)
	if err != nil {
		return path, nil, err
	}
	return path, lines, nil
}

// LoadComboFromFile carga todas las líneas limpias no vacías de un archivo.
func LoadComboFromFile(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var out []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line != "" {
			out = append(out, line)
		}
	}
	return out, sc.Err()
}

// SelectProxy pregunta al usuario tipo/modo de proxy y carga los proxies si aplica.
func SelectProxy() (string, []string, string, error) {
	cfg := getUIConfig()
	PrintDivider()
	fmt.Println(cfg.Primary("  PROXY CONFIGURATION"))
	fmt.Println()
	fmt.Println(cfg.White("  [1] HTTP / HTTPS Proxies"))
	fmt.Println(cfg.White("  [2] SOCKS5 Proxies"))
	fmt.Println(cfg.White("  [3] Proxyless (Direct)"))
	fmt.Println()
	choice := promptDefault("Select proxy type (1-3)", "1")

	proxyType := "http"
	switch strings.TrimSpace(choice) {
	case "2":
		proxyType = "socks5"
	case "3":
		Geo.ActiveApplyGeo = false
		return "", nil, "direct", nil
	default:
		proxyType = "http"
	}

	PrintDivider()
	fmt.Println(cfg.Primary("  SELECT PROXY LIST"))
	fmt.Println()
	path, proxies, err := OpenProxy()
	if err != nil {
		return path, nil, proxyType, err
	}
	if len(proxies) == 0 {
		fmt.Println(cfg.Accent("  ! No proxies selected — switching to Direct (proxyless) mode"))
		Geo.ActiveApplyGeo = false
		return "", nil, "direct", nil
	}
	fmt.Println(cfg.Success(fmt.Sprintf("  ✓ Loaded proxy path: %s (%s proxies)", path, formatCompactCount(int64(len(proxies))))))

	PrintDivider()
	fmt.Println(cfg.Primary("  GEO-ROUTING MODE"))
	fmt.Println()
	fmt.Println(cfg.White("  [1] Auto Geo-Route (rewrite country tag per combo)"))
	fmt.Println(cfg.White("  [2] Direct Pool / Fixed Gateway (no country rewrite)"))
	fmt.Println()
	geoChoice := promptDefault("Select routing mode (1-2)", "1")
	Geo.ActiveApplyGeo = strings.TrimSpace(geoChoice) != "2"

	return path, proxies, proxyType, nil
}

// UIStart ejecuta el flujo interactivo ordenado y con separadores visuales:
// 1) Workers/Threads, 2) Archivo de combos, 3) Configuración de Proxy y Geo-Routing.
func UIStart() (comboPath string, proxyList []string, threads int, proxyType string) {
	cfg := getUIConfig()

	// Paso 1: Workers / Threads
	PrintDivider()
	fmt.Println(cfg.Primary("  WORKERS / THREADS"))
	fmt.Println()
	rawThreads := promptDefault("Threads (1-5000)", "500")
	threads, convErr := strconv.Atoi(strings.TrimSpace(rawThreads))
	if convErr != nil || threads <= 0 {
		threads = 500
	}
	if threads > 5000 {
		threads = 5000
	}
	fmt.Println(cfg.Success(fmt.Sprintf("  ✓ Workers set to: %d", threads)))

	// Paso 2: Selección de Combo List
	PrintDivider()
	fmt.Println(cfg.Primary("  SELECT COMBO LIST"))
	fmt.Println()
	for {
		comboPath = OpenCombo()
		if comboPath != "" {
			if st, err := os.Stat(comboPath); err == nil && !st.IsDir() {
				break
			}
		}
		fmt.Println(cfg.Accent("  Invalid combo file path. Try again."))
	}
	lines, _ := FastCountNonEmptyLines(comboPath)
	fmt.Println(cfg.Success(fmt.Sprintf("  ✓ Loaded combo path: %s (%s lines)", comboPath, formatCompactCount(lines))))

	// Paso 3: Proxy & Geo-Routing
	proxyPath, proxyList, proxyType, err := SelectProxy()
	fmt.Println()
	if err != nil {
		fmt.Println(cfg.Accent(fmt.Sprintf("  ! Warning loading proxies: %v (continuing proxyless)", err)))
		proxyList = nil
		proxyType = "direct"
	} else if len(proxyList) == 0 {
		fmt.Println(cfg.Success("  ✓ Proxy mode: Direct (proxyless)"))
	} else {
		fmt.Println(cfg.Success(fmt.Sprintf("  ✓ Proxies ready: %s (%s proxies, %s, GeoRouting=%v)",
			proxyPath, formatCompactCount(int64(len(proxyList))), strings.ToUpper(proxyType), Geo.ActiveApplyGeo)))
	}

	return comboPath, proxyList, threads, proxyType
}

var stdinReader = bufio.NewReader(os.Stdin)

func promptLine(label string) string {
	cfg := getUIConfig()
	fmt.Printf("  %s %s: ", cfg.Accent("▸"), cfg.Info(label))
	text, _ := stdinReader.ReadString('\n')
	return strings.Trim(strings.TrimSpace(text), "\"'")
}

func promptDefault(label, def string) string {
	cfg := getUIConfig()
	fmt.Printf("  %s %s [%s]: ", cfg.Accent("▸"), cfg.Info(label), cfg.Accent(def))
	text, _ := stdinReader.ReadString('\n')
	val := strings.Trim(strings.TrimSpace(text), "\"'")
	if val == "" {
		return def
	}
	return val
}

func formatCompactCount(n int64) string {
	if n < 0 {
		return "-" + formatCompactCount(-n)
	}
	if n < 10_000 {
		return strconv.FormatInt(n, 10)
	}
	formatUnit := func(val float64, decimals int, unit string) string {
		s := strconv.FormatFloat(val, 'f', decimals, 64)
		if strings.Contains(s, ".") {
			s = strings.TrimRight(s, "0")
			s = strings.TrimRight(s, ".")
		}
		return s + unit
	}
	if n < 1_000_000 {
		return formatUnit(float64(n)/1_000.0, 1, "K")
	}
	if n < 1_000_000_000 {
		return formatUnit(float64(n)/1_000_000.0, 2, "M")
	}
	return formatUnit(float64(n)/1_000_000_000.0, 2, "B")
}
