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
		Divider: strings.Repeat("-", 60),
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

// OpenCombo solicita un archivo de combos mediante diÃ¡logo del sistema o stdin.
func OpenCombo() string {
	path, ok := openFileDialog("Select Combo File", "Text files (*.txt)\x00*.txt\x00All files (*.*)\x00*.*\x00\x00")
	if ok && path != "" {
		return strings.TrimSpace(path)
	}
	return promptLine("Combo file path")
}

// OpenProxy solicita un archivo de proxies y carga las lÃ­neas vÃ¡lidas no vacÃ­as.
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

// LoadComboFromFile carga todas las lÃ­neas limpias no vacÃ­as de un archivo.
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
	fmt.Println(cfg.Divider)
	fmt.Println(cfg.Primary("  PROXY CONFIGURATION"))
	fmt.Println(cfg.White("  [1] HTTP / HTTPS Proxies"))
	fmt.Println(cfg.White("  [2] SOCKS5 Proxies"))
	fmt.Println(cfg.White("  [3] Proxyless (Direct)"))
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

	path, proxies, err := OpenProxy()
	if err != nil || len(proxies) == 0 {
		if err != nil {
			return path, nil, proxyType, err
		}
		Geo.ActiveApplyGeo = false
		return "", nil, "direct", nil
	}

	fmt.Println(cfg.Info("  Geo-Routing Mode:"))
	fmt.Println(cfg.White("  [1] Auto Geo-Route (rewrite country tag per combo)"))
	fmt.Println(cfg.White("  [2] Direct Pool / Fixed Gateway (no country rewrite)"))
	geoChoice := promptDefault("Select routing mode (1-2)", "1")
	Geo.ActiveApplyGeo = strings.TrimSpace(geoChoice) != "2"

	return path, proxies, proxyType, nil
}

// UIStart ejecuta el flujo interactivo de inicio: combos, proxies, threads y protocolo.
func UIStart() (comboPath string, proxyList []string, threads int, proxyType string) {
	cfg := getUIConfig()
	fmt.Println(cfg.Divider)
	fmt.Println(cfg.Primary("  SELECT COMBO LIST"))
	for {
		comboPath = OpenCombo()
		if comboPath != "" {
			if st, err := os.Stat(comboPath); err == nil && !st.IsDir() {
				break
			}
		}
		fmt.Println(cfg.Accent("  Invalid combo file path. Try again."))
	}

	lines, _ := FastCountLines(comboPath)
	fmt.Println(cfg.Success(fmt.Sprintf("  Loaded combo path: %s (%s lines)", comboPath, formatCommaInt64(lines))))

	_, proxyList, proxyType, err := SelectProxy()
	if err != nil {
		fmt.Println(cfg.Accent(fmt.Sprintf("  Warning loading proxies: %v (continuing proxyless)", err)))
		proxyList = nil
		proxyType = "direct"
	} else {
		fmt.Println(cfg.Success(fmt.Sprintf("  Proxies loaded: %d (%s, GeoRouting=%v)", len(proxyList), strings.ToUpper(proxyType), Geo.ActiveApplyGeo)))
	}

	rawThreads := promptDefault("Threads (1-5000)", "500")
	threads, convErr := strconv.Atoi(strings.TrimSpace(rawThreads))
	if convErr != nil || threads <= 0 {
		threads = 500
	}
	if threads > 5000 {
		threads = 5000
	}
	return comboPath, proxyList, threads, proxyType
}

var stdinReader = bufio.NewReader(os.Stdin)

func promptLine(label string) string {
	cfg := getUIConfig()
	fmt.Printf("  %s: ", cfg.Info(label))
	text, _ := stdinReader.ReadString('\n')
	return strings.Trim(strings.TrimSpace(text), "\"'")
}

func promptDefault(label, def string) string {
	cfg := getUIConfig()
	fmt.Printf("  %s [%s]: ", cfg.Info(label), cfg.Accent(def))
	text, _ := stdinReader.ReadString('\n')
	val := strings.Trim(strings.TrimSpace(text), "\"'")
	if val == "" {
		return def
	}
	return val
}

func formatCommaInt64(n int64) string {
	s := strconv.FormatInt(n, 10)
	if len(s) <= 3 {
		return s
	}
	var b strings.Builder
	rem := len(s) % 3
	if rem > 0 {
		b.WriteString(s[:rem])
		if len(s) > rem {
			b.WriteByte(',')
		}
	}
	for i := rem; i < len(s); i += 3 {
		b.WriteString(s[i : i+3])
		if i+3 < len(s) {
			b.WriteByte(',')
		}
	}
	return b.String()
}
