package files

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	Geo "github.com/LeanCoder0718/Meteoryn/HTTPClient/Geo"
)

// ---------------------------------------------------------------------------
// Zero-RAM: conteo y muestreo de archivos de combos en streaming.
// Toda la funcionalidad geogrÃ¡fica delega en RABBIT/HTTPClient/Geo.
// ---------------------------------------------------------------------------

// FastCountLines cuenta las lÃ­neas de un archivo de cualquier tamaÃ±o en streaming por bloques de 1MB a velocidad de disco (Zero-RAM).
func FastCountLines(filePath string) (int64, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return 0, err
	}
	defer file.Close()

	buf := make([]byte, 1024*1024) // 1 MB buffer
	var count int64
	var totalBytes int64
	var lastByte byte = '\n'

	for {
		n, err := file.Read(buf)
		if n > 0 {
			totalBytes += int64(n)
			count += int64(bytes.Count(buf[:n], []byte{'\n'}))
			lastByte = buf[n-1]
		}
		if err != nil {
			if err == io.EOF {
				break
			}
			return count, err
		}
	}
	if totalBytes > 0 && lastByte != '\n' {
		count++
	}
	return count, nil
}

// FastCountNonEmptyLines cuenta únicamente las líneas no vacías (descartando líneas con solo espacios/tabs/\r/\n),
// coincidiendo exactamente con el conteo real de líneas procesadas por Progress.FileReader.
func FastCountNonEmptyLines(filePath string) (int64, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return 0, err
	}
	defer file.Close()

	buf := make([]byte, 1024*1024)
	var count int64
	hasContent := false

	for {
		n, rerr := file.Read(buf)
		if n > 0 {
			for _, b := range buf[:n] {
				if b == '\n' {
					if hasContent {
						count++
						hasContent = false
					}
					continue
				}
				if !hasContent && b != ' ' && b != '\t' && b != '\r' && b != '\v' && b != '\f' {
					hasContent = true
				}
			}
		}
		if rerr != nil {
			if rerr == io.EOF {
				break
			}
			return count, rerr
		}
	}
	if hasContent {
		count++
	}
	return count, nil
}

// SampleCountryDetection realiza un muestreo ultra rÃ¡pido sin cargar el archivo a RAM
// para detectar la distribuciÃ³n de paÃ­ses del combo. La lectura y clasificaciÃ³n
// delegan Ã­ntegramente en Geo.CountryDetector.SampleCountries.
func SampleCountryDetection(filePath string, maxSample int) (map[Geo.CountryCode]int, Geo.CountryCode) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, Geo.Unknown
	}
	defer file.Close()

	detector := Geo.NewCountryDetector(10000)
	return detector.SampleCountries(file, maxSample)
}

// ComboStats resume el anÃ¡lisis zero-RAM de un archivo de combos.
type ComboStats struct {
	Path           string
	TotalLines     int64
	UniqueLines    int64
	DuplicateLines int64
	CountryCounts  map[Geo.CountryCode]int
	TopCountry     Geo.CountryCode
	Duration       time.Duration
}

// AnalyzeComboFile cuenta las lÃ­neas del archivo y realiza un muestreo de paÃ­s
// sin cargarlo en RAM. Es la variante "solo telemetrÃ­a" del anÃ¡lisis.
func AnalyzeComboFile(filePath string, sampleSize int) (*ComboStats, error) {
	if sampleSize <= 0 {
		sampleSize = 20000
	}
	start := time.Now()

	totalLines, err := FastCountLines(filePath)
	if err != nil {
		return nil, fmt.Errorf("files: error analizando archivo: %w", err)
	}

	countryCounts, topCountry := SampleCountryDetection(filePath, sampleSize)

	return &ComboStats{
		Path:          filePath,
		TotalLines:    totalLines,
		CountryCounts: countryCounts,
		TopCountry:    topCountry,
		Duration:      time.Since(start),
	}, nil
}

// RenderCountryBreakdown muestra una tabla simple con el conteo de cada paÃ­s
// detectado en el combo (solo cÃ³digos y contadores, sin dependencias de UI).
func RenderCountryBreakdown(countryCounts map[Geo.CountryCode]int, totalLines int) {
	if len(countryCounts) == 0 {
		return
	}

	type countryItem struct {
		code  Geo.CountryCode
		count int
	}

	var items []countryItem
	var totalIdentified int
	var genericCount int

	for cc, count := range countryCounts {
		if cc.IsUnknown() {
			genericCount += count
		} else {
			totalIdentified += count
		}
		items = append(items, countryItem{code: cc, count: count})
	}

	sort.Slice(items, func(i, j int) bool {
		if items[i].code.IsUnknown() != items[j].code.IsUnknown() {
			return !items[i].code.IsUnknown()
		}
		return items[i].count > items[j].count
	})

	const tableW = 74
	dividerLine := "  " + strings.Repeat("â”€", tableW)
	title := "COUNTRY DETECT"
	leftPad := (tableW - len(title)) / 2
	if leftPad < 0 {
		leftPad = 0
	}
	titleRuleW := len(title) + 8
	titleRulePad := (tableW - titleRuleW) / 2
	if titleRulePad < 0 {
		titleRulePad = 0
	}
	titleRule := "  " + strings.Repeat(" ", titleRulePad) + strings.Repeat("â”€", titleRuleW)

	fmt.Println()
	fmt.Println(titleRule)
	fmt.Printf("  %s%s\n", strings.Repeat(" ", leftPad), title)
	fmt.Println(titleRule)

	const maxDisplay = 15
	displayed := 0
	for _, it := range items {
		if displayed >= maxDisplay {
			break
		}
		label := string(it.code)
		if it.code.IsUnknown() {
			label = "XX (Generic .com/.net)"
		} else {
			label = fmt.Sprintf("%s (.%s)", it.code, strings.ToLower(string(it.code)))
		}
		fmt.Printf("    %-34s â”‚ %d\n", label, it.count)
		displayed++
	}

	fmt.Println(dividerLine)
	fmt.Printf("    %-34s â”‚ GENERIC (XX): %d\n", fmt.Sprintf("TOTAL: %d", totalIdentified), genericCount)
	fmt.Println(dividerLine)
}

// ---------------------------------------------------------------------------
// Carga de combos: deduplicaciÃ³n masiva paralela + paÃ­s por lÃ­nea (Geo).
// ---------------------------------------------------------------------------

const numShards = 1024

type shard struct {
	sync.Mutex
	m             map[string]Geo.CountryCode
	countryCounts map[Geo.CountryCode]int
}

// LoadUniqueCombos lee el archivo completo, elimina duplicados exactos y vacÃ­as
// en paralelo (sharding FNV-1a sobre 1024 shards) y clasifica el paÃ­s de cada
// lÃ­nea con Geo.CountryDetector. Devuelve las lÃ­neas Ãºnicas y el resumen.
//
// NOTA: a diferencia de FastCountLines/SampleCountryDetection, esta funciÃ³n sÃ­
// retiene el archivo en RAM (~tamaÃ±o del archivo + overhead de mapas). Ãšsala
// solo cuando necesites las lÃ­neas materializadas; para telemetrÃ­a pura prefiere
// AnalyzeComboFile.
func LoadUniqueCombos(filePath string) (*ComboStats, []string, error) {
	start := time.Now()

	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, nil, fmt.Errorf("files: error leyendo archivo: %w", err)
	}

	// Quitar BOM UTF-8 si existe (solo afecta a la primera lÃ­nea)
	data = bytes.TrimPrefix(data, []byte("\xEF\xBB\xBF"))

	var shards [numShards]shard
	for i := 0; i < numShards; i++ {
		shards[i].m = make(map[string]Geo.CountryCode)
		shards[i].countryCounts = make(map[Geo.CountryCode]int)
	}

	workers := runtime.NumCPU()
	if workers < 4 {
		workers = 4
	}

	var duplicateCount atomic.Uint64
	var totalProcessed atomic.Uint64

	// Dividir el buffer completo en N chunks contiguos alineados a \n
	totalBytes := len(data)
	if totalBytes == 0 {
		return &ComboStats{
			Path:          filePath,
			CountryCounts: make(map[Geo.CountryCode]int),
			Duration:      time.Since(start),
		}, nil, nil
	}
	if workers > totalBytes {
		workers = totalBytes
	}
	chunkSize := totalBytes / workers

	var wg sync.WaitGroup

	for w := 0; w < workers; w++ {
		startIdx := w * chunkSize
		endIdx := (w + 1) * chunkSize
		if w == workers-1 {
			endIdx = totalBytes
		} else {
			for endIdx < totalBytes && data[endIdx] != '\n' {
				endIdx++
			}
			if endIdx < totalBytes {
				endIdx++
			}
		}

		if w > 0 && startIdx > 0 {
			for startIdx < totalBytes && data[startIdx-1] != '\n' {
				startIdx++
			}
		}

		if startIdx >= endIdx {
			continue
		}

		chunkData := data[startIdx:endIdx]

		wg.Add(1)
		go func(chunk []byte) {
			defer wg.Done()
			detector := Geo.NewCountryDetector(50000)

			idx := 0
			n := len(chunk)
			var localProcessed uint64
			var localDup uint64

			for idx < n {
				lineStart := idx
				for idx < n && chunk[idx] != '\n' && chunk[idx] != '\r' {
					idx++
				}
				lineBytes := chunk[lineStart:idx]

				for idx < n && (chunk[idx] == '\n' || chunk[idx] == '\r') {
					idx++
				}

				if len(lineBytes) == 0 {
					continue
				}

				localProcessed++

				// Clave de dedup: en formato ULP "servicio:usuario:pass" se descarta
				// el servicio para que la misma credencial no dependa de la entrada.
				var cleanBytes []byte
				if lastColon := bytes.LastIndexByte(lineBytes, ':'); lastColon > 0 {
					if prevColon := bytes.LastIndexByte(lineBytes[:lastColon], ':'); prevColon > 0 &&
						lastColon-prevColon > 1 && len(lineBytes)-lastColon-1 > 0 {
						cleanBytes = lineBytes[prevColon+1:]
					}
				}
				if cleanBytes == nil {
					cleanBytes = lineBytes
				}

				// PaÃ­s: Geo.CountryDetector.Detect resuelve tags explÃ­citos, ULP y combos.
				country := detector.Detect(string(lineBytes))

				hash := uint32(2166136261)
				for k := 0; k < len(cleanBytes); k++ {
					hash ^= uint32(cleanBytes[k])
					hash *= 16777619
				}
				sIdx := hash % numShards

				shards[sIdx].Lock()
				if _, exists := shards[sIdx].m[string(cleanBytes)]; exists {
					localDup++
				} else {
					strKey := string(cleanBytes)
					shards[sIdx].m[strKey] = country
					shards[sIdx].countryCounts[country]++
				}
				shards[sIdx].Unlock()
			}

			totalProcessed.Add(localProcessed)
			duplicateCount.Add(localDup)
		}(chunkData)
	}

	wg.Wait()

	totalUnique := 0
	countryCounts := make(map[Geo.CountryCode]int)
	for i := 0; i < numShards; i++ {
		totalUnique += len(shards[i].m)
		for cc, count := range shards[i].countryCounts {
			countryCounts[cc] += count
		}
	}

	result := make([]string, 0, totalUnique)
	for i := 0; i < numShards; i++ {
		for line := range shards[i].m {
			result = append(result, line)
		}
	}

	var topCountry Geo.CountryCode
	var maxCount int
	for cc, count := range countryCounts {
		if !cc.IsUnknown() && count > maxCount {
			maxCount = count
			topCountry = cc
		}
	}

	return &ComboStats{
		Path:           filePath,
		TotalLines:     int64(totalProcessed.Load()),
		UniqueLines:    int64(totalUnique),
		DuplicateLines: int64(duplicateCount.Load()),
		CountryCounts:  countryCounts,
		TopCountry:     topCountry,
		Duration:       time.Since(start),
	}, result, nil
}
