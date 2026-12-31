package Utils

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fatih/color"
)

var (
	// ------------------- Guardado TXT
	writers             = make(map[string]chan string)
	writersWg           sync.WaitGroup
	writersClosed       atomic.Bool
	writersMu           sync.RWMutex
	currentDirPath      string
	currentWriterConfig WriterConfig
	mu                  sync.Mutex

	// ------------------- Result
	Result = fmt.Sprintf("Result [%s]", time.Now().Format("02-01-2006 15h04m05s"))
	// ------------------- Colors
	Red        = color.New(color.FgHiRed).SprintFunc()
	Yellow     = color.New(color.FgHiYellow).SprintFunc()
	ColorLogo  = color.New(color.FgRed, color.Bold).SprintFunc()
	OrangeCo   = color.New(color.FgRed, color.FgYellow, color.Bold).SprintFunc()
	Purple     = color.New(color.FgHiMagenta, color.Bold).SprintFunc()
	Lilac      = color.New(color.FgMagenta, color.Bold).SprintFunc()
	Cyan       = color.New(color.FgHiCyan, color.Bold).SprintFunc()
	WhiteColor = color.New(color.FgHiWhite).SprintFunc()
	LimeGreen  = color.New(color.FgHiGreen).SprintFunc()

	// ------------------- Para dominio generado con caracteres (Change Email)
	dominioGenerado       string
	DominiosMios          []string
	lineasSeleccionadas   = map[int]bool{}
	LineasSeleccionadasMu sync.Mutex
	FormaGmail            string
	NewDominioGen         *EmailVariantGenerator
	onceDominio           sync.Once
	NombreArchivoDominios = "MyDomains.txt"

	//strings
	ComboFilePath string
	ComboFileName string
)

// Configuración básica
type WriterConfig struct {
	BufferSize    int           // Tamaño del canal
	FlushInterval time.Duration // Cada cuánto forzar flush
}
