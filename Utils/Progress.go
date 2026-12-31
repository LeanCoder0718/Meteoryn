package Utils

import (
	"sync/atomic"

	"github.com/RabbitCoder2023/RABCOUNT"
)

// Contador actualiza de forma segura el contador de checked global, el
// contador de categoría (variable) y registra el resultado en el escritor
// asíncrono correspondiente cuando combo y estado no están vacíos.
// Acepta rc == nil sin panic para permitir modo sin RABCOUNT externo.
func Contador(rc *RABCOUNT.RABCOUNT, combo, estado string, variable *int64) {
	if rc != nil {
		rc.Incr(1)
	}
	atomic.AddInt64(&CheckCounter, 1)
	if variable != nil {
		atomic.AddInt64(variable, 1)
	}
	if combo != "" && estado != "" {
		SaveResult(estado, combo)
	}
}
