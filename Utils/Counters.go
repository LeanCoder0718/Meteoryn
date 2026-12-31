package Utils

import (
	"sync/atomic"
)

// Contadores globales atómicos compartidos con UI y Motor.
var (
	CheckCounter    int64
	Hit             int64
	Free            int64
	Custom          int64
	Fail            int64
	ToCheck         int64
	Retry           int64
	Errors          int64
	MaxRetry        int64
	MaxRetryCount   int64
	ActiveWorkers   int64
	ComboLoaded     int64
	DetectedCountry string
)

var (
	lastHit     atomic.Value
	lastFree    atomic.Value
	lastFactor  atomic.Value
	lastFail    atomic.Value
	lastToCheck atomic.Value
	lastBanIP   atomic.Value
	lastExpired atomic.Value
)

func storeLast(dst *atomic.Value, value string) {
	dst.Store(value)
}

func loadLast(src *atomic.Value) string {
	v := src.Load()
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func UpdateLastHit(value string)     { storeLast(&lastHit, value) }
func GetLastHit() string             { return loadLast(&lastHit) }
func UpdateLastFree(value string)    { storeLast(&lastFree, value) }
func GetLastFree() string            { return loadLast(&lastFree) }
func UpdateLastFactor(value string)  { storeLast(&lastFactor, value) }
func GetLastFactor() string          { return loadLast(&lastFactor) }
func UpdateLastFail(value string)    { storeLast(&lastFail, value) }
func GetLastFail() string            { return loadLast(&lastFail) }
func UpdateLastToCheck(value string) { storeLast(&lastToCheck, value) }
func GetLastToCheck() string         { return loadLast(&lastToCheck) }
func UpdateLastBanIP(value string)   { storeLast(&lastBanIP, value) }
func GetLastBanIP() string           { return loadLast(&lastBanIP) }
func UpdateLastExpired(value string) { storeLast(&lastExpired, value) }
func GetLastExpired() string         { return loadLast(&lastExpired) }
