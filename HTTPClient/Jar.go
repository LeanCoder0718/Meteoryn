package httpclient

import (
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	parametros "github.com/LeanCoder0718/Meteoryn/HTTPClient/Parametros"

	"golang.org/x/net/publicsuffix"
)

// Jar almacena cookies con semÃ¡ntica configurable:
//   - Domain explÃ­cito vÃ¡lido: comparte entre el dominio y sus subdominios.
//   - Cookie sin Domain: host-only por defecto (RFC 6265).
//   - CookieConfig.ShareCookiesAcrossSubdomains=true habilita el modo legacy
//     que agrupa host-only cookies por eTLD+1.
//
// Nunca acepta Domain apuntando a un public suffix ni a un dominio ajeno.
type Jar struct {
	mu      sync.RWMutex
	cookies map[string]*storedCookie
	cfg     parametros.CookieConfig
}

type storedCookie struct {
	cookie    *http.Cookie
	createdAt time.Time
}

func NewJar(cfg parametros.CookieConfig) *Jar {
	if cfg.MaxCookiesPerDomain <= 0 {
		cfg.MaxCookiesPerDomain = 180
	}
	return &Jar{
		cookies: make(map[string]*storedCookie),
		cfg:     cfg,
	}
}

func NewJarDefault() *Jar { return NewJar(parametros.Default().Cookie) }

func (j *Jar) Cookies(u *url.URL) []*http.Cookie {
	if j == nil || u == nil {
		return nil
	}
	host := strings.ToLower(u.Hostname())
	if host == "" {
		return nil
	}
	reqPath := u.EscapedPath()
	if reqPath == "" {
		reqPath = "/"
	}
	isHTTPS := strings.EqualFold(u.Scheme, "https")
	now := time.Now()

	j.mu.RLock()
	out := make([]*http.Cookie, 0, len(j.cookies))
	for _, sc := range j.cookies {
		if sc == nil || sc.cookie == nil || !j.matches(host, reqPath, isHTTPS, sc, now) {
			continue
		}
		clone := *sc.cookie
		out = append(out, &clone)
	}
	j.mu.RUnlock()

	sort.Slice(out, func(i, k int) bool {
		pi, pk := cookiePath(out[i]), cookiePath(out[k])
		if len(pi) != len(pk) {
			return len(pi) > len(pk)
		}
		if out[i].Name != out[k].Name {
			return out[i].Name < out[k].Name
		}
		return out[i].Domain < out[k].Domain
	})
	return out
}

func (j *Jar) SetCookies(u *url.URL, cookies []*http.Cookie) {
	if j == nil || u == nil || len(cookies) == 0 {
		return
	}
	host := strings.ToLower(u.Hostname())
	if host == "" {
		return
	}
	reqPath := u.EscapedPath()
	if reqPath == "" {
		reqPath = "/"
	}

	j.mu.Lock()
	defer j.mu.Unlock()
	now := time.Now()
	for _, c := range cookies {
		if c == nil || c.Name == "" {
			continue
		}
		if isDeleteCookie(c, now) {
			j.deleteLocked(host, c, reqPath)
			continue
		}
		j.storeLocked(host, c, reqPath, now)
	}
	j.evictLocked()
}

func (j *Jar) matches(host, reqPath string, isHTTPS bool, sc *storedCookie, now time.Time) bool {
	c := sc.cookie
	if isExpired(sc, now) || (c.Secure && !isHTTPS) || !pathMatch(cookiePath(c), reqPath) {
		return false
	}
	scope := strings.ToLower(c.Domain)
	if strings.HasPrefix(scope, "*") {
		return host == strings.TrimPrefix(scope, "*")
	}
	return host == scope || strings.HasSuffix(host, "."+scope)
}

func (j *Jar) storeLocked(host string, c *http.Cookie, reqPath string, now time.Time) {
	domain := strings.ToLower(strings.TrimSpace(c.Domain))
	domain = strings.TrimPrefix(domain, ".")

	var scope string
	if domain != "" {
		if host != domain && !strings.HasSuffix(host, "."+domain) {
			return
		}
		if j.cfg.RejectPublicSuffixes && isPublicSuffixDomain(domain) {
			return
		}
		scope = domain
	} else {
		if j.cfg.DisableHostOnly || j.cfg.ShareCookiesAcrossSubdomains {
			scope = j.bucketKey(host)
		} else {
			scope = "*" + host
		}
	}
	if scope == "" {
		return
	}

	path := c.Path
	if path == "" {
		path = defaultPath(reqPath)
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}

	clone := *c
	clone.Domain = scope
	clone.Path = path
	key := cookieKey(clone.Name, path, scope)
	j.cookies[key] = &storedCookie{cookie: &clone, createdAt: now}
}

func (j *Jar) deleteLocked(host string, c *http.Cookie, reqPath string) {
	path := c.Path
	if path == "" {
		path = defaultPath(reqPath)
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	domain := strings.ToLower(strings.TrimSpace(c.Domain))
	domain = strings.TrimPrefix(domain, ".")

	if domain != "" {
		if host != domain && !strings.HasSuffix(host, "."+domain) {
			return
		}
		for _, scope := range []string{domain, j.bucketKey(domain)} {
			key := cookieKey(c.Name, path, scope)
			delete(j.cookies, key)
		}
		return
	}

	candidates := []string{"*" + host}
	if j.cfg.DisableHostOnly || j.cfg.ShareCookiesAcrossSubdomains {
		candidates = append(candidates, j.bucketKey(host))
	}
	for _, scope := range candidates {
		key := cookieKey(c.Name, path, scope)
		delete(j.cookies, key)
	}
}

func (j *Jar) evictLocked() {
	limit := j.cfg.MaxCookiesPerDomain
	if limit <= 0 {
		limit = 180
	}
	now := time.Now()
	perScope := make(map[string][]string)
	for key, sc := range j.cookies {
		if sc == nil || sc.cookie == nil || isExpired(sc, now) {
			delete(j.cookies, key)
			continue
		}
		scope := strings.ToLower(sc.cookie.Domain)
		perScope[scope] = append(perScope[scope], key)
	}
	for _, keys := range perScope {
		if len(keys) <= limit {
			continue
		}
		sort.Slice(keys, func(i, k int) bool {
			return j.cookies[keys[i]].createdAt.Before(j.cookies[keys[k]].createdAt)
		})
		for len(keys) > limit {
			delete(j.cookies, keys[0])
			keys = keys[1:]
		}
	}
}

func cookieKey(name, path, domain string) string {
	return name + "|" + path + "|" + domain
}

func (j *Jar) bucketKey(host string) string {
	if etld, err := publicsuffix.EffectiveTLDPlusOne(host); err == nil && etld != "" {
		return strings.ToLower(etld)
	}
	if rd := RootDomain(host); rd != "" {
		return rd
	}
	return host
}

func cookiePath(c *http.Cookie) string {
	if c.Path == "" {
		return "/"
	}
	return c.Path
}

func defaultPath(reqPath string) string {
	if reqPath == "" {
		return "/"
	}
	idx := strings.LastIndex(reqPath, "/")
	if idx <= 0 {
		return "/"
	}
	return reqPath[:idx]
}

func pathMatch(cookiePath, reqPath string) bool {
	if reqPath == "" {
		reqPath = "/"
	}
	if cookiePath == "" {
		cookiePath = "/"
	}
	if reqPath == cookiePath {
		return true
	}
	return strings.HasPrefix(reqPath, cookiePath) &&
		(strings.HasSuffix(cookiePath, "/") ||
			(len(reqPath) > len(cookiePath) && reqPath[len(cookiePath)] == '/'))
}

func isDeleteCookie(c *http.Cookie, now time.Time) bool {
	return c.MaxAge < 0 || (!c.Expires.IsZero() && !c.Expires.After(now))
}

func isExpired(sc *storedCookie, now time.Time) bool {
	c := sc.cookie
	if c == nil {
		return true
	}
	if c.MaxAge < 0 {
		return true
	}
	if c.MaxAge > 0 {
		return now.Sub(sc.createdAt) >= time.Duration(c.MaxAge)*time.Second
	}
	return !c.Expires.IsZero() && !c.Expires.After(now)
}

func isPublicSuffixDomain(domain string) bool {
	suffix, icann := publicsuffix.PublicSuffix(domain)
	return icann && suffix == domain
}

func (j *Jar) Clear() {
	if j == nil {
		return
	}
	j.mu.Lock()
	j.cookies = make(map[string]*storedCookie)
	j.mu.Unlock()
}

func (j *Jar) Len() int {
	if j == nil {
		return 0
	}
	j.mu.RLock()
	defer j.mu.RUnlock()
	return len(j.cookies)
}

func (j *Jar) Domains() []string {
	if j == nil {
		return nil
	}
	j.mu.RLock()
	defer j.mu.RUnlock()
	seen := make(map[string]struct{}, len(j.cookies))
	out := make([]string, 0, len(j.cookies))
	for _, sc := range j.cookies {
		if sc == nil || sc.cookie == nil {
			continue
		}
		d := strings.ToLower(sc.cookie.Domain)
		if _, ok := seen[d]; !ok {
			seen[d] = struct{}{}
			out = append(out, d)
		}
	}
	sort.Strings(out)
	return out
}
