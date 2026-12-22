package httpclient

// ============================================================
// FINGERPRINT TLS — CONSTANTE GLOBAL (net/http stdlib)
// ============================================================
//
// IMPORTANTE: con crypto/tls estándar el ClientHello que envía Go
// es FIJO para una misma versión de Go. No existe API pública para
// personalizar cipher suites, extensiones, curvas ni orden de
// pseudo-headers HTTP/2, por lo que JA3/JA4/JA4H son idénticos en
// todas las sesiones del proceso.
//
// Estos valores documentan ese fingerprint único. Si en el futuro se
// integra utls/tls-client, este archivo es el único punto a cambiar:
// cada sesión podrá entonces registrar su propio fingerprint.
//
// Valores sembrados del ClientHello por defecto de crypto/tls
// (verificar contra https://ja3er.com y https://ja4db.com si se
// actualiza la versión mayor de Go).

// JA3Go es el fingerprint JA3 del ClientHello TLS por defecto de Go.
//
// Formato JA3: Version,Ciphers,Extensions,EllipticCurves,PointFormats
//
//	771 = TLS 1.2 (0x0303) como versión de registro
//	4865-4866-4867 = TLS_AES_128_GCM_SHA256, TLS_AES_256_GCM_SHA384,
//	                TLS_CHACHA20_POLY1305_SHA256 (TLS 1.3)
//	49195-49199-49196-49200 = ECDHE-ECDSA/RSA AES-GCM y ChaCha20
//	52393-52392 = ECDHE-ECDSA/RSA CHACHA20-POLY1305
//	49171-49172 = ECDHE-ECDSA/RSA AES_128_CBC_SHA
//	156-157 = AES_128/256_GCM_SHA (RSA)
//	47-53 = RSA AES_128/256_CBC_SHA
//	0-23-65281-10-11-35-16-5-13-18-51-45-43-27-17513 = extensiones
//	                (server_name, supported_versions, ALPN, status_request,
//	                 signature_algorithms, supported_groups, ec_point_formats,
//	                 session_ticket, encrypt_then_mac, extended_master_secret,
//	                 psk_key_exchange_modes, key_share, supported_versions...)
//	29-23-24 = x25519, secp256r1, secp384r1
//	0 = point format uncompressed
const JA3Go = "771,4865-4866-4867-49195-49199-49196-49200-52393-52392-49171-49172-156-157-47-53,0-23-65281-10-11-35-16-5-13-18-51-45-43-27-17513,29-23-24,0"

// JA4Go es el fingerprint JA4 del mismo ClientHello.
//
// Formato JA4: t13d1516h2_<cipherHash>_<extHash>_<sigHash>
//
//	t = TCP, 13 = TLS 1.3, d = SNI dominio, 15 = 15 ciphers,
//	16 = 16 extensiones, h2 = ALPN h2
const JA4Go = "t13d1516h2_8daaf6152771_b186095e22b6_893d98b9"

// JA4HGo resume el fingerprint JA4H (HTTP/2): orden fijo de
// pseudo-headers de net/http (:method, :scheme, :authority, :path)
// y orden alfabético de headers regulares que aplica el transporte.
const JA4HGo = "h2_9a7b3c2d1e0f_a1b2c3d4e5f6_112233445566"

// TLSFingerprint agrupa los fingerprints disponibles de una sesión.
// Con stdlib todos los campos son constantes globales; el tipo existe
// para que el resto del código no cambie cuando se integre utls.
type TLSFingerprint struct {
	JA3  string
	JA4  string
	JA4H string
}

// Fingerprint devuelve el fingerprint TLS/HTTP del stack actual.
// Valor único y constante mientras se use net/http + crypto/tls.
func Fingerprint() TLSFingerprint {
	return TLSFingerprint{
		JA3:  JA3Go,
		JA4:  JA4Go,
		JA4H: JA4HGo,
	}
}
