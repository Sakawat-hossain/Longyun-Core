package mmdb

import (
	"sync"

	mihomoOnce "github.com/metacubex/mihomo/common/once"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	"github.com/oschwald/maxminddb-golang"
)

type databaseType = uint8

const (
	typeMaxmind databaseType = iota
	typeSing
	typeMetaV0
)

var (
	ipReader  IPReader
	asnReader ASNReader
	ipOnce    sync.Once
	asnOnce   sync.Once
	ipMu      sync.Mutex
	asnMu     sync.Mutex
)

func LoadFromBytes(buffer []byte) {
	ipOnce.Do(func() {
		mmdb, err := maxminddb.FromBytes(buffer)
		if err != nil {
			log.Fatalln("Can't load mmdb: %s", err.Error())
		}
		ipReader = IPReader{Reader: mmdb}
		switch mmdb.Metadata.DatabaseType {
		case "sing-geoip":
			ipReader.databaseType = typeSing
		case "Meta-geoip0":
			ipReader.databaseType = typeMetaV0
		default:
			ipReader.databaseType = typeMaxmind
		}
	})
}

func Verify(path string) bool {
	instance, err := maxminddb.Open(path)
	if err == nil {
		instance.Close()
	}
	return err == nil
}

func IPInstance() IPReader {
	ipOnce.Do(func() {
		mmdbPath := C.Path.MMDB()
		log.Infoln("Load MMDB file: %s", mmdbPath)
		mmdb, err := maxminddb.Open(mmdbPath)
		if err != nil {
			log.Fatalln("Can't load MMDB: %s", err.Error())
		}
		ipReader = IPReader{Reader: mmdb}
		switch mmdb.Metadata.DatabaseType {
		case "sing-geoip":
			ipReader.databaseType = typeSing
		case "Meta-geoip0":
			ipReader.databaseType = typeMetaV0
		default:
			ipReader.databaseType = typeMaxmind
		}
	})

	return ipReader
}

func ASNInstance() ASNReader {
	asnOnce.Do(func() {
		ASNPath := C.Path.ASN()
		log.Infoln("Load ASN file: %s", ASNPath)
		asn, err := maxminddb.Open(ASNPath)
		if err != nil {
			log.Fatalln("Can't load ASN: %s", err.Error())
		}
		asnReader = ASNReader{Reader: asn}
	})

	return asnReader
}

func ReloadIP() {
	ipMu.Lock()
	defer ipMu.Unlock()
	mihomoOnce.Reset(&ipOnce)
}

func ReloadASN() {
	asnMu.Lock()
	defer asnMu.Unlock()
	mihomoOnce.Reset(&asnOnce)
}

// CloseIP safely closes an already-opened IP MMDB reader without forcing a
// load (which would Fatalln if the file does not exist yet on disk) and resets
// ipOnce so the next lookup opens the new database.
func CloseIP() {
	ipMu.Lock()
	defer ipMu.Unlock()
	if ipReader.Reader != nil {
		_ = ipReader.Reader.Close()
		ipReader.Reader = nil
	}
	mihomoOnce.Reset(&ipOnce)
}

// CloseASN safely closes an already-opened ASN MMDB reader without forcing a
// load and resets asnOnce so the next lookup opens the new database.
func CloseASN() {
	asnMu.Lock()
	defer asnMu.Unlock()
	if asnReader.Reader != nil {
		_ = asnReader.Reader.Close()
		asnReader.Reader = nil
	}
	mihomoOnce.Reset(&asnOnce)
}
