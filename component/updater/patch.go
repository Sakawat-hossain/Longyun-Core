package updater

import (
	"context"
	"sync"
	"time"

	"github.com/metacubex/mihomo/log"
)

var (
	GeoUpdateHook func(geoType string, updating bool, skipped bool, updateErr error)
)

func sendGeoUpdateStatus(geoType string, updating bool, skipped bool, updateErr error) {
	if GeoUpdateHook != nil {
		GeoUpdateHook(geoType, updating, skipped, updateErr)
	}
}

var (
	geoUpdateMu     sync.Mutex
	geoUpdateCancel context.CancelFunc
)

// CancelGeoUpdater stops any active periodic GEO database updater goroutine.
func CancelGeoUpdater() {
	geoUpdateMu.Lock()
	defer geoUpdateMu.Unlock()
	if geoUpdateCancel != nil {
		geoUpdateCancel()
		geoUpdateCancel = nil
	}
}

func RegisterGeoUpdaterWithCancel() {
	geoUpdateMu.Lock()
	if geoUpdateCancel != nil {
		geoUpdateCancel()
		geoUpdateCancel = nil
	}

	if updateInterval <= 0 {
		geoUpdateMu.Unlock()
		log.Errorln("[GEO] Invalid update interval: %d", updateInterval)
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	geoUpdateCancel = cancel
	interval := time.Duration(updateInterval) * time.Hour
	geoUpdateMu.Unlock()

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		lastUpdate, err := getUpdateTime()
		if err != nil || lastUpdate.Add(interval).Before(time.Now()) {
			if err != nil {
				log.Warnln("[GEO] Get GEO database update time failed (%v), attempting update now", err)
			} else {
				log.Infoln("[GEO] Database has not been updated for %v, update now", interval)
			}
			if err := UpdateGeoDatabases(); err != nil {
				// Do not kill the periodic ticker on boot failure (e.g. offline/GFW);
				// keep the loop alive so the next scheduled tick retries.
				log.Errorln("[GEO] Failed to update GEO database: %s", err.Error())
			}
		} else {
			log.Infoln("[GEO] last update time %s", lastUpdate)
		}

		for {
			select {
			case <-ctx.Done():
				log.Infoln("[GEO] Geo updater stopped")
				return
			case <-ticker.C:
				log.Infoln("[GEO] updating database every %v", interval)
				if err := UpdateGeoDatabases(); err != nil {
					log.Errorln("[GEO] Failed to update GEO database: %s", err.Error())
				}
			}
		}
	}()
}
