package ntp

import (
	"context"
	"fmt"
	"net"
	stdhttp "net/http"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/dialer"
	"github.com/metacubex/mihomo/component/proxydialer"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	mihomoNtp "github.com/metacubex/mihomo/ntp"

	M "github.com/metacubex/sing/common/metadata"
	"github.com/metacubex/sing/common/ntp"
)

var globalSrv *Service
var globalMu sync.Mutex

var fallbackNTPServers = []string{
	"ntp.aliyun.com:123",
	"ntp.tencent.com:123",
	"time.cloudflare.com:123",
	"time.apple.com:123",
	"pool.ntp.org:123",
}

var fallbackHTTPDateURLs = []string{
	"https://cp.cloudflare.com/generate_204",
	"https://www.apple.com/library/test/success.html",
	"https://connect.rom.miui.com/generate_204",
}

type Service struct {
	server         M.Socksaddr
	cDialer        C.Dialer
	dialer         proxydialer.SingDialer
	ticker         *time.Ticker
	ctx            context.Context
	cancel         context.CancelFunc
	syncSystemTime bool
}

func ReCreateNTPService(server string, interval time.Duration, dialerProxy string, tunnel C.Tunnel, syncSystemTime bool) {
	globalMu.Lock()
	defer globalMu.Unlock()
	if globalSrv != nil {
		globalSrv.Stop()
	}
	if server == "" || interval <= 0 {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	var cDialer C.Dialer = dialer.NewDialer()
	if dialerProxy != "" {
		cDialer = proxydialer.NewByName(dialerProxy, tunnel)
	}
	globalSrv = &Service{
		server:         M.ParseSocksaddr(server),
		cDialer:        cDialer,
		dialer:         proxydialer.NewSingDialer(cDialer),
		ticker:         time.NewTicker(interval * time.Minute),
		ctx:            ctx,
		cancel:         cancel,
		syncSystemTime: syncSystemTime,
	}
	globalSrv.Start()
}

func (srv *Service) Start() {
	log.Infoln("NTP service start, sync system time is %t", srv.syncSystemTime)
	go srv.loopUpdate()
}

func (srv *Service) Stop() {
	log.Infoln("NTP service stop")
	srv.cancel()
}

const clockSkewNotifyThreshold = 15 * time.Second

func (srv *Service) applyOffset(offset time.Duration, remoteTime time.Time) {
	if offset > time.Duration(0) {
		log.Infoln("System clock is ahead of NTP time by %s", offset)
	} else if offset < time.Duration(0) {
		log.Infoln("System clock is behind NTP time by %s", -offset)
	}
	mihomoNtp.SetOffset(offset)
	if offset >= clockSkewNotifyThreshold || offset <= -clockSkewNotifyThreshold {
		mihomoNtp.NotifySkew(offset)
	}
	if srv.syncSystemTime {
		syncErr := setSystemTime(remoteTime)
		if syncErr == nil {
			log.Infoln("Sync system time success: %s", remoteTime.Local().Format(ntp.TimeLayout))
		} else {
			log.Errorln("Write time to system: %s", syncErr)
			srv.syncSystemTime = false
		}
	}
}

func (srv *Service) candidateServers() []M.Socksaddr {
	primary := srv.server.String()
	servers := make([]M.Socksaddr, 0, len(fallbackNTPServers)+1)
	if srv.server.IsValid() {
		servers = append(servers, srv.server)
	}
	for _, hostPort := range fallbackNTPServers {
		if hostPort == primary {
			continue
		}
		if addr := M.ParseSocksaddr(hostPort); addr.IsValid() {
			servers = append(servers, addr)
		}
	}
	return servers
}

func (srv *Service) exchangeHTTPDate() (time.Duration, time.Time, error) {
	client := &stdhttp.Client{
		Timeout: 5 * time.Second,
		Transport: &stdhttp.Transport{
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				return srv.cDialer.DialContext(ctx, network, addr)
			},
			DisableKeepAlives: true,
		},
	}
	var lastErr error
	for _, rawURL := range fallbackHTTPDateURLs {
		if srv.ctx.Err() != nil {
			return 0, time.Time{}, srv.ctx.Err()
		}
		reqCtx, cancel := context.WithTimeout(srv.ctx, 5*time.Second)
		req, err := stdhttp.NewRequestWithContext(reqCtx, stdhttp.MethodHead, rawURL, nil)
		if err != nil {
			cancel()
			lastErr = err
			continue
		}
		t0 := time.Now()
		resp, err := client.Do(req)
		t1 := time.Now()
		cancel()
		if err != nil {
			lastErr = err
			continue
		}
		dateHeader := resp.Header.Get("Date")
		_ = resp.Body.Close()
		if dateHeader == "" {
			lastErr = fmt.Errorf("missing Date header from %s", rawURL)
			continue
		}
		parsed, err := stdhttp.ParseTime(dateHeader)
		if err != nil {
			lastErr = err
			continue
		}
		midpoint := t0.Add(t1.Sub(t0) / 2)
		// ClockOffset = remoteTime - localTime (matching sing/common/ntp)
		offset := parsed.Sub(midpoint)
		return offset, parsed, nil
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no HTTP Date servers available")
	}
	return 0, time.Time{}, lastErr
}

func (srv *Service) update() error {
	var lastErr error
	for _, target := range srv.candidateServers() {
		if srv.ctx.Err() != nil {
			return nil
		}
		reqCtx, cancel := context.WithTimeout(srv.ctx, 4*time.Second)
		response, err := ntp.Exchange(reqCtx, srv.dialer, target)
		cancel()
		if err == nil {
			srv.applyOffset(response.ClockOffset, response.Time)
			return nil
		}
		lastErr = err
		if srv.ctx.Err() != nil {
			return nil
		}
	}

	if offset, remoteTime, err := srv.exchangeHTTPDate(); err == nil {
		srv.applyOffset(offset, remoteTime)
		return nil
	} else if lastErr == nil {
		lastErr = err
	}
	return lastErr
}

func (srv *Service) loopUpdate() {
	defer mihomoNtp.SetOffset(0)
	defer srv.ticker.Stop()
	for {
		err := srv.update()
		if err != nil {
			log.Warnln("Sync time failed: %s", err)
		}
		select {
		case <-srv.ctx.Done():
			return
		case <-srv.ticker.C:
		}
	}
}
