package xiaomi

import (
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/internal/app"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/xiaomi/legacy"
)

// Every connection to a Xiaomi camera starts with a cloud call: the cloud
// hands out the device's P2P id and signs our client key, and the device lets
// in only a client whose key carries that signature. The video itself then
// flows over the LAN. So while the cloud is unreachable the camera is as good
// as gone -- unless the last credentials it issued are kept.
//
// Measured on an IMILAB EC2 gateway: the signature is not single-use. The
// same client key and signature opened the camera again two minutes later
// without any cloud call. What ends their life is the device rotating its own
// key (`device_public`), after which the cloud must sign again. The device
// key was seen unchanged for at least 48 minutes and changed between days.
// Hence this cache is a bridge over an internet outage, not a replacement
// for the cloud, and the log says how old the credentials being reused are.
//
// The cache is written next to the config file so it survives a restart,
// which is when it is needed most: a power cut tends to take the internet
// connection down with it. It holds the client's private key and the cloud's
// signature, the same sensitivity as the account token in the config, and is
// kept owner-readable only.

type p2pCreds struct {
	Query map[string]string `json:"query"`
	// When the cloud issued these credentials.
	IssuedAt time.Time `json:"issued_at"`
	// Since when the device has presented this `device_public`. Carried over
	// from the previous credentials when the key did not change, so that a
	// key change can be logged with how long the previous key was in use.
	KeySince time.Time `json:"key_since"`

	saved time.Time // when they were last written to the disk
}

// Query parameters that getLegacyURL and getMissURL fill in from the cloud.
var p2pKeys = []string{
	"uid", "client_public", "client_private", "device_public", "sign", "password", "vendor",
}

var (
	p2pCache   = map[string]*p2pCreds{} // by did
	p2pCacheMu sync.Mutex
)

func p2pCachePath() string {
	if app.ConfigPath == "" {
		return ""
	}
	return filepath.Join(filepath.Dir(app.ConfigPath), "xiaomi_p2p_cache.json")
}

func loadP2PCache() {
	path := p2pCachePath()
	if path == "" {
		return
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var saved map[string]*p2pCreds
	if err = json.Unmarshal(b, &saved); err != nil {
		log.Warn().Err(err).Msgf("xiaomi: ignoring unreadable P2P cache %s", path)
		return
	}
	p2pCacheMu.Lock()
	for did, creds := range saved {
		if creds != nil && len(creds.Query) > 0 {
			p2pCache[did] = creds
		}
	}
	n := len(p2pCache)
	p2pCacheMu.Unlock()
	if n > 0 {
		log.Info().Msgf("xiaomi: loaded P2P credentials for %d device(s) from %s", n, path)
	}
}

func saveP2PCache() {
	path := p2pCachePath()
	if path == "" {
		return
	}
	p2pCacheMu.Lock()
	b, err := json.MarshalIndent(p2pCache, "", "  ")
	p2pCacheMu.Unlock()
	if err != nil {
		return
	}
	if err = os.WriteFile(path, b, 0o600); err != nil {
		log.Warn().Err(err).Msgf("xiaomi: can't write P2P cache %s", path)
	}
}

// rememberP2P keeps the credentials in the URL the cloud just helped build.
func rememberP2P(did, rawURL string) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return
	}
	query := u.Query()
	creds := &p2pCreds{Query: map[string]string{}}
	for _, key := range p2pKeys {
		if value := query.Get(key); value != "" {
			creds.Query[key] = value
		}
	}
	if creds.Query["sign"] == "" && creds.Query["password"] == "" {
		return // nothing the device would accept
	}

	now := time.Now()
	creds.IssuedAt = now
	creds.KeySince = now

	p2pCacheMu.Lock()
	prev := p2pCache[did]
	if prev != nil {
		if prev.Query["device_public"] == creds.Query["device_public"] {
			creds.KeySince = prev.KeySince
		} else {
			// Logged here because this is the only place that sees both
			// keys; whoever reads the log learns how long a key lasts.
			log.Info().Msgf(
				"xiaomi: did=%s device key changed, the previous one was in use for %s",
				did, now.Sub(prev.KeySince).Round(time.Second),
			)
		}
	}
	// Those with the same device key are as good after a restart, so there is no
	// need to write every few minutes.
	save := prev == nil || creds.KeySince == now || now.Sub(prev.saved) >= freshSave
	creds.saved = now
	if !save {
		creds.saved = prev.saved
	}
	p2pCache[did] = creds
	p2pCacheMu.Unlock()

	if save {
		saveP2PCache()
	}
}

func hasP2P(did string) bool {
	p2pCacheMu.Lock()
	defer p2pCacheMu.Unlock()
	return p2pCache[did] != nil
}

// cachedP2PURL rebuilds the dial URL for a device from the last credentials
// the cloud issued for it, and says how old they are and for how long the
// device has been seen with the key they are bound to. The bool is false
// when none are known.
func cachedP2PURL(u *url.URL, did string) (string, time.Duration, time.Duration, bool) {
	p2pCacheMu.Lock()
	creds := p2pCache[did]
	p2pCacheMu.Unlock()
	if creds == nil {
		return "", 0, 0, false
	}
	query := u.Query()
	for key, value := range creds.Query {
		query.Set(key, value)
	}
	cached := *u
	cached.RawQuery = query.Encode()
	return cached.String(), time.Since(creds.IssuedAt), time.Since(creds.KeySince), true
}

// forgetP2P drops the credentials for a device. Called when a dial made with
// them brought no media: the device has rotated its key, and keeping them
// would cost every next attempt during a cloud outage another stalled dial.
func forgetP2P(did string) {
	p2pCacheMu.Lock()
	_, had := p2pCache[did]
	delete(p2pCache, did)
	p2pCacheMu.Unlock()
	if had {
		saveP2PCache()
	}
}

// cachedProducer is a producer dialled with cached credentials. If it ends
// without a single byte received, the credentials were stale and are dropped.
type cachedProducer struct {
	core.Producer
	did string
	age time.Duration
	// A battery camera can stay silent for reasons of its own, and during an
	// outage there is nothing to replace the credentials with. The pause after a
	// few failures (pause.go) limits what trying them again costs.
	keep bool
}

func (p *cachedProducer) Start() error {
	err := p.Producer.Start()
	if lp, ok := p.Producer.(*legacy.Producer); ok && lp.Recv == 0 && !p.keep {
		log.Warn().Msgf(
			"xiaomi: cached P2P credentials for did=%s (issued %s ago) brought no media, dropping them",
			p.did, p.age.Round(time.Second),
		)
		forgetP2P(p.did)
	}
	return err
}

// MarshalJSON keeps the API output identical to the wrapped producer's: the
// stream listing is what clients use to tell whether a stream carries media.
func (p *cachedProducer) MarshalJSON() ([]byte, error) {
	return json.Marshal(p.Producer)
}
