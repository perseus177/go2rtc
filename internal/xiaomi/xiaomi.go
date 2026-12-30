package xiaomi

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/internal/api"
	"github.com/AlexxIT/go2rtc/internal/app"
	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/xiaomi"
	"github.com/AlexxIT/go2rtc/pkg/xiaomi/crypto"
	"github.com/AlexxIT/go2rtc/pkg/xiaomi/legacy"
	"github.com/rs/zerolog"
)

func Init() {
	var v struct {
		Cfg       map[string]string `yaml:"xiaomi"`
		Passcodes map[string]string `yaml:"xiaomi_passcode"`
		Battery   struct {
			Linger   int    `yaml:"linger"`
			Max      int    `yaml:"max"`
			Language string `yaml:"language"`
			Renew    int    `yaml:"renew"`
		} `yaml:"xiaomi_battery"`
	}
	app.LoadConfig(&v)

	tokens = v.Cfg
	passcodes = v.Passcodes

	log = app.GetLogger("xiaomi")

	loadP2PCache()

	if v.Battery.Language != "" {
		standInLanguage = v.Battery.Language
	}
	initBattery(v.Battery.Linger, v.Battery.Max)
	keepP2PFresh(time.Duration(v.Battery.Renew) * time.Second)

	streams.HandleFunc("xiaomi", func(rawURL string) (core.Producer, error) {
		started := time.Now()
		if err := checkPause(rawURL, started); err != nil {
			var limit *limitError
			if errors.As(err, &limit) {
				if standIn := newStandIn(rawURL, standInLimit); standIn != nil {
					return standIn, nil
				}
			}
			return nil, err
		}
		stopOtherQualities(rawURL)
		leaveCard(rawURL)
		prod, stage, wakeup, err := openCamera(rawURL)
		messages, steps := gatewayReport(prod, err)
		logOpen(rawURL, stage, time.Since(started), wakeup, messages, steps, err)
		notePause(rawURL, err, time.Now())
		return prod, err
	})

	api.HandleFunc("api/xiaomi", apiXiaomi)
}

// Where opening a camera failed.
const (
	stageCloud  = "cloud"  // getting the P2P credentials
	stageDevice = "device" // connecting to the device and waiting for video
)

func openCamera(rawURL string) (prod core.Producer, stage, wakeup string, err error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, stageCloud, "", err
	}

	var cached *cachedProducer
	if u.User != nil {
		// Whatever the outcome, report the answer if it has come by then.
		answer := wakeUpCamera(u)
		defer func() {
			select {
			case wakeup = <-answer:
			default:
			}
		}()

		var age time.Duration
		rawURL, age, err = getCameraURL(u)
		if err != nil {
			return nil, stageCloud, "", err
		}
		if age > 0 {
			query := u.Query()
			cached = &cachedProducer{did: query.Get("did"), age: age, keep: sleeps(query.Get("model"))}
		}
	}

	log.Debug().Msgf("xiaomi: dial %s", rawURL)

	prod, err = xiaomi.Dial(rawURL)
	if err != nil && sleeps(u.Query().Get("model")) && gatewayBusy(err) {
		log.Debug().Msgf("xiaomi: gateway busy (%s), trying once more", err)
		prod, err = xiaomi.Dial(rawURL)
	}
	if err != nil {
		if cached != nil && !cached.keep {
			// Could not even connect with them; they are no good.
			log.Warn().Msgf(
				"xiaomi: cached P2P credentials for did=%s rejected (%s), dropping them",
				cached.did, err,
			)
			forgetP2P(cached.did)
		}
		return nil, stageDevice, "", err
	}
	if cached != nil {
		cached.Producer = prod
		return cached, stageDevice, "", nil
	}
	return prod, stageDevice, "", nil
}

// gatewayReport is what the device said on its own while the camera was being
// opened, and how long each step took, whether it worked or not. A failure
// means little without knowing what the same device does when all is well.
func gatewayReport(prod core.Producer, err error) (messages, steps string) {
	if err != nil {
		var startErr *legacy.StartError
		if errors.As(err, &startErr) {
			return startErr.Messages, startErr.Steps
		}
		return "", ""
	}
	if cached, ok := prod.(*cachedProducer); ok {
		prod = cached.Producer
	}
	if lp, ok := prod.(*legacy.Producer); ok {
		return lp.Messages(), lp.Steps()
	}
	return "", ""
}

// logOpen writes one line per attempt to open a camera. The viewers can't be
// relied on for that: RTSP logs a failure without saying which device it was,
// WebRTC and MSE log theirs only at debug level. The format is read by the
// Home Assistant integration.
func logOpen(rawURL, stage string, took time.Duration, wakeup, messages, steps string, err error) {
	u, parseErr := url.Parse(rawURL)
	if parseErr != nil {
		return
	}
	query := u.Query()
	did, mac := query.Get("did"), query.Get("mac")

	if err != nil {
		log.Warn().Msgf(
			"xiaomi: open failed did=%s mac=%s stage=%s after=%.1fs wakeup=%q messages=%q steps=%q error=%q",
			did, mac, stage, took.Seconds(), wakeup, messages, steps, err.Error(),
		)
		return
	}
	log.Debug().Msgf(
		"xiaomi: opened did=%s mac=%s after=%.1fs wakeup=%q messages=%q steps=%q",
		did, mac, took.Seconds(), wakeup, messages, steps,
	)
}

var log zerolog.Logger

var tokens map[string]string

// passcodes by did. A device protected with a passcode in the Mi Home app gets
// no P2P credentials unless the request carries it. They live in the config
// and not in the stream URL, because URLs are logged and listed by the API.
var passcodes map[string]string
var clouds map[string]*xiaomi.Cloud
var cloudsMu sync.Mutex

// loginRetries is the number of additional login attempts. The Xiaomi account
// server sometimes fails the TLS handshake, and a single blip should not fail
// the stream.
const loginRetries = 1

func login(userID string) (*xiaomi.Cloud, error) {
	for i := 0; ; i++ {
		cloud := xiaomi.NewCloud(AppXiaomiHome)
		err := cloud.LoginWithToken(userID, tokens[userID])
		if err == nil {
			return cloud, nil
		}

		// only a network error is worth a retry, a rejected token is not
		var netErr *url.Error
		if i == loginRetries || !errors.As(err, &netErr) {
			return nil, err
		}

		log.Debug().Err(err).Msg("xiaomi: login failed, retrying")

		time.Sleep(time.Second)
	}
}

func getCloud(userID string) (*xiaomi.Cloud, error) {
	cloudsMu.Lock()
	defer cloudsMu.Unlock()

	if cloud := clouds[userID]; cloud != nil {
		return cloud, nil
	}

	cloud, err := login(userID)
	if err != nil {
		return nil, err
	}
	if clouds == nil {
		clouds = map[string]*xiaomi.Cloud{userID: cloud}
	} else {
		clouds[userID] = cloud
	}
	return cloud, nil
}

// resetCloud drops the cached session, so the next getCloud logs in again.
func resetCloud(userID string, stale *xiaomi.Cloud) {
	cloudsMu.Lock()
	defer cloudsMu.Unlock()

	// only drop the session we have used ourselves, another goroutine may
	// have replaced it with a fresh one already
	if clouds[userID] == stale {
		delete(clouds, userID)
	}
}

func cloudRequest(userID, region, apiURL, params string) ([]byte, error) {
	cloud, err := getCloud(userID)
	if err != nil {
		return nil, err
	}

	res, err := cloud.Request(GetBaseURL(region), apiURL, params, nil)
	if err == nil || !errors.Is(err, xiaomi.ErrUnauthorized) {
		return res, err
	}

	// The serviceToken from the login has expired. Without this the cached
	// session would keep failing with 401 until go2rtc is restarted.
	log.Debug().Msg("xiaomi: session expired, logging in again")

	resetCloud(userID, cloud)

	if cloud, err = getCloud(userID); err != nil {
		return nil, err
	}
	return cloud.Request(GetBaseURL(region), apiURL, params, nil)
}

func cloudUserRequest(user *url.Userinfo, apiURL, params string) ([]byte, error) {
	userID := user.Username()
	region, _ := user.Password()
	return cloudRequest(userID, region, apiURL, params)
}

// getCameraURL completes the dial URL with the P2P credentials the cloud
// issues. When the cloud can't be reached, the last credentials it issued for
// this device are used instead; they keep working until the device rotates
// its key (see p2pcache.go). The duration is how old reused credentials are,
// and zero when they came fresh from the cloud.
func getCameraURL(u *url.URL) (string, time.Duration, error) {
	did := u.Query().Get("did")

	ask := freshCameraURL
	if sleeps(u.Query().Get("model")) && hasP2P(did) {
		ask = patientCameraURL
	}
	rawURL, err := ask(u)
	if err == nil {
		return rawURL, 0, nil
	}

	cached, age, keyAge, ok := cachedP2PURL(u, did)
	if !ok {
		return "", 0, err
	}
	// The key age is the number to watch: devices were seen to rotate the key
	// after about an hour, and the credentials die with it.
	log.Warn().Msgf(
		"xiaomi: cloud unavailable (%s), reusing P2P credentials for did=%s issued %s ago; the device key they are bound to was first seen %s ago",
		err, did, age.Round(time.Second), keyAge.Round(time.Second),
	)
	if age <= 0 {
		age = time.Nanosecond
	}
	return cached, age, nil
}

func getCloudCameraURL(url *url.URL) (string, error) {
	model := url.Query().Get("model")

	// The getMissURL request has a fallback to getP2PURL.
	// But for known models we can save one request to the cloud.
	if xiaomi.IsLegacy(model) {
		return getLegacyURL(url)
	}
	return getMissURL(url)
}

// devicePassParams is the request for P2P credentials. The Mi Home app adds the
// passcode only for a device that has one.
func devicePassParams(did string, clientPublic []byte, passcode string) (string, error) {
	params := map[string]string{
		"did":           did,
		"toSignAppData": hex.EncodeToString(clientPublic),
	}
	if passcode != "" {
		params["pincode"] = passcode
	}
	b, err := json.Marshal(params)
	return string(b), err
}

func getLegacyURL(url *url.URL) (string, error) {
	query := url.Query()

	clientPublic, clientPrivate, err := crypto.GenerateKey()
	if err != nil {
		return "", err
	}

	did := query.Get("did")
	passcode := passcodes[did]

	params, err := devicePassParams(did, clientPublic, passcode)
	if err != nil {
		return "", err
	}

	userID := url.User.Username()
	region, _ := url.User.Password()
	res, err := cloudRequest(userID, region, "/device/devicepass", params)
	if err != nil {
		return "", err
	}

	var v struct {
		UID       string `json:"p2p_id"`
		Password  string `json:"password"`
		PublicKey string `json:"p2p_dev_public_key"`
		Sign      string `json:"signForAppData"`
	}
	if err = json.Unmarshal(res, &v); err != nil {
		return "", err
	}

	// The cloud can answer with success and still issue nothing. Dialling with
	// empty credentials then fails with a misleading "unsupported model", so
	// say what really happened, including the reply's status fields.
	if v.UID == "" || (v.Sign == "" && v.Password == "") {
		var status struct {
			Ret    json.RawMessage `json:"ret"`
			Region string          `json:"region"`
		}
		_ = json.Unmarshal(res, &status)
		return "", fmt.Errorf(
			"xiaomi: cloud issued no P2P credentials for did=%s (ret=%s region=%q uid=%t sign=%t password=%t passcode_sent=%t)",
			did, status.Ret, status.Region, v.UID != "", v.Sign != "", v.Password != "", passcode != "",
		)
	}

	query.Set("uid", v.UID)

	if v.Sign != "" {
		query.Set("client_public", hex.EncodeToString(clientPublic))
		query.Set("client_private", hex.EncodeToString(clientPrivate))
		query.Set("device_public", v.PublicKey)
		query.Set("sign", v.Sign)
	} else {
		query.Set("password", v.Password)
	}

	url.RawQuery = query.Encode()
	return url.String(), nil
}

func getMissURL(url *url.URL) (string, error) {
	clientPublic, clientPrivate, err := crypto.GenerateKey()
	if err != nil {
		return "", err
	}

	query := url.Query()
	params := fmt.Sprintf(
		`{"app_pubkey":"%x","did":"%s","support_vendors":"TUTK_CS2_MTP"}`,
		clientPublic, query.Get("did"),
	)

	res, err := cloudUserRequest(url.User, "/v2/device/miss_get_vendor", params)
	if err != nil {
		if strings.Contains(err.Error(), "no available vendor support") {
			return getLegacyURL(url)
		}
		return "", err
	}

	var v struct {
		Vendor struct {
			ID     byte `json:"vendor"`
			Params struct {
				UID string `json:"p2p_id"`
			} `json:"vendor_params"`
		} `json:"vendor"`
		PublicKey string `json:"public_key"`
		Sign      string `json:"sign"`
	}
	if err = json.Unmarshal(res, &v); err != nil {
		return "", err
	}

	query.Set("client_public", hex.EncodeToString(clientPublic))
	query.Set("client_private", hex.EncodeToString(clientPrivate))
	query.Set("device_public", v.PublicKey)
	query.Set("sign", v.Sign)
	query.Set("vendor", getVendorName(v.Vendor.ID))

	if v.Vendor.ID == 1 {
		query.Set("uid", v.Vendor.Params.UID)
	}

	url.RawQuery = query.Encode()
	return url.String(), nil
}

func getVendorName(i byte) string {
	switch i {
	case 1:
		return "tutk"
	case 3:
		return "agora"
	case 4:
		return "cs2"
	case 6:
		return "mtp"
	}
	return fmt.Sprintf("%d", i)
}

// sleeps is true for cameras that run on a battery.
//
// It is not known which models need to be awakened.
// Probably all the doorbells and all the battery cameras.
func sleeps(model string) bool {
	return strings.Contains(model, ".cateye.") || strings.Contains(model, ".gateway.")
}

// wakeUpCamera asks the cloud to wake the camera, for the models that sleep, and
// sends the answer to the returned channel.
//
// Nobody waits for it. On an IMILAB EC2 gateway it takes about 6 seconds with a
// working camera and with a dead one alike, which used to delay every start,
// while the camera sends video 4 seconds after it is asked to. The call still
// leaves first, so a camera that does need it gets it no later than before.
func wakeUpCamera(u *url.URL) <-chan string {
	query := u.Query()
	did, mac, model := query.Get("did"), query.Get("mac"), query.Get("model")

	if !sleeps(model) || cloudDown.Load() {
		return nil
	}

	// The caller goes on to change the URL, so take what is needed from it now.
	user := u.User
	answer := make(chan string, 1)

	go func() {
		const params = `{"id":1,"method":"wakeup","params":{"video":"1"}}`

		started := time.Now()
		res, err := cloudUserRequest(user, "/home/rpc/"+did, params)

		text := fmt.Sprintf("answered %.160s", res)
		if err != nil {
			text = strings.TrimPrefix(err.Error(), "xiaomi: ")
		}
		logWakeUp(did, mac, time.Since(started), text)
		answer <- text
	}()

	return answer
}

// logWakeUp has a line of its own, because a camera can be up before the answer
// comes. The format is read by the Home Assistant integration.
func logWakeUp(did, mac string, took time.Duration, answer string) {
	log.Debug().Msgf(
		"xiaomi: wakeup did=%s mac=%s after=%.1fs answer=%q", did, mac, took.Seconds(), answer,
	)
}

func apiXiaomi(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case "GET":
		apiDeviceList(w, r)
	case "POST":
		apiAuth(w, r)
	}
}

func apiDeviceList(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()

	user := query.Get("id")
	if user == "" {
		cloudsMu.Lock()
		users := make([]string, 0, len(tokens))
		for s := range tokens {
			users = append(users, s)
		}
		cloudsMu.Unlock()

		api.ResponseJSON(w, users)
		return
	}

	err := func() error {
		region := query.Get("region")
		res, err := cloudRequest(user, region, "/v2/home/device_list_page", "{}")
		if err != nil {
			return err
		}
		var v struct {
			List []*Device `json:"list"`
		}

		log.Trace().Str("user", user).Msgf("[xiaomi] devices list: %s", res)

		if err = json.Unmarshal(res, &v); err != nil {
			return err
		}

		var items []*api.Source

		for _, device := range v.List {
			if !device.HasCamera() {
				continue
			}
			items = append(items, &api.Source{
				Name: device.Name,
				Info: fmt.Sprintf("ip: %s, mac: %s", device.IP, device.MAC),
				URL:  fmt.Sprintf("xiaomi://%s:%s@%s?did=%s&model=%s", user, region, device.IP, device.Did, device.Model),
			})
		}

		api.ResponseSources(w, items)
		return nil
	}()

	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

type Device struct {
	Did   string `json:"did"`
	Name  string `json:"name"`
	Model string `json:"model"`
	MAC   string `json:"mac"`
	IP    string `json:"localip"`
}

func (d *Device) HasCamera() bool {
	return strings.Contains(d.Model, ".camera.") ||
		strings.Contains(d.Model, ".cateye.") ||
		strings.Contains(d.Model, ".feeder.")
}

var auth *xiaomi.Cloud

func apiAuth(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	username := r.Form.Get("username")
	password := r.Form.Get("password")
	captcha := r.Form.Get("captcha")
	verify := r.Form.Get("verify")

	var err error

	switch {
	case username != "" || password != "":
		auth = xiaomi.NewCloud(AppXiaomiHome)
		err = auth.Login(username, password)
	case captcha != "":
		err = auth.LoginWithCaptcha(captcha)
	case verify != "":
		err = auth.LoginWithVerify(verify)
	default:
		http.Error(w, "wrong request", http.StatusBadRequest)
		return
	}

	if err == nil {
		userID, token := auth.UserToken()
		auth = nil

		cloudsMu.Lock()
		if tokens == nil {
			tokens = map[string]string{userID: token}
		} else {
			tokens[userID] = token
		}
		cloudsMu.Unlock()

		err = app.PatchConfig([]string{"xiaomi", userID}, token)
	}

	if err != nil {
		var login *xiaomi.LoginError
		if errors.As(err, &login) {
			w.Header().Set("Content-Type", api.MimeJSON)
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(err)
			return
		}

		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

const AppXiaomiHome = "xiaomiio"

func GetBaseURL(region string) string {
	switch region {
	case "de", "i2", "ru", "sg", "us":
		return "https://" + region + ".api.io.mi.com/app"
	}
	return "https://api.io.mi.com/app"
}
