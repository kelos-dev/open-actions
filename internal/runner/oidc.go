package runner

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	OIDCURLVar        = "OPEN_ACTIONS_OIDC_URL"
	OIDCTokenVar      = "OPEN_ACTIONS_OIDC_TOKEN"
	idTokenURL        = "ACTIONS_ID_TOKEN_REQUEST_URL"
	idTokenCredential = "ACTIONS_ID_TOKEN_REQUEST_TOKEN"
)

// The runner masks each token before returning it, including requests made
// directly by scripts that never call the toolkit's setSecret function.
func (e *Executor) startOIDC(environment []string) ([]string, func(), error) {
	if e.oidcToken == "" {
		return nil, nil, errors.New("missing OIDC request credentials")
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, nil, err
	}
	credential := rand.Text()
	e.masker.addSecret(credential)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /token", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
		if !strings.EqualFold(scheme, "Bearer") || subtle.ConstantTimeCompare([]byte(token), []byte(credential)) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil || len(query["audience"]) > 1 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		target := e.oidcURL
		if query.Has("audience") {
			target += "?audience=" + url.QueryEscape(query.Get("audience"))
		}
		request, err := http.NewRequestWithContext(r.Context(), http.MethodGet, target, nil)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		request.Header.Set("Authorization", "Bearer "+e.oidcToken)
		response, err := e.oidcClient.Do(request)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer response.Body.Close()
		if response.StatusCode == http.StatusBadRequest {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.Copy(w, io.LimitReader(response.Body, 4096))
			return
		}
		if response.StatusCode != http.StatusOK {
			w.WriteHeader(response.StatusCode)
			return
		}
		var result struct {
			Value string `json:"value"`
		}
		if json.NewDecoder(io.LimitReader(response.Body, 64<<10)).Decode(&result) != nil || result.Value == "" {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		e.masker.addSecret(result.Value)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(result)
	})
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 35 * time.Second, IdleTimeout: 30 * time.Second}
	go server.Serve(listener)
	environment = append(environment, idTokenURL+"=http://"+listener.Addr().String()+"/token?api-version=1", idTokenCredential+"="+credential)
	return environment, func() { _ = server.Close() }, nil
}
