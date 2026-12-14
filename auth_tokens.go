package main

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"golang.org/x/oauth2"
)

// With auth.oidc.keepTokens the user's OIDC tokens live in encrypted cookies
// (AES-GCM, key derived from the session secret), split in parts under the
// browsers' 4 KB cookie limit. Only KUI reads them: they are HttpOnly and the
// API never returns them; a produce request can put the access token into a
// header (fromLogin).
const (
	tokenCookie = "kui_token"
	tokenChunk  = 3800
	tokenChunks = 4
)

var errLoginTokenExpired = errors.New("your login token expired and could not be renewed: sign in to KUI again")

// keptTokens is the encrypted content of the token cookies; Email ties them to the session.
type keptTokens struct {
	Email string        `json:"email"`
	Token *oauth2.Token `json:"token"`
}

func (a *auth) tokenCipher() cipher.AEAD {
	mac := hmac.New(sha256.New, a.secret)
	mac.Write([]byte("kui token cookie"))
	block, err := aes.NewCipher(mac.Sum(nil))
	if err != nil {
		panic(err) // a 32-byte key never fails
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		panic(err)
	}
	return aead
}

func (a *auth) saveTokens(w http.ResponseWriter, r *http.Request, kept keptTokens) {
	plain, err := json.Marshal(kept)
	if err != nil {
		a.clearTokens(w, r)
		return
	}
	aead := a.tokenCipher()
	nonce := make([]byte, aead.NonceSize())
	_, _ = rand.Read(nonce)
	sealed := base64.RawURLEncoding.EncodeToString(aead.Seal(nonce, nonce, plain, []byte(tokenCookie)))
	if len(sealed) > tokenChunk*tokenChunks {
		a.logger.Warn("login tokens are too large to keep in cookies", "bytes", len(sealed))
		a.clearTokens(w, r)
		return
	}
	for index := range tokenChunks {
		name := fmt.Sprintf("%s_%d", tokenCookie, index)
		switch start := index * tokenChunk; {
		case start < len(sealed):
			a.setCookie(w, name, sealed[start:min(start+tokenChunk, len(sealed))], a.ttl)
		case hasCookie(r, name):
			a.setCookie(w, name, "", -time.Second)
		}
	}
}

func (a *auth) clearTokens(w http.ResponseWriter, r *http.Request) {
	for index := range tokenChunks {
		if name := fmt.Sprintf("%s_%d", tokenCookie, index); hasCookie(r, name) {
			a.setCookie(w, name, "", -time.Second)
		}
	}
}

func hasCookie(r *http.Request, name string) bool {
	_, err := r.Cookie(name)
	return err == nil
}

// loadTokens returns the kept tokens of the signed-in user.
func (a *auth) loadTokens(r *http.Request) (keptTokens, bool) {
	user, signedIn := a.session(r)
	if !a.config.KeepTokens || a.verifier == nil || !signedIn {
		return keptTokens{}, false
	}
	var sealed strings.Builder
	for index := range tokenChunks {
		cookie, err := r.Cookie(fmt.Sprintf("%s_%d", tokenCookie, index))
		if err != nil {
			break
		}
		sealed.WriteString(cookie.Value)
	}
	raw, err := base64.RawURLEncoding.DecodeString(sealed.String())
	aead := a.tokenCipher()
	if err != nil || len(raw) < aead.NonceSize() {
		return keptTokens{}, false
	}
	plain, err := aead.Open(nil, raw[:aead.NonceSize()], raw[aead.NonceSize():], []byte(tokenCookie))
	var kept keptTokens
	if err != nil || json.Unmarshal(plain, &kept) != nil || kept.Token == nil || kept.Email != user.Email {
		return keptTokens{}, false
	}
	return kept, true
}

// loginToken returns the user's access token, renewed with the refresh token
// when it has expired.
func (a *auth) loginToken(w http.ResponseWriter, r *http.Request) (string, error) {
	kept, ok := a.loadTokens(r)
	switch {
	case !ok:
		return "", errNoLoginToken
	case kept.Token.Valid():
		return kept.Token.AccessToken, nil
	case kept.Token.RefreshToken == "":
		return "", errLoginTokenExpired
	}
	ctx := context.WithValue(r.Context(), oauth2.HTTPClient, &http.Client{Timeout: 10 * time.Second})
	fresh, err := a.oauth.TokenSource(ctx, kept.Token).Token()
	if err != nil {
		a.logger.WarnContext(r.Context(), "renewing a login token failed", "user", kept.Email, "error", err)
		return "", errLoginTokenExpired
	}
	a.saveTokens(w, r, keptTokens{Email: kept.Email, Token: fresh})
	return fresh.AccessToken, nil
}
