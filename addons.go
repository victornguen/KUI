package main

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
)

// AddonConfig is a page the operator adds to KUI: static files (an index.html
// and its scripts) shown in the cluster menu. The page runs with the signed-in
// user's session and calls KUI's API like the UI does, so only install addons
// you trust.
type AddonConfig struct {
	// Name is the URL segment: the files are served at /addons/{name}/.
	Name  string `yaml:"name" json:"name"`
	Title string `yaml:"title" json:"title"`
	// Dir holds index.html; relative to the config file.
	Dir string `yaml:"dir" json:"-"`
	// Clusters lists where the addon shows; empty means every cluster.
	Clusters []string `yaml:"clusters" json:"clusters"`
	// Settings are passed to the addon as they are, by GET /api/v1/addons.
	Settings map[string]any `yaml:"settings" json:"settings"`
}

var addonName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

func checkAddons(addons []AddonConfig, clusters []string) error {
	seen := map[string]bool{}
	for _, addon := range addons {
		switch {
		case !addonName.MatchString(addon.Name):
			return fmt.Errorf("addon %q: name must be lowercase letters, digits and dashes", addon.Name)
		case seen[addon.Name]:
			return fmt.Errorf("addon %q is defined twice", addon.Name)
		case addon.Title == "":
			return fmt.Errorf("addon %q: title is required", addon.Name)
		}
		seen[addon.Name] = true
		if info, err := os.Stat(filepath.Join(addon.Dir, "index.html")); err != nil || info.IsDir() {
			return fmt.Errorf("addon %q: no index.html in %s", addon.Name, addon.Dir)
		}
		for _, cluster := range addon.Clusters {
			if !slices.Contains(clusters, cluster) {
				return fmt.Errorf("addon %q: unknown cluster %q", addon.Name, cluster)
			}
		}
	}
	return nil
}

// registerAddons serves each addon's files. KUI shows them in a same-origin
// frame, so these responses may be framed by KUI and by nothing else.
func registerAddons(mux *http.ServeMux, addons []AddonConfig) {
	for _, addon := range addons {
		prefix := "/addons/" + addon.Name
		files := http.StripPrefix(prefix, http.FileServerFS(os.DirFS(addon.Dir)))
		mux.Handle("GET "+prefix+"/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			headers := w.Header()
			headers.Set("X-Frame-Options", "SAMEORIGIN")
			headers.Set("Content-Security-Policy", csp("'self'"))
			headers.Set("Cache-Control", "no-cache")
			files.ServeHTTP(w, r)
		}))
	}
}

// listAddons lists the addons on clusters the user may see, with their settings.
func (a *api) listAddons(w http.ResponseWriter, r *http.Request) {
	items := []AddonConfig{}
	for _, addon := range a.addons {
		clusters := addon.Clusters
		if len(clusters) == 0 {
			clusters = a.clusters.Names()
		}
		visible := []string{}
		for _, cluster := range clusters {
			if a.role(r, cluster) > RoleNone {
				visible = append(visible, cluster)
			}
		}
		if len(visible) > 0 {
			addon.Clusters = visible
			items = append(items, addon)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

var errNoLoginToken = errors.New("KUI keeps no login token for you: it needs OIDC login with auth.oidc.keepTokens, and a fresh sign-in after it was turned on")
