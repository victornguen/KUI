package main

import (
	"net/http"
	"strconv"

	"github.com/victornguen/KUI/internal/connect"
)

func (a *api) registerConnect(mux *http.ServeMux) {
	base := "/api/v1/clusters/{cluster}/connect"
	mux.HandleFunc("GET "+base, a.listConnectors)
	mux.HandleFunc("GET "+base+"/{connect}/plugins", a.connectPlugins)
	mux.HandleFunc("POST "+base+"/{connect}/connectors", a.write(RoleAdmin, a.createConnector))
	mux.HandleFunc("GET "+base+"/{connect}/connectors/{connector}", a.connector)
	mux.HandleFunc("PUT "+base+"/{connect}/connectors/{connector}/config", a.write(RoleAdmin, a.setConnectorConfig))
	mux.HandleFunc("POST "+base+"/{connect}/connectors/{connector}/{action}", a.write(RoleAdmin, a.connectorAction))
	mux.HandleFunc("POST "+base+"/{connect}/connectors/{connector}/tasks/{task}/restart", a.write(RoleAdmin, a.restartTask))
}

type connectItem struct {
	Name       string              `json:"name"`
	Connectors []connect.Connector `json:"connectors"`
	Error      string              `json:"error,omitempty"`
}

// listConnectors answers every Connect cluster with its connectors; one that
// is down carries an error instead of failing the whole answer.
func (a *api) listConnectors(w http.ResponseWriter, r *http.Request) {
	clients, err := a.clusters.Connects(r.PathValue("cluster"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	items := make([]connectItem, len(clients))
	for index, client := range clients {
		items[index] = connectItem{Name: client.Name(), Connectors: []connect.Connector{}}
		connectors, err := client.Connectors(r.Context())
		if err != nil {
			items[index].Error = err.Error()
			continue
		}
		items[index].Connectors = connectors
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (a *api) connectClient(w http.ResponseWriter, r *http.Request) (*connect.Client, bool) {
	client, err := a.clusters.Connect(r.PathValue("cluster"), r.PathValue("connect"))
	if err != nil {
		a.fail(w, r, err)
		return nil, false
	}
	return client, true
}

func (a *api) connectPlugins(w http.ResponseWriter, r *http.Request) {
	client, ok := a.connectClient(w, r)
	if !ok {
		return
	}
	plugins, err := client.Plugins(r.Context())
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": nonNil(plugins)})
}

func (a *api) connector(w http.ResponseWriter, r *http.Request) {
	client, ok := a.connectClient(w, r)
	if !ok {
		return
	}
	connector, err := client.Connector(r.Context(), r.PathValue("connector"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, connector)
}

func (a *api) createConnector(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name   string            `json:"name"`
		Config map[string]string `json:"config"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if body.Name == "" || body.Config["connector.class"] == "" {
		writeError(w, http.StatusBadRequest, "name and config[connector.class] are required")
		return
	}
	client, ok := a.connectClient(w, r)
	if !ok {
		return
	}
	if err := client.Create(r.Context(), body.Name, body.Config); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func (a *api) setConnectorConfig(w http.ResponseWriter, r *http.Request) {
	var config map[string]string
	if err := decodeJSON(w, r, &config); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	client, ok := a.connectClient(w, r)
	if !ok {
		return
	}
	if err := client.SetConfig(r.Context(), r.PathValue("connector"), config); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *api) connectorAction(w http.ResponseWriter, r *http.Request) {
	client, ok := a.connectClient(w, r)
	if !ok {
		return
	}
	if err := client.Action(r.Context(), r.PathValue("connector"), r.PathValue("action")); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *api) restartTask(w http.ResponseWriter, r *http.Request) {
	task, err := strconv.Atoi(r.PathValue("task"))
	if err != nil || task < 0 {
		writeError(w, http.StatusBadRequest, "task: expected a non-negative integer")
		return
	}
	client, ok := a.connectClient(w, r)
	if !ok {
		return
	}
	if err := client.RestartTask(r.Context(), r.PathValue("connector"), task); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
