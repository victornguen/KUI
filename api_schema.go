package main

import (
	"net/http"
	"strconv"

	"github.com/twmb/franz-go/pkg/sr"

	"github.com/victornguen/KUI/internal/schema"
)

func (a *api) registerSchemas(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/schemas", a.listSubjects)
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/schemas/{subject}", a.subject)
	mux.HandleFunc("POST /api/v1/clusters/{cluster}/schemas/{subject}", a.write(RoleAdmin, a.createSchema))
	mux.HandleFunc("PUT /api/v1/clusters/{cluster}/schemas/{subject}/compatibility", a.write(RoleAdmin, a.setCompatibility))
	mux.HandleFunc("DELETE /api/v1/clusters/{cluster}/schemas/{subject}", a.write(RoleAdmin, a.deleteSubject))
}

type subjectItem struct {
	Name          string               `json:"name"`
	Type          string               `json:"type,omitempty"`
	Version       int                  `json:"version,omitempty"`
	ID            int                  `json:"id,omitempty"`
	Versions      []int                `json:"versions,omitempty"`
	Schema        string               `json:"schema,omitempty"`
	References    []sr.SchemaReference `json:"references,omitempty"`
	Compatibility string               `json:"compatibility,omitempty"`
	Messages      []string             `json:"messages,omitempty"`
	Error         string               `json:"error,omitempty"`
}

func toSubjectItem(subject schema.Subject) subjectItem {
	return subjectItem{
		Name: subject.Name, Type: subject.Type, Version: subject.Version, ID: subject.ID, Versions: subject.Versions,
		Schema: subject.Schema, References: subject.References, Compatibility: subject.Compatibility, Messages: subject.Messages, Error: subject.Error,
	}
}

func (a *api) listSubjects(w http.ResponseWriter, r *http.Request) {
	registry, err := a.clusters.Registry(r.PathValue("cluster"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	subjects, err := registry.Subjects(r.Context())
	if err != nil {
		a.fail(w, r, err)
		return
	}
	items := make([]subjectItem, 0, len(subjects))
	for _, subject := range subjects {
		items = append(items, toSubjectItem(subject))
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

// subject answers ?version=N, or the latest version.
func (a *api) subject(w http.ResponseWriter, r *http.Request) {
	version := -1
	if raw := r.URL.Query().Get("version"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 {
			writeError(w, http.StatusBadRequest, "version: expected a positive integer")
			return
		}
		version = parsed
	}
	registry, err := a.clusters.Registry(r.PathValue("cluster"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	subject, err := registry.Subject(r.Context(), r.PathValue("subject"), version)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toSubjectItem(subject))
}

func (a *api) createSchema(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Type       string               `json:"type"`
		Schema     string               `json:"schema"`
		References []sr.SchemaReference `json:"references"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if body.Schema == "" {
		writeError(w, http.StatusBadRequest, "schema is required")
		return
	}
	registry, err := a.clusters.Registry(r.PathValue("cluster"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	created, err := registry.Create(r.Context(), r.PathValue("subject"), schema.NewSchema{Type: body.Type, Schema: body.Schema, References: body.References})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, toSubjectItem(created))
}

func (a *api) setCompatibility(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Compatibility string `json:"compatibility"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	registry, err := a.clusters.Registry(r.PathValue("cluster"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if err := registry.SetCompatibility(r.Context(), r.PathValue("subject"), body.Compatibility); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// deleteSubject soft-deletes the subject, or ?version=N only.
func (a *api) deleteSubject(w http.ResponseWriter, r *http.Request) {
	version := 0
	if raw := r.URL.Query().Get("version"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 {
			writeError(w, http.StatusBadRequest, "version: expected a positive integer")
			return
		}
		version = parsed
	}
	registry, err := a.clusters.Registry(r.PathValue("cluster"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if err := registry.Delete(r.Context(), r.PathValue("subject"), version); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
