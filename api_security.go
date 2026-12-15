package main

import (
	"errors"
	"net/http"

	"github.com/victornguen/KUI/internal/kafka"
)

func (a *api) registerSecurity(mux *http.ServeMux) {
	base := "/api/v1/clusters/{cluster}/security"
	mux.HandleFunc("GET "+base+"/acls", a.listACLs)
	mux.HandleFunc("POST "+base+"/acls", a.write(RoleAdmin, a.createACL))
	mux.HandleFunc("POST "+base+"/acls/delete", a.write(RoleAdmin, a.deleteACL))
	mux.HandleFunc("GET "+base+"/users", a.listSCRAMUsers)
	mux.HandleFunc("PUT "+base+"/users/{user}", a.write(RoleAdmin, a.setSCRAMPassword))
	mux.HandleFunc("DELETE "+base+"/users/{user}", a.write(RoleAdmin, a.deleteSCRAMUser))
	mux.HandleFunc("GET "+base+"/quotas", a.listQuotas)
	mux.HandleFunc("PUT "+base+"/quotas", a.write(RoleAdmin, a.setQuota))
}

// listACLs answers {enabled:false} when the brokers have no authorizer.
func (a *api) listACLs(w http.ResponseWriter, r *http.Request) {
	acls, err := a.clusters.ACLs(r.Context(), r.PathValue("cluster"))
	if errors.Is(err, kafka.ErrNoAuthorizer) {
		writeJSON(w, http.StatusOK, map[string]any{"enabled": false, "items": []kafka.ACL{}})
		return
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"enabled": true, "items": acls})
}

func (a *api) aclBody(w http.ResponseWriter, r *http.Request) (kafka.ACL, bool) {
	var acl kafka.ACL
	if err := decodeJSON(w, r, &acl); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return acl, false
	}
	return acl, true
}

func (a *api) createACL(w http.ResponseWriter, r *http.Request) {
	acl, ok := a.aclBody(w, r)
	if !ok {
		return
	}
	if err := a.clusters.CreateACL(r.Context(), r.PathValue("cluster"), acl); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

// deleteACL removes the exact ACL in the body; a POST because DELETE bodies
// are dropped by some proxies.
func (a *api) deleteACL(w http.ResponseWriter, r *http.Request) {
	acl, ok := a.aclBody(w, r)
	if !ok {
		return
	}
	if err := a.clusters.DeleteACL(r.Context(), r.PathValue("cluster"), acl); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *api) listSCRAMUsers(w http.ResponseWriter, r *http.Request) {
	users, err := a.clusters.SCRAMUsers(r.Context(), r.PathValue("cluster"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": users})
}

func (a *api) setSCRAMPassword(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Mechanism  string `json:"mechanism"`
		Password   string `json:"password"`
		Iterations int32  `json:"iterations"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	err := a.clusters.SetSCRAMPassword(r.Context(), r.PathValue("cluster"), r.PathValue("user"), body.Mechanism, body.Password, body.Iterations)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *api) deleteSCRAMUser(w http.ResponseWriter, r *http.Request) {
	if err := a.clusters.DeleteSCRAMUser(r.Context(), r.PathValue("cluster"), r.PathValue("user")); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *api) listQuotas(w http.ResponseWriter, r *http.Request) {
	quotas, err := a.clusters.Quotas(r.Context(), r.PathValue("cluster"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": quotas})
}

// setQuota takes {"entity": [{"type": "user", "name": "alice"}], "values":
// {"producer_byte_rate": 1048576, "consumer_byte_rate": null}}; null removes.
func (a *api) setQuota(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Entity []kafka.QuotaEntity `json:"entity"`
		Values map[string]*float64 `json:"values"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := a.clusters.SetQuota(r.Context(), r.PathValue("cluster"), body.Entity, body.Values); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
