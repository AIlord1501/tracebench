package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/AIlord1501/tracebench/internal/db"
)

// contextKey is an unexported string type preventing collisions with context keys
// set by other packages.
type contextKey string

const projectContextKey contextKey = "authenticated_project"

// statusRecorder wraps http.ResponseWriter to capture the HTTP status code for
// structured access logs. It defaults to 200 OK in case a handler writes a body
// without calling WriteHeader explicitly.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

// WriteHeader records code before delegating to the underlying ResponseWriter.
func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// projectFromContext retrieves the authenticated db.Project attached by requireAuth.
func projectFromContext(ctx context.Context) (db.Project, bool) {
	p, ok := ctx.Value(projectContextKey).(db.Project)
	return p, ok
}

// recoverMiddleware catches panics from downstream handlers, logs the panic value
// and stack trace as structured JSON, and responds with HTTP 500.
func (s *Server) recoverMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				s.logger.Error("http_panic",
					"method", r.Method,
					"path", r.URL.Path,
					"panic", rec,
					"stack", string(debug.Stack()),
				)
				writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "internal server error"})
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// loggingMiddleware emits one structured JSON log entry per HTTP request with
// method, path, response status code, and elapsed duration in milliseconds.
func (s *Server) loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		s.logger.Info("http_request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.status,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	})
}

// requireAuth enforces project API key authentication, returning 401 Unauthorized
// for missing or unknown keys and attaching the resolved db.Project to r.Context().
func (s *Server) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawKey := extractAPIKey(r)
		if rawKey == "" {
			writeJSON(w, http.StatusUnauthorized, errorResponse{Error: "missing api key"})
			return
		}

		hash := hashAPIKey(rawKey)
		project, err := s.store.GetProjectByAPIKeyHash(r.Context(), hash)
		if err != nil {
			if errors.Is(err, db.ErrNotFound) {
				writeJSON(w, http.StatusUnauthorized, errorResponse{Error: "invalid api key"})
				return
			}
			s.logger.Error("auth_lookup_failed", "error", err)
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "internal server error"})
			return
		}

		ctx := context.WithValue(r.Context(), projectContextKey, project)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// extractAPIKey reads the raw API token from Authorization: Bearer <token>
// (case-insensitive scheme), falling back to the X-API-Key header.
func extractAPIKey(r *http.Request) string {
	if auth := strings.TrimSpace(r.Header.Get("Authorization")); auth != "" {
		scheme, token, ok := strings.Cut(auth, " ")
		if ok && strings.EqualFold(scheme, "bearer") {
			return strings.TrimSpace(token)
		}
	}
	return strings.TrimSpace(r.Header.Get("X-API-Key"))
}

// hashAPIKey returns the lowercase hex-encoded SHA-256 digest of rawKey.
// Unsalted SHA-256 is appropriate for 256-bit CSPRNG API tokens and enables
// direct indexed lookup in PostgreSQL without fetching candidate rows.
func hashAPIKey(rawKey string) string {
	sum := sha256.Sum256([]byte(rawKey))
	return hex.EncodeToString(sum[:])
}
