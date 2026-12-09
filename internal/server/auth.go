package server

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
)

// ctxAuthKey carries the authenticated identity in a single context value
// (username for handlers/logging, token so logout can revoke it and
// password change can keep it).
type ctxAuthKey struct{}

type authInfo struct {
	user  string
	token string
}

func (s *Server) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tok := r.Header.Get("Authorization")
		tok = strings.TrimPrefix(tok, "Bearer ")
		tok = strings.TrimSpace(tok)
		if tok == "" {
			slog.Warn("auth rejected", slog.String("reason", "missing token"), slog.String("remote", r.RemoteAddr))
			writeErr(w, 401, "missing token")

			return
		}
		user, err := s.userByToken(r.Context(), tok)
		if err != nil {
			slog.Warn("auth rejected", slog.String("reason", "invalid token"), slog.String("remote", r.RemoteAddr))
			writeErr(w, 401, "invalid token")

			return
		}
		// The access-log recorder (when requestLog wrapped us) reads the
		// user back off the writer after the handler runs; no context
		// value is spent on it.
		if rec, ok := w.(*statusRecorder); ok {
			rec.user = user
		}
		ctx := context.WithValue(r.Context(), ctxAuthKey{}, authInfo{user: user, token: tok})
		next(w, r.WithContext(ctx))
	}
}
