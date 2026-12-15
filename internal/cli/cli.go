package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/rodneyosodo/clacks/internal/client"
	"github.com/rodneyosodo/clacks/internal/config"
	"github.com/rodneyosodo/clacks/internal/crypto"
	"github.com/rodneyosodo/clacks/internal/logging"
	"github.com/rodneyosodo/clacks/internal/paths"
	"github.com/rodneyosodo/clacks/internal/record"
	"github.com/rodneyosodo/clacks/internal/server"
	"github.com/rodneyosodo/clacks/internal/source"
	"github.com/rodneyosodo/clacks/internal/source/opencode"
	syncpkg "github.com/rodneyosodo/clacks/internal/sync"
	"github.com/spf13/cobra"
)

// insecureFlag is the global --insecure escape hatch for tunnels and
// self-signed servers (e.g. minimal containers without a CA bundle).
var insecureFlag bool

// logLevel is the global --log-level flag.
var logLevel string

// RootCmd builds the cobra root.
func RootCmd(bi BuildInfo) *cobra.Command {
	root := &cobra.Command{
		Use:           "clacks",
		Short:         "encrypted sync for AI coding sessions",
		SilenceUsage:  true,
		SilenceErrors: true,
		PersistentPreRun: func(cmd *cobra.Command, args []string) {
			if logLevel == "" {
				logLevel = logging.LevelFromEnv()
			}
			logging.InitCLI(logLevel)
		},
	}
	root.PersistentFlags().BoolVar(&insecureFlag, "insecure", false, "skip TLS certificate verification (tunnels/self-signed only, never on untrusted networks)")
	root.PersistentFlags().StringVar(&logLevel, "log-level", "", "log level: debug, info, warn, error (or $CLACKS_LOG_LEVEL)")
	root.AddCommand(registerCmd(), loginCmd(), logoutCmd(), passwdCmd(), keyCmd(), syncCmd(), statusCmd(), opencodeCmd(), daemonCmd(), serverCmd(), versionCmd(bi))

	return root
}

// fail reports err on stderr and exits non-zero. The error text is the whole
// message: wrapping it in a level/attribute envelope just adds noise.
func fail(err error) {
	slog.Error(err.Error())
	os.Exit(1)
}

func mustConfig() *config.Config {
	cfg, err := config.Load()
	if err != nil {
		fail(fmt.Errorf("config: %w", err))
	}
	// Escape hatch last-wins source: --insecure flag, then CLACKS_INSECURE
	// env, then insecure_skip_verify in config. Applies to this run only.
	if insecureFlag || insecureFromEnv() {
		if !cfg.InsecureSkipVerify {
			slog.Warn("skipping TLS certificate verification (insecure); only use on networks you trust")
		}
		cfg.InsecureSkipVerify = true
	} else if cfg.InsecureSkipVerify {
		slog.Warn("skipping TLS certificate verification (insecure_skip_verify); only use on networks you trust")
	}

	return cfg
}

func insecureFromEnv() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("CLACKS_INSECURE"))) {
	case "1", "true", "yes":
		return true
	}

	return false
}

// loadKey resolves the sync key from CLACKS_KEY (mnemonic) or the key file,
// generating and saving one on first run.
func loadKey() [32]byte {
	k, err := resolveKey()
	if err != nil {
		fail(err)
	}

	return k
}

// resolveKey is loadKey without the exit, so tests can exercise it.
//
// A key file that exists but does not parse is fatal, never overwritten:
// silently generating a fresh key in its place makes this machine encrypt
// records no other machine can decrypt (and vice versa), poisoning the
// account. Generation happens only when there is no key file at all —
// the first-run flow on the machine that originates the key — and is
// logged loudly, because running it on a machine that was supposed to
// receive an existing mnemonic produces exactly that poisoning.
func resolveKey() ([32]byte, error) {
	var zero [32]byte
	if m := os.Getenv("CLACKS_KEY"); m != "" {
		k, err := crypto.KeyFromMnemonic(strings.TrimSpace(m))
		if err != nil {
			return zero, fmt.Errorf("bad CLACKS_KEY: %w", err)
		}

		return k, nil
	}
	kp := paths.KeyPath()
	data, err := os.ReadFile(kp)
	switch {
	case err == nil:
		k, err := crypto.KeyFromMnemonic(strings.TrimSpace(string(data)))
		if err != nil {
			return zero, fmt.Errorf("bad key file %s: %w (refusing to overwrite it with a new key; fix it, or remove it if this machine should generate a fresh one)", kp, err)
		}

		return k, nil
	case errors.Is(err, os.ErrNotExist):
		// First run on this machine: fall through and generate.
	default:
		return zero, fmt.Errorf("read key file %s: %w", kp, err)
	}
	k, err := crypto.NewKey()
	if err != nil {
		return zero, fmt.Errorf("keygen: %w", err)
	}
	m, err := crypto.ToMnemonic(k)
	if err != nil {
		return zero, fmt.Errorf("mnemonic: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(kp), 0o755); err != nil {
		return zero, fmt.Errorf("clacks home: %w", err)
	}
	if err := os.WriteFile(kp, []byte(m+"\n"), 0o600); err != nil {
		return zero, fmt.Errorf("key save: %w", err)
	}
	slog.Warn("no key file found; generated a new sync key",
		slog.String("path", kp),
		slog.String("hint", "copy this machine's key to every other machine (`clacks key`) before they sync, or machines will generate different keys and be unable to decrypt each other's records"))

	return k, nil
}

func opencodeSource(cfg *config.Config) *opencode.Source {
	dbPath := cfg.Sources.Opencode.Path
	if dbPath == "" {
		dbPath = paths.OpencodeDBPath()
	}
	rules := make([][2]string, 0, len(cfg.PathMap))
	for _, r := range cfg.PathMap {
		rules = append(rules, [2]string{r.From, r.To})
	}

	return &opencode.Source{
		DBPath:           dbPath,
		Since:            cfg.Sources.Opencode.Since,
		PropagateDeletes: cfg.Sources.Opencode.PropagateDeletes,
		PathMap:          rules,
	}
}

func buildSession(cfg *config.Config, key [32]byte, store *record.Store) *syncpkg.Session {
	var sources []source.Source
	if cfg.Sources.Opencode.Enabled {
		src := opencodeSource(cfg)
		// Deliberately no src.Store: the sync layer flushes row versions
		// itself after Apply (it must exclude deferred rows), so wiring
		// the store here would pay the same transaction twice per batch.
		// Source.Store remains for standalone Apply callers.
		sources = append(sources, src)
	}

	return &syncpkg.Session{
		HostID: cfg.HostID, Key: key, Store: store,
		Client: client.New(cfg.SyncAddress, cfg.Token, cfg.InsecureSkipVerify), Sources: sources,
	}
}

// authCmd builds register/login, which differ only in the client call.
//
// Credentials may come from any of three sources, in precedence order:
// `--username`/`--password` flags, positional args (`clacks login U P`), or an
// interactive prompt when a value is still missing. The password prompt disables
// echo, so it never appears on the terminal.
func authCmd(use, short, done string, call func(context.Context, *client.Client, string, string) (string, error)) *cobra.Command {
	var username, password string
	cmd := &cobra.Command{
		Use:   use + " [username] [password]",
		Short: short,
		Args:  cobra.MaximumNArgs(2),
		Run: func(cmd *cobra.Command, args []string) {
			username, password, err := resolveCredentials(username, password, args, newPrompter(cmd.InOrStdin(), cmd.OutOrStdout()))
			if err != nil {
				fail(err)
			}
			cfg := mustConfig()
			c := client.New(cfg.SyncAddress, "", cfg.InsecureSkipVerify)
			tok, err := call(cmd.Context(), c, username, password)
			if err != nil {
				fail(fmt.Errorf("%s: %w", use, err))
			}
			cfg.Token = tok
			if err := config.Save(cfg); err != nil {
				fail(fmt.Errorf("save config: %w", err))
			}
			fmt.Fprintln(cmd.OutOrStdout(), done)
		},
	}
	cmd.Flags().StringVar(&username, "username", "", "username (or first positional arg)")
	cmd.Flags().StringVar(&password, "password", "", "password (or second positional arg)")

	return cmd
}

func registerCmd() *cobra.Command {
	return authCmd("register", "Register on the sync server", "registered",
		func(ctx context.Context, c *client.Client, u, p string) (string, error) {
			return c.Register(ctx, u, p)
		})
}

func loginCmd() *cobra.Command {
	return authCmd("login", "Log in to the sync server", "logged in",
		func(ctx context.Context, c *client.Client, u, p string) (string, error) {
			return c.Login(ctx, u, p)
		})
}

func logoutCmd() *cobra.Command {
	return &cobra.Command{Use: "logout", Short: "Revoke the token and clear it",
		Run: func(cmd *cobra.Command, args []string) {
			cfg := mustConfig()
			if cfg.Token != "" {
				// Best effort: even if the server is unreachable, clear the
				// local token so the credential is not reused.
				if err := client.New(cfg.SyncAddress, cfg.Token, cfg.InsecureSkipVerify).Logout(cmd.Context()); err != nil {
					slog.Warn("server logout failed, clearing local token anyway", slog.Any("error", err))
				}
			}
			cfg.Token = ""
			if err := config.Save(cfg); err != nil {
				fail(fmt.Errorf("save config: %w", err))
			}
			fmt.Fprintln(cmd.OutOrStdout(), "logged out")
		}}
}

// passwdCmd changes the password of the logged-in account. It mirrors login:
// the current and new passwords may be given as flags or prompted for, and the
// prompts disable echo. Changing the password revokes every other session.
func passwdCmd() *cobra.Command {
	var oldPassword, newPassword string
	cmd := &cobra.Command{Use: "passwd", Short: "Change your password (revokes other sessions)",
		Run: func(cmd *cobra.Command, args []string) {
			cfg := mustConfig()
			if cfg.Token == "" {
				fail(errors.New("not logged in"))
			}
			prompt := newPrompter(cmd.InOrStdin(), cmd.OutOrStdout())
			var err error
			if oldPassword == "" {
				oldPassword, err = prompt("Current password", true)
				if err != nil {
					fail(fmt.Errorf("read current password: %w", err))
				}
			}
			if newPassword == "" {
				newPassword, err = prompt("New password", true)
				if err != nil {
					fail(fmt.Errorf("read new password: %w", err))
				}
			}
			if oldPassword == "" || newPassword == "" {
				fail(errors.New("current and new password required"))
			}
			c := client.New(cfg.SyncAddress, cfg.Token, cfg.InsecureSkipVerify)
			if err := c.ChangePassword(cmd.Context(), oldPassword, newPassword); err != nil {
				fail(fmt.Errorf("passwd: %w", err))
			}
			fmt.Fprintln(cmd.OutOrStdout(), "password changed (other sessions logged out)")
		}}
	cmd.Flags().StringVar(&oldPassword, "old-password", "", "current password")
	cmd.Flags().StringVar(&newPassword, "new-password", "", "new password")

	return cmd
}

func keyCmd() *cobra.Command {
	return &cobra.Command{Use: "key", Short: "Print the sync mnemonic to copy to another machine",
		Run: func(cmd *cobra.Command, args []string) {
			m, err := crypto.ToMnemonic(loadKey())
			if err != nil {
				fail(err)
			}
			// The mnemonic is the product of this command: stdout on purpose.
			fmt.Fprintln(cmd.OutOrStdout(), m)
		}}
}

func parseSince(s string) int64 {
	if s == "" {
		return 0
	}
	for _, layout := range []string{time.RFC3339, "2006-01-02", time.RFC3339Nano} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UnixMilli()
		}
	}
	fail(errors.New("bad --since, want RFC3339 or YYYY-MM-DD"))

	return 0
}

func syncCmd() *cobra.Command {
	var force bool
	var since string
	cmd := &cobra.Command{Use: "sync", Short: "Push local changes and pull remote ones",
		Run: func(cmd *cobra.Command, args []string) {
			cfg := mustConfig()
			if cfg.Token == "" {
				fail(errors.New("not logged in: run clacks register/login"))
			}
			if since != "" {
				cfg.Sources.Opencode.Since = parseSince(since)
			}
			ctx := cmd.Context()
			key := loadKey()
			store, err := record.Open(ctx, paths.DBPath())
			if err != nil {
				fail(fmt.Errorf("store: %w", err))
			}
			defer func() { _ = store.Close() }()
			slog.Debug("syncing", slog.String("opencode_db", opencodeSource(cfg).DBPath), slog.Bool("force", force))
			sess := buildSession(cfg, key, store)
			sess.Force = force
			if err := sess.Sync(ctx); err != nil {
				fail(fmt.Errorf("sync: %w", err))
			}
			slog.Info("sync complete")
		}}
	cmd.Flags().BoolVar(&force, "force", false, "re-emit all local rows, ignoring sync cursors")
	cmd.Flags().StringVar(&since, "since", "", "limit first upload (RFC3339 or YYYY-MM-DD)")

	return cmd
}

func statusCmd() *cobra.Command {
	return &cobra.Command{Use: "status", Short: "Show local and remote status per host/tag",
		Run: func(cmd *cobra.Command, args []string) {
			cfg := mustConfig()
			ctx := cmd.Context()
			store, err := record.Open(ctx, paths.DBPath())
			if err != nil {
				fail(fmt.Errorf("store: %w", err))
			}
			defer func() { _ = store.Close() }()
			out := cmd.OutOrStdout()
			local, err := store.Status(ctx)
			if err != nil {
				fail(fmt.Errorf("local status: %w", err))
			}
			fmt.Fprintln(out, "local:")
			printStatus(out, local)
			if cfg.Token != "" {
				remote, err := client.New(cfg.SyncAddress, cfg.Token, cfg.InsecureSkipVerify).Status(ctx)
				if err != nil {
					fail(fmt.Errorf("remote status: %w", err))
				}
				fmt.Fprintln(out, "remote:")
				printStatus(out, remote)
			}
		}}
}

func printStatus(w io.Writer, st record.Status) {
	for _, s := range st.SortedSeries() {
		v, _ := st.MaxIdx(s.Host, s.Tag)
		fmt.Fprintf(w, "  %s %s %d\n", s.Host, s.Tag, v)
	}
}

func opencodeCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "opencode", Short: "opencode helpers"}
	cmd.AddCommand(&cobra.Command{Use: "sessions", Short: "List sessions and sync state",
		Run: func(cmd *cobra.Command, args []string) {
			cfg := mustConfig()
			ctx := cmd.Context()
			store, err := record.Open(ctx, paths.DBPath())
			if err != nil {
				fail(fmt.Errorf("store: %w", err))
			}
			defer func() { _ = store.Close() }()
			versions, err := store.RowVersions(ctx)
			if err != nil {
				fail(fmt.Errorf("row versions: %w", err))
			}
			infos, err := opencodeSource(cfg).ListSessions(ctx, versions)
			if err != nil {
				fail(fmt.Errorf("sessions: %w", err))
			}
			for _, in := range infos {
				mark := "pending"
				if in.Synced {
					mark = "synced"
				}
				fmt.Fprintf(cmd.OutOrStdout(), "%s %s [%s]\n", in.ID, in.Title, mark)
			}
		}})

	return cmd
}

func daemonCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "daemon", Short: "Sync every sync_frequency",
		Run: func(cmd *cobra.Command, args []string) {
			cfg := mustConfig()
			if cfg.Token == "" {
				fail(errors.New("not logged in"))
			}
			ctx := cmd.Context()
			key := loadKey()
			store, err := record.Open(ctx, paths.DBPath())
			if err != nil {
				fail(fmt.Errorf("store: %w", err))
			}
			defer func() { _ = store.Close() }()
			interval := cfg.SyncFrequencyDuration()
			slog.Info("daemon started", slog.Duration("interval", interval))
			// Build the session (and its HTTP client/connection pool) once.
			// Rebuilding per iteration discarded the pool every sync —
			// a fresh TLS handshake to the server each time — and, for
			// --insecure, cloned a new transport per iteration.
			sess := buildSession(cfg, key, store)
			for {
				start := time.Now()
				if err := sess.Sync(ctx); err != nil {
					slog.Error("sync failed", slog.Any("error", err))
				} else {
					slog.Info("sync complete", slog.Duration("took", time.Since(start)))
				}
				timer := time.NewTimer(interval)
				select {
				case <-ctx.Done():
					timer.Stop()

					return
				case <-timer.C:
				}
			}
		}}
	cmd.AddCommand(daemonInstallCmd(), daemonUninstallCmd())

	return cmd
}

func serverCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "server", Short: "Run the sync server"}
	start := &cobra.Command{Use: "start", Short: "Start the server",
		PersistentPreRun: func(cmd *cobra.Command, args []string) {
			logging.InitServer(logLevel)
		},
		Run: func(cmd *cobra.Command, args []string) {
			listen, _ := cmd.Flags().GetString("listen")
			dbPath, _ := cmd.Flags().GetString("db")
			if dbPath == "" {
				dbPath = paths.ClacksHome() + "/server.db"
			}
			st, err := server.Open(cmd.Context(), dbPath)
			if err != nil {
				fail(fmt.Errorf("server store: %w", err))
			}
			defer func() { _ = st.Close() }()
			slog.Info("server listening", slog.String("addr", listen), slog.String("db", dbPath))
			if err := listenAndServe(cmd.Context(), listen, server.New(st)); err != nil {
				fail(err)
			}
		}}
	start.Flags().String("listen", ":8080", "listen address")
	start.Flags().String("db", "", "server db path")
	cmd.AddCommand(start)

	reset := &cobra.Command{Use: "reset-password", Short: "Reset a user's password (revokes all their tokens)",
		Run: func(cmd *cobra.Command, args []string) {
			username, _ := cmd.Flags().GetString("username")
			password, _ := cmd.Flags().GetString("password")
			dbPath, _ := cmd.Flags().GetString("db")
			if dbPath == "" {
				dbPath = paths.ClacksHome() + "/server.db"
			}
			prompt := newPrompter(cmd.InOrStdin(), cmd.OutOrStdout())
			var err error
			if username == "" {
				username, err = prompt("Username", false)
				if err != nil {
					fail(fmt.Errorf("read username: %w", err))
				}
			}
			if password == "" {
				password, err = prompt("New password", true)
				if err != nil {
					fail(fmt.Errorf("read new password: %w", err))
				}
			}
			if username == "" || password == "" {
				fail(errors.New("username and password required"))
			}
			if len(password) < 8 {
				fail(errors.New("password too short (min 8 characters)"))
			}
			st, err := server.Open(cmd.Context(), dbPath)
			if err != nil {
				fail(fmt.Errorf("server store: %w", err))
			}
			defer func() { _ = st.Close() }()
			ok, err := st.ResetPassword(cmd.Context(), username, password)
			if err != nil {
				fail(fmt.Errorf("reset: %w", err))
			}
			if !ok {
				fail(fmt.Errorf("no such user %q", username))
			}
			slog.Info("password reset", slog.String("user", username))
			fmt.Fprintln(cmd.OutOrStdout(), "password reset; all tokens revoked")
		}}
	reset.Flags().String("username", "", "username")
	reset.Flags().String("password", "", "new password (prompted if omitted)")
	reset.Flags().String("db", "", "server db path")
	cmd.AddCommand(reset)

	return cmd
}
