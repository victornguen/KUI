// Command kui is a web UI for Kafka: browse and search topics, produce, and
// manage topics, consumer groups, schemas, connectors and ACLs.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/victornguen/KUI/internal/connect"
	"github.com/victornguen/KUI/internal/kafka"
	"github.com/victornguen/KUI/internal/ksql"
	"github.com/victornguen/KUI/internal/schema"
	"github.com/victornguen/KUI/internal/serde"
)

// Config is the YAML configuration. ${VAR} references are expanded from the
// environment, so secrets can stay out of the file.
type Config struct {
	Listen    string                `yaml:"listen"`
	StaticDir string                `yaml:"staticDir"`
	Clusters  []kafka.ClusterConfig `yaml:"clusters"`
	Auth      AuthConfig            `yaml:"auth"`
	Access    AccessConfig          `yaml:"access"`
	Masking   kafka.MaskingConfig   `yaml:"masking"`
	// Serdes apply to every cluster, after the cluster's own serdes.
	Serdes  []serde.Config `yaml:"serdes"`
	Metrics MetricsConfig  `yaml:"metrics"`
	Addons  []AddonConfig  `yaml:"addons"`
}

func loadConfig(path string) (Config, error) {
	config := Config{Listen: ":8080", StaticDir: "ui/dist"}
	if path != "" {
		raw, err := os.ReadFile(path) //nolint:gosec // G304: the operator chooses the config path.
		if err != nil {
			return config, err
		}
		var document yaml.Node
		if err := yaml.Unmarshal(raw, &document); err != nil {
			return config, fmt.Errorf("parse %s: %w", path, err)
		}
		expandEnv(&document)
		// Unknown keys are errors: a misspelt readOnly must not leave a cluster writable.
		expanded, err := yaml.Marshal(&document)
		if err != nil {
			return config, fmt.Errorf("parse %s: %w", path, err)
		}
		decoder := yaml.NewDecoder(bytes.NewReader(expanded))
		decoder.KnownFields(true)
		if err := decoder.Decode(&config); err != nil {
			return config, fmt.Errorf("parse %s: %w", path, err)
		}
	}
	// Quick start without a file: KUI_BROKERS=host:9092,host2:9092 defines one cluster.
	if brokers := os.Getenv("KUI_BROKERS"); brokers != "" {
		cluster := kafka.ClusterConfig{
			Name:    cmpOr(os.Getenv("KUI_CLUSTER_NAME"), "default"),
			Brokers: strings.Split(brokers, ","),
		}
		if url := os.Getenv("KUI_SCHEMA_REGISTRY_URL"); url != "" {
			cluster.SchemaRegistry = &schema.Config{URL: url}
		}
		if url := os.Getenv("KUI_CONNECT_URL"); url != "" {
			cluster.Connect = []connect.Config{{Name: "connect", URL: url}}
		}
		if url := os.Getenv("KUI_KSQLDB_URL"); url != "" {
			cluster.KsqlDB = &ksql.Config{URL: url, BypassMasking: os.Getenv("KUI_KSQLDB_BYPASS_MASKING") == "true"}
		}
		config.Clusters = append(config.Clusters, cluster)
	}
	base := "."
	if path != "" {
		base = filepath.Dir(path)
	}
	for index := range config.Clusters {
		config.Clusters[index].Serdes = append(config.Clusters[index].Serdes, config.Serdes...)
		for serdeIndex := range config.Clusters[index].Serdes {
			config.Clusters[index].Serdes[serdeIndex] = resolvePaths(config.Clusters[index].Serdes[serdeIndex], base)
		}
	}
	if config.Addons == nil {
		config.Addons = []AddonConfig{}
	}
	for index := range config.Addons {
		addon := &config.Addons[index]
		if addon.Dir != "" && !filepath.IsAbs(addon.Dir) {
			addon.Dir = filepath.Join(base, addon.Dir)
		}
		if addon.Clusters == nil {
			addon.Clusters = []string{}
		}
		if addon.Settings == nil {
			addon.Settings = map[string]any{}
		}
	}
	config.Listen = cmpOr(os.Getenv("KUI_LISTEN"), config.Listen)
	config.Metrics.PrometheusListen = cmpOr(os.Getenv("KUI_METRICS_LISTEN"), config.Metrics.PrometheusListen)
	if config.Metrics.Interval == 0 {
		config.Metrics.Interval = 30 * time.Second
	}
	if config.Metrics.History == 0 {
		config.Metrics.History = 120
	}
	if config.Metrics.Interval < 5*time.Second || config.Metrics.History < 2 || config.Metrics.History > 10_000 {
		return config, errors.New("metrics: interval must be at least 5s and history between 2 and 10000")
	}
	config.Access.DefaultRole = cmpOr(os.Getenv("KUI_DEFAULT_ROLE"), config.Access.DefaultRole)
	config.StaticDir = cmpOr(os.Getenv("KUI_STATIC_DIR"), config.StaticDir)
	if len(config.Clusters) == 0 {
		return config, errors.New("no clusters configured: set clusters in the config file or KUI_BROKERS")
	}
	return config, nil
}

// resolvePaths makes serde file paths relative to the config file's directory.
func resolvePaths(config serde.Config, base string) serde.Config {
	resolve := func(format *serde.Format) *serde.Format {
		if format == nil {
			return nil
		}
		copied := *format
		join := func(path string) string {
			if path == "" || filepath.IsAbs(path) {
				return path
			}
			return filepath.Join(base, path)
		}
		copied.DescriptorSet, copied.SchemaFile = join(copied.DescriptorSet), join(copied.SchemaFile)
		copied.ImportPaths = make([]string, len(format.ImportPaths))
		for index, path := range format.ImportPaths {
			copied.ImportPaths[index] = join(path)
		}
		if len(copied.ImportPaths) == 0 && len(copied.Files) > 0 {
			copied.ImportPaths = []string{base}
		}
		return &copied
	}
	config.Key, config.Value = resolve(config.Key), resolve(config.Value)
	return config
}

// expandEnv replaces ${VAR} in scalar values after parsing, so a secret with
// YAML-special characters cannot change the document structure.
func expandEnv(node *yaml.Node) {
	if node.Kind == yaml.ScalarNode {
		node.Value = os.ExpandEnv(node.Value)
	}
	for _, child := range node.Content {
		expandEnv(child)
	}
}

// maxTails bounds concurrent live tails across all users.
const maxTails = 32

func cmpOr(value, fallback string) string {
	if value != "" {
		return value
	}
	return fallback
}

func main() {
	configPath := flag.String("config", os.Getenv("KUI_CONFIG"), "path to the YAML config (env KUI_CONFIG)")
	flag.Parse()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)
	if limit := memoryLimit(os.Getenv("GOMEMLIMIT"), "/sys/fs/cgroup/memory.max"); limit > 0 {
		debug.SetMemoryLimit(limit)
		logger.Info("memory limit from the container", slog.Int64("bytes", limit))
	}
	if err := run(*configPath, logger); err != nil {
		logger.Error("kui stopped", slog.Any("error", err))
		os.Exit(1)
	}
}

// memoryLimit is 70% of the container's cgroup v2 memory limit, so the garbage
// collector works harder before the kernel kills the process. 0 when
// GOMEMLIMIT is set or there is no limit.
func memoryLimit(env, cgroupFile string) int64 {
	if env != "" {
		return 0
	}
	data, err := os.ReadFile(cgroupFile)
	if err != nil {
		return 0
	}
	limit, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if err != nil || limit <= 0 {
		return 0 // "max" means no limit
	}
	return limit / 10 * 7
}

func run(configPath string, logger *slog.Logger) error {
	config, err := loadConfig(configPath)
	if err != nil {
		return err
	}
	masker, err := kafka.NewMasker(config.Masking)
	if err != nil {
		return err
	}
	clusters, err := kafka.New(masker, config.Clusters...)
	if err != nil {
		return err
	}
	defer clusters.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	auth, err := newAuth(ctx, config.Auth)
	if err != nil {
		return fmt.Errorf("auth: %w", err)
	}
	auth.logger = logger
	if auth.access, err = newAccess(config.Access, clusters.Names(), auth.enabled()); err != nil {
		return err
	}
	if auth.access.plugin != nil && (auth.verifier == nil || !config.Auth.OIDC.KeepTokens) {
		return errors.New("access.plugin needs auth.oidc with keepTokens: true, to ask again with the user's renewed token")
	}

	if !config.Metrics.Disabled {
		clusters.StartSampling(ctx, config.Metrics.Interval, config.Metrics.History)
		if config.Metrics.PrometheusListen != "" {
			metricsServer := &http.Server{Addr: config.Metrics.PrometheusListen, Handler: prometheusMux(clusters), ReadHeaderTimeout: 10 * time.Second}
			go func() {
				if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
					logger.Error("prometheus endpoint stopped", slog.Any("error", err))
				}
			}()
			defer func() { _ = metricsServer.Close() }()
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	if err := checkAddons(config.Addons, clusters.Names()); err != nil {
		return err
	}
	(&api{clusters: clusters, auth: auth, logger: logger, tails: make(chan struct{}, maxTails), addons: config.Addons}).register(mux)
	registerAddons(mux, config.Addons)
	auth.register(mux)
	mux.Handle("/", spa(config.StaticDir))

	server := &http.Server{Addr: config.Listen, Handler: auth.middleware(mux), ReadHeaderTimeout: 10 * time.Second}
	errs := make(chan error, 1)
	go func() { errs <- server.ListenAndServe() }()
	logger.Info("kui started", slog.String("listen", config.Listen), slog.Any("clusters", clusters.Names()), slog.Bool("sso", auth.enabled()))

	select {
	case err := <-errs:
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	return server.Shutdown(shutdown)
}

// spa serves the built UI and falls back to index.html for client-side routes.
func spa(dir string) http.Handler {
	files := http.FileServer(http.Dir(dir))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := filepath.Join(dir, filepath.FromSlash(filepath.Clean("/"+r.URL.Path)))
		if info, err := os.Stat(path); err != nil || info.IsDir() {
			w.Header().Set("Cache-Control", "no-cache")
			http.ServeFile(w, r, filepath.Join(dir, "index.html"))
			return
		}
		if strings.HasPrefix(r.URL.Path, "/assets/") {
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		}
		files.ServeHTTP(w, r)
	})
}
