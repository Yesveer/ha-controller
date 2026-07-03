package config

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
)

// ManagedPostgres describes one PostgreSQL cluster managed by this ha-controller instance.
// Multiple entries allow one controller to manage several postgres clusters in the same
// namespace — each with its own NodePort, helm release, and PVC sizing.
type ManagedPostgres struct {
	Name             string `json:"name"`         // PostgreSQL CRD name = StatefulSet name
	HelmRelease      string `json:"helmRelease"`  // helm release name (usually same as Name)
	ReplNodePort     string `json:"replNodePort"` // NodePort for streaming replication (unique per cluster)
	InitialPVCSizeGi int    `json:"initialPVCSizeGi"`
	PVCGrowthGi      int    `json:"pvcGrowthGi"`
}

type Config struct {
	MyClusterName string
	ReleaseName   string // CONTROLLER_RELEASE_NAME — helm release name, scopes ring-state CM

	Namespace         string
	KubeconfigPath    string
	ChartPath         string
	StandbyValuesFile string

	CheckInterval int
	FailThreshold int

	// Multi-cluster postgres management: populated from MANAGED_CLUSTERS JSON env var.
	// Each entry is one PostgreSQL cluster to manage (standby + failover).
	ManagedClusters []ManagedPostgres

	// Legacy single-cluster env vars — used when MANAGED_CLUSTERS is empty.
	PGClusterName    string
	HelmRelease      string
	ReplNodePort     string
	InitialPVCSizeGi int
	PVCGrowthGi      int

	ControllerImage string
	HAChartPath     string
	ManualCmd       string
}

// GetManagedClusters returns the list of postgres clusters to manage.
// If MANAGED_CLUSTERS was set, returns that list.
// Otherwise falls back to the legacy single-cluster config for backward compatibility.
func (c *Config) GetManagedClusters() []ManagedPostgres {
	if len(c.ManagedClusters) > 0 {
		return c.ManagedClusters
	}
	if c.PGClusterName != "" {
		return []ManagedPostgres{{
			Name:             c.PGClusterName,
			HelmRelease:      c.HelmRelease,
			ReplNodePort:     c.ReplNodePort,
			InitialPVCSizeGi: c.InitialPVCSizeGi,
			PVCGrowthGi:      c.PVCGrowthGi,
		}}
	}
	return nil
}

func Load() (*Config, error) {
	cfg := &Config{
		MyClusterName:     env("MY_CLUSTER_NAME", ""),
		ReleaseName:       env("CONTROLLER_RELEASE_NAME", "ha-controller"),
		Namespace:         env("NAMESPACE", "keycloak"),
		PGClusterName:     env("PG_CLUSTER_NAME", ""),
		HelmRelease:       env("HELM_RELEASE", ""),
		ReplNodePort:      env("REPL_NODEPORT", "32432"),
		KubeconfigPath:    env("KUBECONFIG", "/kubeconfig/config"),
		ChartPath:         env("CHART_PATH", "/app/charts/postgres"),
		StandbyValuesFile: env("STANDBY_VALUES_FILE", "/app/charts/values-standby.yaml"),
		ControllerImage:   env("CONTROLLER_IMAGE", "kaa1bhairav/ha-controller:latest"),
		HAChartPath:       env("HA_CHART_PATH", "/app/charts/ha-controller"),
		ManualCmd:         env("MANUAL_CMD", ""),
	}

	if cfg.MyClusterName == "" {
		return nil, fmt.Errorf("MY_CLUSTER_NAME env var is required")
	}

	var err error
	cfg.CheckInterval, err = strconv.Atoi(env("CHECK_INTERVAL", "30"))
	if err != nil {
		return nil, fmt.Errorf("CHECK_INTERVAL must be integer: %w", err)
	}
	cfg.FailThreshold, err = strconv.Atoi(env("FAIL_THRESHOLD", "3"))
	if err != nil {
		return nil, fmt.Errorf("FAIL_THRESHOLD must be integer: %w", err)
	}
	cfg.InitialPVCSizeGi, err = strconv.Atoi(env("INITIAL_PVC_SIZE_GI", "5"))
	if err != nil {
		return nil, fmt.Errorf("INITIAL_PVC_SIZE_GI must be integer: %w", err)
	}
	cfg.PVCGrowthGi, err = strconv.Atoi(env("PVC_GROWTH_GI", "1"))
	if err != nil {
		return nil, fmt.Errorf("PVC_GROWTH_GI must be integer: %w", err)
	}

	// Parse multi-cluster config from JSON env var
	if raw := env("MANAGED_CLUSTERS", ""); raw != "" {
		if err := json.Unmarshal([]byte(raw), &cfg.ManagedClusters); err != nil {
			return nil, fmt.Errorf("MANAGED_CLUSTERS JSON parse error: %w", err)
		}
		// Fill zero-value fields from global defaults
		for i := range cfg.ManagedClusters {
			if cfg.ManagedClusters[i].ReplNodePort == "" {
				cfg.ManagedClusters[i].ReplNodePort = cfg.ReplNodePort
			}
			if cfg.ManagedClusters[i].InitialPVCSizeGi == 0 {
				cfg.ManagedClusters[i].InitialPVCSizeGi = cfg.InitialPVCSizeGi
			}
			if cfg.ManagedClusters[i].PVCGrowthGi == 0 {
				cfg.ManagedClusters[i].PVCGrowthGi = cfg.PVCGrowthGi
			}
			if cfg.ManagedClusters[i].HelmRelease == "" {
				cfg.ManagedClusters[i].HelmRelease = cfg.ManagedClusters[i].Name
			}
		}
	}

	if len(cfg.GetManagedClusters()) == 0 {
		return nil, fmt.Errorf("at least one postgres cluster must be configured via MANAGED_CLUSTERS or PG_CLUSTER_NAME")
	}

	return cfg, nil
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
