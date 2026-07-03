package controller

import (
	"context"
	"fmt"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"go.uber.org/zap"

	"github.com/coredge/ha-controller/internal/config"
	"github.com/coredge/ha-controller/internal/k8s"
	"github.com/coredge/ha-controller/internal/ring"
)

// Controller is the top-level object wiring config, clients, and ring manager together.
// It reads ring state, dispatches to the correct role mode (primary/standby/spare),
// and re-dispatches whenever a mode exits (role change or recovery).
type Controller struct {
	cfg     *config.Config
	factory *k8s.ClientFactory
	ring    *ring.Manager
	pgRings map[string]*ring.Manager // one per managed postgres cluster
	log     *zap.Logger

	mu          sync.RWMutex
	currentRole string
	lastCheck   time.Time
}

// New creates a Controller. Call Run() or RunManualCommand() to start work.
func New(cfg *config.Config, factory *k8s.ClientFactory, log *zap.Logger) *Controller {
	rm := ring.NewManager(cfg.Namespace, factory, cfg.ReleaseName)
	pgRings := make(map[string]*ring.Manager)
	for _, pg := range cfg.GetManagedClusters() {
		pgRings[pg.Name] = ring.NewManager(cfg.Namespace, factory, pg.Name)
	}
	return &Controller{
		cfg:     cfg,
		factory: factory,
		ring:    rm,
		pgRings: pgRings,
		log:     log,
	}
}

// Run is the main control loop. It reads ring state on every iteration, dispatches to
// the appropriate role mode, and re-dispatches when the mode exits (e.g. after failover
// or an external role change). Blocks until ctx is cancelled.
func (c *Controller) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		state, err := c.ring.Read(ctx)
		if err != nil {
			c.log.Error("cannot read ring state — retrying in 15s", zap.Error(err))
			select {
			case <-ctx.Done():
				return
			case <-time.After(15 * time.Second):
			}
			continue
		}

		if info, ok := state.Clusters[c.cfg.MyClusterName]; ok {
			c.ring.SetLocalContext(info.Context)
			for _, pgRing := range c.pgRings {
				pgRing.SetLocalContext(info.Context)
			}
		}

		role := state.GetMyRole(c.cfg.MyClusterName)
		c.mu.Lock()
		c.currentRole = role
		c.lastCheck = time.Now()
		c.mu.Unlock()

		c.log.Info("dispatching role",
			zap.String("role", role),
			zap.String("cluster", c.cfg.MyClusterName),
			zap.String("primary", state.Primary),
			zap.String("standby", state.Standby),
		)

		switch role {
		case "primary":
			newPrimary(c.cfg, c.factory, c.ring, c.pgRings, state, c.log).run(ctx)
		case "standby":
			newStandby(c.cfg, c.factory, c.ring, c.pgRings, state, c.log).run(ctx)
		default:
			newSpare(c.cfg, c.log).run(ctx)
		}
	}
}

// RunManualCommand executes a one-shot administrative command.
// Supported commands: status | sync-state | force-failover | force-promote | rotate-annotations
func (c *Controller) RunManualCommand(ctx context.Context, cmd string) error {
	state, err := c.ring.Read(ctx)
	if err != nil {
		return fmt.Errorf("read ring state: %w", err)
	}
	if info, ok := state.Clusters[c.cfg.MyClusterName]; ok {
		c.ring.SetLocalContext(info.Context)
	}

	switch cmd {
	case "status":
		c.log.Info("=== HA RING STATUS ===",
			zap.String("primary", state.Primary),
			zap.String("standby", state.Standby),
			zap.String("spare", state.Spare),
			zap.String("my_cluster", c.cfg.MyClusterName),
			zap.String("my_role", state.GetMyRole(c.cfg.MyClusterName)),
			zap.Bool("failover_pending", c.ring.FailoverPending(ctx)),
		)
		for id, info := range state.Clusters {
			c.log.Info("cluster",
				zap.String("id", id),
				zap.String("context", info.Context),
				zap.String("node_ip", info.NodeIP),
				zap.String("node_name", info.NodeName),
			)
		}
		return nil

	case "sync-state":
		synced, err := c.ring.SyncFromPeers(ctx, c.cfg.MyClusterName)
		if err != nil {
			return fmt.Errorf("sync-state: %w", err)
		}
		c.log.Info("state synced from peers",
			zap.String("primary", synced.Primary),
			zap.String("standby", synced.Standby),
			zap.String("spare", synced.Spare),
		)
		return nil

	case "force-failover":
		role := state.GetMyRole(c.cfg.MyClusterName)
		if role != "standby" {
			return fmt.Errorf("force-failover requires standby role; current role is %q", role)
		}
		return newStandby(c.cfg, c.factory, c.ring, c.pgRings, state, c.log).runFailover(ctx, "manual")

	case "force-promote":
		myInfo, ok := state.Clusters[c.cfg.MyClusterName]
		if !ok {
			return fmt.Errorf("cluster %q not found in ring state", c.cfg.MyClusterName)
		}
		dynClient, err := c.factory.Dynamic(myInfo.Context)
		if err != nil {
			return fmt.Errorf("dynamic client: %w", err)
		}
		_, err = dynClient.Resource(pgGroupVersionResource()).Namespace(c.cfg.Namespace).Patch(
			ctx, c.cfg.PGClusterName, types.JSONPatchType,
			[]byte(`[{"op":"remove","path":"/spec/standby"}]`), metav1.PatchOptions{},
		)
		if err != nil {
			c.log.Warn("JSON patch failed, trying merge patch", zap.Error(err))
			_, err = dynClient.Resource(pgGroupVersionResource()).Namespace(c.cfg.Namespace).Patch(
				ctx, c.cfg.PGClusterName, types.MergePatchType,
				[]byte(`{"spec":{"standby":null}}`), metav1.PatchOptions{},
			)
			if err != nil {
				return fmt.Errorf("patch CRD for force-promote: %w", err)
			}
		}
		c.log.Info("force-promote: standby spec removed from PostgreSQL CRD")
		return nil

	case "rotate-annotations":
		sb := newStandby(c.cfg, c.factory, c.ring, c.pgRings, state, c.log)
		for id, info := range state.Clusters {
			if id == state.Primary {
				sb.flipAnnotation(ctx, info.Context, "true")
			} else {
				sb.flipAnnotation(ctx, info.Context, "false")
			}
		}
		c.log.Info("rotate-annotations: Cilium shared annotations updated")
		return nil

	default:
		return fmt.Errorf("unknown command %q — supported: status, sync-state, force-failover, force-promote, rotate-annotations", cmd)
	}
}

// Status implements health.StatusProvider.
func (c *Controller) Status() map[string]string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return map[string]string{
		"cluster":    c.cfg.MyClusterName,
		"role":       c.currentRole,
		"last_check": c.lastCheck.UTC().Format(time.RFC3339),
	}
}

// ── helpers shared across primary/standby ─────────────────────────────────────

// isAlreadyExists wraps k8serrors.IsAlreadyExists for use within this package.
func isAlreadyExists(err error) bool {
	return k8serrors.IsAlreadyExists(err)
}

// isNotFound wraps k8serrors.IsNotFound for use within this package.
func isNotFound(err error) bool {
	return k8serrors.IsNotFound(err)
}

// pgGroupVersionResource returns the GVR for the Zalando PostgreSQL CRD.
func pgGroupVersionResource() schema.GroupVersionResource {
	return schema.GroupVersionResource{
		Group:    "acid.zalan.do",
		Version:  "v1",
		Resource: "postgresqls",
	}
}
