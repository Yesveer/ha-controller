package controller

import (
	"context"
	"fmt"
	"net"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"go.uber.org/zap"

	"github.com/coredge/ha-controller/internal/config"
	"github.com/coredge/ha-controller/internal/k8s"
	"github.com/coredge/ha-controller/internal/ring"
)

// StandbyMode watches the primary cluster health every CHECK_INTERVAL seconds.
// Each postgres cluster is tracked independently — failover is triggered per-cluster.
type StandbyMode struct {
	cfg     *config.Config
	factory *k8s.ClientFactory
	ring    *ring.Manager
	pgRings map[string]*ring.Manager // one ring manager per postgres cluster
	state   *ring.State
	log     *zap.Logger
}

func newStandby(cfg *config.Config, factory *k8s.ClientFactory, rm *ring.Manager, pgRings map[string]*ring.Manager, state *ring.State, log *zap.Logger) *StandbyMode {
	return &StandbyMode{cfg: cfg, factory: factory, ring: rm, pgRings: pgRings, state: state, log: log}
}

// run blocks in the health-check loop until ctx is cancelled or failover completes.
// Each managed postgres cluster is tracked independently — failover triggers per-cluster
// when that cluster's NodePort has been unreachable for FAIL_THRESHOLD consecutive checks.
// Full cluster failover (ring rotation) triggers when the primary K8s node is unreachable.
func (s *StandbyMode) run(ctx context.Context) {
	primaryInfo, ok := s.state.Clusters[s.state.Primary]
	if !ok {
		s.log.Error("primary cluster not in ring state", zap.String("primary", s.state.Primary))
		return
	}

	s.log.Info("STANDBY — monitoring primary",
		zap.String("primary", s.state.Primary),
		zap.String("ip", primaryInfo.NodeIP),
		zap.Int("check_interval_s", s.cfg.CheckInterval),
		zap.Int("fail_threshold", s.cfg.FailThreshold),
		zap.Int("managed_pg_clusters", len(s.cfg.GetManagedClusters())),
	)

	if !s.waitForLocalPostgres(ctx) {
		return
	}
	s.log.Info("local postgres Ready — health monitoring started")

	pgFailCounts := make(map[string]int)
	promotedClusters := make(map[string]bool) // pg clusters already promoted on this node
	nodeFailCount := 0

	ticker := time.NewTicker(time.Duration(s.cfg.CheckInterval) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		// Re-read ring state — detect external role changes
		if current, err := s.ring.Read(ctx); err == nil {
			if current.GetMyRole(s.cfg.MyClusterName) != "standby" {
				s.log.Info("role changed externally, exiting standby loop",
					zap.String("new_role", current.GetMyRole(s.cfg.MyClusterName)))
				return
			}
			s.state = current
			primaryInfo = s.state.Clusters[s.state.Primary]
		}

		// ── Node-level check: K8s API unreachable → full cluster failover ────────
		if !portReachable(primaryInfo.NodeIP, "6443") {
			nodeFailCount++
			s.log.Warn("primary K8s node unreachable",
				zap.String("primary", s.state.Primary),
				zap.String("ip", primaryInfo.NodeIP),
				zap.Int("node_fail_count", nodeFailCount),
				zap.Int("threshold", s.cfg.FailThreshold),
			)
			if nodeFailCount >= s.cfg.FailThreshold {
				s.log.Info("=== FULL CLUSTER FAILOVER ===",
					zap.String("failed_cluster", s.state.Primary),
					zap.String("promoting", s.cfg.MyClusterName),
				)
				if err := s.runFailover(ctx, "cluster_down"); err != nil {
					s.log.Error("failover failed — will retry next cycle", zap.Error(err))
					nodeFailCount = 0
				}
				return
			}
		} else {
			nodeFailCount = 0
		}

		// ── Per-pg health check: each postgres cluster tracked independently ─────
		allHealthy := true
		for _, pg := range s.cfg.GetManagedClusters() {
			if promotedClusters[pg.Name] {
				continue
			}

			if portReachable(primaryInfo.NodeIP, pg.ReplNodePort) {
				if pgFailCounts[pg.Name] > 0 {
					s.log.Info("pg cluster recovered",
						zap.String("pg", pg.Name), zap.String("primary", s.state.Primary))
				}
				pgFailCounts[pg.Name] = 0
				continue
			}

			allHealthy = false
			pgFailCounts[pg.Name]++
			s.log.Warn("pg cluster NodePort unreachable",
				zap.String("pg", pg.Name),
				zap.String("ip", primaryInfo.NodeIP),
				zap.String("port", pg.ReplNodePort),
				zap.Int("fail_count", pgFailCounts[pg.Name]),
				zap.Int("threshold", s.cfg.FailThreshold),
			)

			if pgFailCounts[pg.Name] >= s.cfg.FailThreshold {
				s.log.Info("=== PER-CLUSTER FAILOVER ===",
					zap.String("pg", pg.Name),
					zap.String("promoting_on", s.cfg.MyClusterName),
				)
				if err := s.runFailoverForCluster(ctx, pg, "postgres_down"); err != nil {
					s.log.Error("per-cluster failover failed — will retry",
						zap.String("pg", pg.Name), zap.Error(err))
					pgFailCounts[pg.Name] = 0
				} else {
					promotedClusters[pg.Name] = true
				}
			}
		}

		if allHealthy && len(promotedClusters) == 0 {
			s.log.Info("all postgres healthy", zap.String("primary", s.state.Primary))
		}

		// ── If every pg cluster has been individually promoted → rotate ring ──────
		managed := s.cfg.GetManagedClusters()
		if len(promotedClusters) == len(managed) && len(managed) > 0 {
			s.log.Info("all pg clusters promoted — rotating global ring state")
			newState := s.state.Rotate()
			for _, e := range s.ring.WriteToAll(ctx, newState) {
				s.log.Warn("ring state sync failed", zap.Error(e))
			}
			// Write global failover-state so the new primary's createNewStandbys
			// deploys all standbys on the old primary cluster.
			oldPrimary := s.state.Primary
			if err := s.ring.EnsureFailoverState(ctx, s.cfg.MyClusterName, oldPrimary, "all_pg_clusters_promoted"); err != nil {
				s.log.Error("failed to write global failover-state after full ring rotation", zap.Error(err))
			}
			s.ring.DeleteStandbyCreatedState(ctx)
			return
		}
	}
}

// runFailoverForCluster promotes a single postgres cluster on this node by removing
// its standby spec. It records failover state both locally and on the old primary so
// the old primary's PrimaryMode can create a new streaming standby.
func (s *StandbyMode) runFailoverForCluster(ctx context.Context, pg config.ManagedPostgres, reason string) error {
	oldPrimary := s.state.Primary
	myInfo, ok := s.state.Clusters[s.cfg.MyClusterName]
	if !ok {
		return fmt.Errorf("cluster %q not found in ring state", s.cfg.MyClusterName)
	}

	// Snapshot numberOfInstances from old primary for ALL pg clusters BEFORE any changes.
	// Saved on the LOCAL cluster so createNewStandbyForSinglePG (running on this same node
	// after ring rotation) can read it back with GetInstances(ctx). Saving on the old
	// primary's context would be unreachable once it fails or the ring rotates.
	if oldPrimaryInfo, exists := s.state.Clusters[oldPrimary]; exists {
		for _, allPg := range s.cfg.GetManagedClusters() {
			if allPgRing, ok2 := s.pgRings[allPg.Name]; ok2 {
				count := s.getInstancesFromContext(ctx, oldPrimaryInfo.Context, allPg)
				if count > 0 {
					if snErr := allPgRing.UpsertInstanceCountOn(ctx, myInfo.Context, count); snErr != nil {
						s.log.Warn("could not snapshot instance count locally",
							zap.String("pg", allPg.Name), zap.Int64("count", count), zap.Error(snErr))
					} else {
						s.log.Info("snapshotted instance count on old primary",
							zap.String("pg", allPg.Name), zap.Int64("count", count))
					}
				}
			}
		}
	}

	s.log.Info("PER-CLUSTER FAILOVER STARTING",
		zap.String("pg", pg.Name),
		zap.String("old_primary", oldPrimary),
		zap.String("new_primary_for_pg", s.cfg.MyClusterName),
		zap.String("reason", reason),
	)

	pgGVR := pgGroupVersionResource()
	dynClient, err := s.factory.Dynamic(myInfo.Context)
	if err != nil {
		return fmt.Errorf("dynamic client: %w", err)
	}

	// Remove standby spec from this specific pg cluster CRD
	_, err = dynClient.Resource(pgGVR).Namespace(s.cfg.Namespace).Patch(
		ctx, pg.Name, types.JSONPatchType,
		[]byte(`[{"op":"remove","path":"/spec/standby"}]`), metav1.PatchOptions{},
	)
	if err != nil {
		s.log.Warn("JSON patch failed, trying merge patch",
			zap.String("pg", pg.Name), zap.Error(err))
		_, err = dynClient.Resource(pgGVR).Namespace(s.cfg.Namespace).Patch(
			ctx, pg.Name, types.MergePatchType,
			[]byte(`{"spec":{"standby":null}}`), metav1.PatchOptions{},
		)
		if err != nil {
			s.log.Warn("merge patch also failed — standby spec may already be absent",
				zap.String("pg", pg.Name), zap.Error(err))
		}
	}
	s.log.Info("standby spec removed", zap.String("pg", pg.Name))

	// Flip Cilium shared annotation for this cluster
	if client, cerr := s.factory.Typed(myInfo.Context); cerr == nil {
		patch := `{"metadata":{"annotations":{"service.cilium.io/global":"true","service.cilium.io/shared":"true"}}}`
		_, _ = client.CoreV1().Services(s.cfg.Namespace).Patch(
			ctx, pg.Name, types.MergePatchType, []byte(patch), metav1.PatchOptions{},
		)
	}

	// Record per-pg failover state on both local cluster and old primary.
	// The old primary's PrimaryMode reads this to know it should create a new standby.
	if pgRing, ok := s.pgRings[pg.Name]; ok {
		if err := pgRing.EnsureFailoverState(ctx, s.cfg.MyClusterName, oldPrimary, reason); err != nil {
			s.log.Error("failed to write per-pg failover-state locally",
				zap.String("pg", pg.Name), zap.Error(err))
		}
		pgRing.DeleteStandbyCreatedState(ctx)

		if oldPrimaryInfo, exists := s.state.Clusters[oldPrimary]; exists {
			if err := pgRing.EnsureFailoverStateOn(ctx, oldPrimaryInfo.Context,
				s.cfg.MyClusterName, oldPrimary, reason); err != nil {
				s.log.Warn("could not write failover-state to old primary (may be down)",
					zap.String("pg", pg.Name), zap.Error(err))
			}
		}
	}

	s.log.Info("PER-CLUSTER FAILOVER COMPLETE",
		zap.String("pg", pg.Name),
		zap.String("new_primary_for_pg", s.cfg.MyClusterName),
		zap.String("old_primary", oldPrimary),
	)
	return nil
}

// runFailover promotes ALL managed postgres clusters to primary.
func (s *StandbyMode) runFailover(ctx context.Context, reason string) error {
	oldPrimary := s.state.Primary
	myInfo, ok := s.state.Clusters[s.cfg.MyClusterName]
	if !ok {
		return fmt.Errorf("cluster %q not found in ring state", s.cfg.MyClusterName)
	}

	s.log.Info("FAILOVER STARTING",
		zap.String("old_primary", oldPrimary),
		zap.String("new_primary", s.cfg.MyClusterName),
		zap.String("reason", reason),
		zap.Int("pg_clusters", len(s.cfg.GetManagedClusters())),
	)

	pgGVR := schema.GroupVersionResource{Group: "acid.zalan.do", Version: "v1", Resource: "postgresqls"}
	dynClient, err := s.factory.Dynamic(myInfo.Context)
	if err != nil {
		return fmt.Errorf("dynamic client: %w", err)
	}

	// ── Step 1: Remove standby spec from ALL managed PostgreSQL CRDs ─────────
	for _, pg := range s.cfg.GetManagedClusters() {
		_, err = dynClient.Resource(pgGVR).Namespace(s.cfg.Namespace).Patch(
			ctx, pg.Name, types.JSONPatchType,
			[]byte(`[{"op":"remove","path":"/spec/standby"}]`), metav1.PatchOptions{},
		)
		if err != nil {
			s.log.Warn("JSON patch failed, trying merge patch",
				zap.String("pg", pg.Name), zap.Error(err))
			_, err = dynClient.Resource(pgGVR).Namespace(s.cfg.Namespace).Patch(
				ctx, pg.Name, types.MergePatchType,
				[]byte(`{"spec":{"standby":null}}`), metav1.PatchOptions{},
			)
			if err != nil {
				s.log.Warn("merge patch also failed — standby spec may already be absent",
					zap.String("pg", pg.Name), zap.Error(err))
			}
		}
		s.log.Info("standby spec removed from PostgreSQL CRD", zap.String("pg", pg.Name))
	}

	// ── Step 2: Wait for Patroni to promote the first cluster (proxy for all) ─
	if err := s.waitForPromotion(ctx, myInfo.Context); err != nil {
		s.log.Error("promotion wait timed out — continuing", zap.Error(err))
	} else {
		s.log.Info("PostgreSQL promoted to master")
	}

	// ── Step 3: Flip Cilium annotations for ALL managed clusters ─────────────
	s.flipAnnotationsForAll(ctx, myInfo.Context, "true")
	if oldInfo, ok := s.state.Clusters[oldPrimary]; ok {
		s.flipAnnotationsForAll(ctx, oldInfo.Context, "false")
	}

	// ── Step 4: Rotate ring state ─────────────────────────────────────────────
	newState := s.state.Rotate()
	for _, e := range s.ring.WriteToAll(ctx, newState) {
		s.log.Warn("ring state write failed (will sync on cluster recovery)", zap.Error(e))
	}
	s.log.Info("ring rotated",
		zap.String("primary", newState.Primary),
		zap.String("standby", newState.Standby),
		zap.String("spare", newState.Spare),
	)

	// ── Step 5: Record failover state ────────────────────────────────────────
	if err := s.ring.EnsureFailoverState(ctx, s.cfg.MyClusterName, oldPrimary, reason); err != nil {
		s.log.Error("failed to write failover-state ConfigMap", zap.Error(err))
	}
	s.ring.DeleteStandbyCreatedState(ctx)

	// Clean up any per-pg failover state from partial failovers
	for _, pg := range s.cfg.GetManagedClusters() {
		if pgRing, ok := s.pgRings[pg.Name]; ok {
			pgRing.DeleteStandbyCreatedState(ctx)
		}
	}

	s.log.Info("=== FAILOVER COMPLETE ===",
		zap.String("new_primary", s.cfg.MyClusterName),
		zap.String("old_primary", oldPrimary),
		zap.String("reason", reason),
	)
	return nil
}

// ── helpers ───────────────────────────────────────────────────────────────────

// waitForLocalPostgres waits for the first managed cluster's pod to be ready.
func (s *StandbyMode) waitForLocalPostgres(ctx context.Context) bool {
	clusters := s.cfg.GetManagedClusters()
	if len(clusters) == 0 {
		return true
	}
	myCtx := s.state.Clusters[s.cfg.MyClusterName].Context
	podName := clusters[0].Name + "-0"

	for i := 0; i < 10; i++ {
		select {
		case <-ctx.Done():
			return false
		default:
		}
		client, err := s.factory.Typed(myCtx)
		if err != nil {
			s.log.Warn("cannot build k8s client for local postgres check", zap.Error(err))
			time.Sleep(30 * time.Second)
			continue
		}
		pod, err := client.CoreV1().Pods(s.cfg.Namespace).Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			s.log.Info("waiting for local postgres pod to appear",
				zap.String("pod", podName), zap.Int("attempt", i+1))
			time.Sleep(30 * time.Second)
			continue
		}
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.Ready {
				return true
			}
			if cs.State.Terminated != nil {
				s.log.Warn("local postgres container terminated — proceeding to monitor primary",
					zap.String("pod", podName),
					zap.String("reason", cs.State.Terminated.Reason),
				)
				return true
			}
		}
		phase := pod.Status.Phase
		if phase == corev1.PodUnknown || phase == corev1.PodFailed || phase == corev1.PodSucceeded {
			s.log.Warn("local postgres pod in non-running phase — proceeding",
				zap.String("pod", podName), zap.String("phase", string(phase)))
			return true
		}
		s.log.Info("waiting for local postgres Ready",
			zap.String("pod", podName), zap.Int("attempt", i+1), zap.String("phase", string(phase)))
		time.Sleep(30 * time.Second)
	}
	s.log.Warn("local postgres not Ready after 5 minutes — proceeding anyway",
		zap.String("pod", podName))
	return true
}

// waitForPromotion waits for any managed cluster's pod to get spilo-role=master.
func (s *StandbyMode) waitForPromotion(ctx context.Context, kubeContext string) error {
	client, err := s.factory.Typed(kubeContext)
	if err != nil {
		return err
	}
	clusters := s.cfg.GetManagedClusters()
	if len(clusters) == 0 {
		return nil
	}
	// Use the first cluster as the promotion signal — all clusters promote together.
	pgName := clusters[0].Name
	deadline := time.Now().Add(120 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
		pods, err := client.CoreV1().Pods(s.cfg.Namespace).List(ctx, metav1.ListOptions{
			LabelSelector: fmt.Sprintf("spilo-role=master,cluster-name=%s", pgName),
		})
		if err != nil {
			continue
		}
		for i := range pods.Items {
			for _, cs := range pods.Items[i].Status.ContainerStatuses {
				if cs.Ready {
					return nil
				}
			}
		}
	}
	return fmt.Errorf("no Ready master pod found after 120s")
}

// flipAnnotationsForAll flips the Cilium shared annotation for ALL managed clusters.
func (s *StandbyMode) flipAnnotationsForAll(ctx context.Context, kubeContext, shared string) {
	client, err := s.factory.Typed(kubeContext)
	if err != nil {
		s.log.Warn("cannot get client for annotation flip",
			zap.String("ctx", kubeContext), zap.Error(err))
		return
	}
	patch := fmt.Sprintf(`{"metadata":{"annotations":{"service.cilium.io/shared":%q}}}`, shared)
	for _, pg := range s.cfg.GetManagedClusters() {
		_, err = client.CoreV1().Services(s.cfg.Namespace).Patch(
			ctx, pg.Name, types.MergePatchType, []byte(patch), metav1.PatchOptions{},
		)
		if err != nil {
			s.log.Warn("annotation flip failed",
				zap.String("pg", pg.Name), zap.String("ctx", kubeContext), zap.Error(err))
		} else {
			s.log.Info("Cilium annotation set",
				zap.String("pg", pg.Name), zap.String("ctx", kubeContext), zap.String("shared", shared))
		}
	}
}

// flipAnnotation kept for backward compatibility (used by force-failover manual command).
func (s *StandbyMode) flipAnnotation(ctx context.Context, kubeContext, shared string) {
	s.flipAnnotationsForAll(ctx, kubeContext, shared)
}

// getInstancesFromContext reads numberOfInstances from a PostgreSQL CRD on a remote cluster.
func (s *StandbyMode) getInstancesFromContext(ctx context.Context, kubeCtx string, pg config.ManagedPostgres) int64 {
	dynClient, err := s.factory.Dynamic(kubeCtx)
	if err != nil {
		return 0
	}
	crd, err := dynClient.Resource(pgGroupVersionResource()).Namespace(s.cfg.Namespace).Get(ctx, pg.Name, metav1.GetOptions{})
	if err != nil {
		return 0
	}
	spec, ok := crd.Object["spec"].(map[string]interface{})
	if !ok {
		return 0
	}
	switch v := spec["numberOfInstances"].(type) {
	case int64:
		return v
	case float64:
		return int64(v)
	case int:
		return int64(v)
	}
	return 0
}

// portReachable attempts a TCP connection to host:port with a 5s timeout.
func portReachable(host, port string) bool {
	conn, err := net.DialTimeout("tcp", net.JoinHostPort(host, port), 5*time.Second)
	if err != nil {
		return false
	}
	conn.Close()
	return true
}
