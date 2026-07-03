package controller

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"go.uber.org/zap"

	"github.com/coredge/ha-controller/internal/config"
	"github.com/coredge/ha-controller/internal/k8s"
	"github.com/coredge/ha-controller/internal/ring"
)

// PrimaryMode monitors replication health and, after a failover, automatically
// deploys new postgres standbys on the spare cluster for every managed cluster.
type PrimaryMode struct {
	cfg     *config.Config
	factory *k8s.ClientFactory
	ring    *ring.Manager
	pgRings map[string]*ring.Manager // one ring manager per postgres cluster
	state   *ring.State
	log     *zap.Logger
}

func newPrimary(cfg *config.Config, factory *k8s.ClientFactory, rm *ring.Manager, pgRings map[string]*ring.Manager, state *ring.State, log *zap.Logger) *PrimaryMode {
	return &PrimaryMode{cfg: cfg, factory: factory, ring: rm, pgRings: pgRings, state: state, log: log}
}

func (p *PrimaryMode) run(ctx context.Context) {
	p.log.Info("PRIMARY mode", zap.String("cluster", p.cfg.MyClusterName))

	if stale, err := p.isStateStale(ctx); err != nil {
		p.log.Warn("could not verify Patroni role on startup — proceeding as primary", zap.Error(err))
	} else if stale {
		p.log.Warn("ring state says PRIMARY but no master pod found — attempting peer sync")
		if synced, err := p.ring.SyncFromPeers(ctx, p.cfg.MyClusterName); err != nil {
			p.log.Warn("peer sync failed — proceeding as primary", zap.Error(err))
		} else if synced.GetMyRole(p.cfg.MyClusterName) != "primary" {
			p.log.Info("peer sync says our role changed — exiting to re-dispatch",
				zap.String("primary", synced.Primary),
				zap.String("our_role", synced.GetMyRole(p.cfg.MyClusterName)),
			)
			p.state = synced
			return
		} else {
			p.log.Info("peer sync confirms we are primary", zap.String("primary", synced.Primary))
			p.state = synced
		}
	}

	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		if current, err := p.ring.Read(ctx); err == nil {
			if current.GetMyRole(p.cfg.MyClusterName) != "primary" {
				p.log.Info("role changed, exiting primary loop",
					zap.String("new_role", current.GetMyRole(p.cfg.MyClusterName)))
				return
			}
			p.state = current
		}

		if p.ring.FailoverPending(ctx) {
			p.log.Info("failover detected — deploying new standbys on spare cluster")
			if err := p.createNewStandbys(ctx); err != nil {
				p.log.Error("standby creation failed — will retry in 60s", zap.Error(err))
			}
			continue
		}

		// Per-pg failover check: individual postgres cluster failed over independently.
		// This happens when only one postgres cluster failed (not the whole K8s node).
		for _, pg := range p.cfg.GetManagedClusters() {
			pgRing, ok := p.pgRings[pg.Name]
			if !ok {
				continue
			}
			if pgRing.FailoverPending(ctx) {
				p.log.Info("per-cluster failover detected — creating standby for pg",
					zap.String("pg", pg.Name))
				if err := p.createNewStandbyForSinglePG(ctx, pg); err != nil {
					p.log.Error("single-pg standby creation failed",
						zap.String("pg", pg.Name), zap.Error(err))
				}
			}
		}

		p.checkReplication(ctx)
	}
}

// createNewStandbys orchestrates deploying all managed postgres clusters as streaming
// standbys on the spare/target cluster. Runs each cluster sequentially.
func (p *PrimaryMode) createNewStandbys(ctx context.Context) error {
	newStandby, standbyInfo, err := p.selectStandbyTarget(ctx)
	if err != nil {
		p.log.Info("no standby/spare cluster — skipping standby creation")
		_ = p.ring.EnsureStandbyCreatedState(ctx, p.cfg.MyClusterName, "")
		return nil
	}
	myInfo := p.state.Clusters[p.cfg.MyClusterName]

	p.log.Info("============================",
		zap.String("event", "STANDBY CREATION STARTING"),
		zap.String("primary", p.cfg.MyClusterName),
		zap.String("new_standby", newStandby),
		zap.String("standby_ip", standbyInfo.NodeIP),
		zap.Int("pg_clusters", len(p.cfg.GetManagedClusters())),
	)

	// Wait for target K8s API once (shared across all postgres clusters)
	if !p.waitForNodeKubeAPI(ctx, standbyInfo.NodeIP) {
		return fmt.Errorf("target K8s API at %s:6443 never became reachable", standbyInfo.NodeIP)
	}
	p.log.Info("target K8s API reachable", zap.String("cluster", newStandby))

	// Deploy standby for each managed postgres cluster
	var lastErr error
	for _, pg := range p.cfg.GetManagedClusters() {
		p.log.Info("--- deploying standby for postgres cluster",
			zap.String("pg_cluster", pg.Name),
			zap.String("target", newStandby),
		)
		if err := p.createStandbyForPGCluster(ctx, pg, myInfo, standbyInfo, 0); err != nil {
			p.log.Error("standby creation failed for postgres cluster",
				zap.String("pg_cluster", pg.Name),
				zap.Error(err),
			)
			lastErr = err
			// Continue with other clusters
		} else {
			p.log.Info("standby ready for postgres cluster", zap.String("pg_cluster", pg.Name))
		}
	}

	// Update ring state (promote spare→standby in 2-cluster layout)
	if p.state.Standby == "" && p.state.Spare == newStandby {
		p.state = &ring.State{
			Primary:  p.state.Primary,
			Standby:  newStandby,
			Spare:    "",
			Clusters: p.state.Clusters,
		}
		p.log.Info("2-cluster: spare promoted to standby in ring state", zap.String("standby", newStandby))
	}
	if errs := p.ring.WriteToAll(ctx, p.state); errs != nil {
		for _, e := range errs {
			p.log.Warn("ring state sync failed", zap.Error(e))
		}
	}

	// Auto-deploy ha-controller on new standby if not already running
	if !p.hasHAController(ctx, standbyInfo.Context) {
		p.log.Info("ha-controller not found on new standby — auto-deploying",
			zap.String("cluster", newStandby))
		if err := p.deployHAController(ctx, standbyInfo.Context, newStandby); err != nil {
			p.log.Warn("ha-controller auto-deploy failed (non-critical)", zap.Error(err))
		}
	}

	// Only mark standby-created when ALL clusters succeeded — if any failed, the next
	// 60s tick will re-enter createNewStandbys and retry the failed ones.
	if lastErr == nil {
		if err := p.ring.EnsureStandbyCreatedState(ctx, p.cfg.MyClusterName, newStandby); err != nil {
			p.log.Error("failed to write standby-created-state", zap.Error(err))
		}
		// Clear per-cluster failover states — global standby creation covered all pg clusters,
		// so the per-pg FailoverPending check in the next tick must not re-trigger them.
		for _, pg := range p.cfg.GetManagedClusters() {
			if pgRing, ok := p.pgRings[pg.Name]; ok {
				_ = pgRing.EnsureStandbyCreatedState(ctx, p.cfg.MyClusterName, newStandby)
			}
		}
		p.log.Info("============================",
			zap.String("event", "STANDBY CREATION COMPLETE"),
			zap.String("standby", newStandby),
			zap.String("replicating_from", p.cfg.MyClusterName),
		)
	} else {
		p.log.Warn("some pg clusters failed standby creation — will retry on next tick",
			zap.Error(lastErr))
	}
	return lastErr
}

// createStandbyForPGCluster runs all per-postgres steps: cleanup, credential sync,
// helm deploy, readiness wait, credential verify, NodePort, reinit.
// savedInstances: replica count captured from the primary before failover (0 = fall back to target).
func (p *PrimaryMode) createStandbyForPGCluster(
	ctx context.Context,
	pg config.ManagedPostgres,
	myInfo, standbyInfo ring.ClusterInfo,
	savedInstances int64,
) error {
	// 1. Ensure NodePort on primary for this pg cluster
	if err := p.ensureNodePort(ctx, myInfo.Context, pg); err != nil {
		p.log.Warn("NodePort on primary failed (may already exist)",
			zap.String("pg", pg.Name), zap.Error(err))
	}

	// 2. Patch pg_hba on primary to allow replication from standby CIDRs
	if err := p.patchPgHBA(ctx, myInfo.Context, pg); err != nil {
		p.log.Warn("pg_hba patch failed (may already be set)",
			zap.String("pg", pg.Name), zap.Error(err))
	}

	// 3. Determine numberOfInstances: prefer saved count from failover-state CM (captured
	// by standby before promotion). Fall back to reading from the LOCAL primary CRD —
	// never from the standby, which was deployed with replica=1 and gives a wrong count.
	targetInstances := savedInstances
	if targetInstances == 0 {
		targetInstances = p.getNumberOfInstances(ctx, myInfo.Context, pg)
	}

	// 4. Calculate PVC size: current size + growth
	currentSizeGi := p.getCurrentPVCSizeGi(ctx, standbyInfo.Context, pg)
	newSizeGi := currentSizeGi + pg.PVCGrowthGi
	p.log.Info("PVC sizing", zap.String("pg", pg.Name),
		zap.Int("current_gi", currentSizeGi), zap.Int("new_gi", newSizeGi),
		zap.Int64("target_instances", targetInstances))

	// 5. Delete old postgres CRD (only this cluster — operator cleans up STS/pods)
	if err := p.deleteOldPostgres(ctx, standbyInfo.Context, pg); err != nil {
		p.log.Warn("deleteOldPostgres warning — proceeding anyway",
			zap.String("pg", pg.Name), zap.Error(err))
	}

	// 6. Sync credentials from primary to standby BEFORE helm deploy
	if err := p.syncCredentials(ctx, myInfo.Context, standbyInfo.Context, pg); err != nil {
		return fmt.Errorf("syncing credentials for %s: %w", pg.Name, err)
	}

	// 7. Deploy postgres CRD as standby (copy from primary, inject standby spec + replica count)
	if err := p.deployStandby(ctx, myInfo.Context, standbyInfo.Context, myInfo.NodeIP, newSizeGi, pg, targetInstances); err != nil {
		return fmt.Errorf("deploy standby CRD for %s: %w", pg.Name, err)
	}

	// 8. Wait for standby pod Ready
	if err := p.waitForStandbyReady(ctx, standbyInfo.Context, pg); err != nil {
		p.log.Warn("standby pod not Ready yet — continuing",
			zap.String("pg", pg.Name), zap.Error(err))
	} else {
		p.log.Info("standby pod Ready", zap.String("pg", pg.Name))
	}

	// 9. NodePort on new standby (pre-provision for when it becomes primary)
	if err := p.ensureNodePort(ctx, standbyInfo.Context, pg); err != nil {
		p.log.Warn("NodePort on new standby failed (non-critical)",
			zap.String("pg", pg.Name), zap.Error(err))
	}

	// 10. Verify credentials; re-sync if operator regenerated password
	if err := p.verifyAndResyncCredentials(ctx, myInfo.Context, standbyInfo.Context, pg); err != nil {
		p.log.Warn("credential verification failed — streaming may be delayed",
			zap.String("pg", pg.Name), zap.Error(err))
	}

	// 11. Reinit standby if not streaming (handles crashed/stopped/timeline divergence)
	if err := p.reinitStandby(ctx, standbyInfo.Context, myInfo.NodeIP, pg); err != nil {
		p.log.Warn("standby reinit: manual intervention may be needed",
			zap.String("pg", pg.Name), zap.Error(err))
	}

	// 12. Set Cilium annotation (shared=false on standby — traffic stays local)
	p.ensureCiliumService(ctx, standbyInfo.Context, "false", pg)

	return nil
}

// createNewStandbyForSinglePG creates a standby for one postgres cluster that failed over
// independently (per-cluster failover). The new primary for this pg cluster is read from
// the per-pg failover-state ConfigMap written by the standby controller.
func (p *PrimaryMode) createNewStandbyForSinglePG(ctx context.Context, pg config.ManagedPostgres) error {
	pgRing, ok := p.pgRings[pg.Name]
	if !ok {
		return fmt.Errorf("no pgRing for %s", pg.Name)
	}

	newPrimaryForPG := pgRing.GetNewPrimary(ctx)
	if newPrimaryForPG == "" {
		return fmt.Errorf("cannot determine new primary for %s from failover-state", pg.Name)
	}
	if newPrimaryForPG == p.cfg.MyClusterName {
		return nil // we are already the new primary — nothing to do
	}

	// Guard: if we already have this pg running as primary (no standby spec), the per-cluster
	// failover-state is stale from a previous test or resolved failover. Clear it and bail —
	// doing nothing is correct; deleting our own primary CRD would be catastrophic.
	if !p.localPGHasStandbySpec(ctx, pg) {
		p.log.Info("already running pg as primary locally — clearing stale per-cluster failover state",
			zap.String("pg", pg.Name),
			zap.String("stale_new_primary", newPrimaryForPG),
		)
		_ = pgRing.EnsureStandbyCreatedState(ctx, p.cfg.MyClusterName, p.cfg.MyClusterName)
		return nil
	}

	myInfo, ok := p.state.Clusters[p.cfg.MyClusterName]
	if !ok {
		return fmt.Errorf("my cluster %q not found in ring state", p.cfg.MyClusterName)
	}

	if newPrimaryForPG == p.cfg.MyClusterName {
		// I am the new primary for this PG. The global failover-state written after ring
		// rotation will trigger createNewStandbys to deploy the standby on the ring's
		// standby cluster. Mark this per-pg check as done to stop repeated attempts.
		p.log.Info("per-cluster failover: I am the new primary — marking done, global path handles standby",
			zap.String("pg", pg.Name))
		_ = pgRing.EnsureStandbyCreatedState(ctx, p.cfg.MyClusterName, p.state.Standby)
		return nil
	}

	newPrimaryInfo, ok := p.state.Clusters[newPrimaryForPG]
	if !ok {
		return fmt.Errorf("new primary %q not found in ring state", newPrimaryForPG)
	}

	// Read instance count saved by standby before promotion (0 if not available)
	savedInstances := pgRing.GetInstances(ctx)

	p.log.Info("creating standby for per-cluster failover",
		zap.String("pg", pg.Name),
		zap.String("streaming_from", newPrimaryForPG),
		zap.String("standby_on", p.cfg.MyClusterName),
		zap.Int64("saved_instances", savedInstances),
	)

	// Deploy standby ON our cluster (myInfo=target), streaming FROM newPrimaryInfo
	if err := p.createStandbyForPGCluster(ctx, pg, newPrimaryInfo, myInfo, savedInstances); err != nil {
		return err
	}

	if err := pgRing.EnsureStandbyCreatedState(ctx, p.cfg.MyClusterName, newPrimaryForPG); err != nil {
		p.log.Error("failed to write standby-created-state", zap.String("pg", pg.Name), zap.Error(err))
	}
	return nil
}

// getNumberOfInstances reads the numberOfInstances field from an existing PostgreSQL CRD.
// Returns 0 if the CRD does not exist or the field is absent.
func (p *PrimaryMode) getNumberOfInstances(ctx context.Context, kubeCtx string, pg config.ManagedPostgres) int64 {
	dynClient, err := p.factory.Dynamic(kubeCtx)
	if err != nil {
		return 0
	}
	crd, err := dynClient.Resource(pgGroupVersionResource()).Namespace(p.cfg.Namespace).Get(ctx, pg.Name, metav1.GetOptions{})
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

// localPGHasStandbySpec returns true if the local cluster's PostgreSQL CRD for pg
// contains a non-nil standby spec (i.e. it is running as a standby, not a primary).
// Returns false when the CRD is absent or has no standby spec — both indicate primary.
func (p *PrimaryMode) localPGHasStandbySpec(ctx context.Context, pg config.ManagedPostgres) bool {
	myCtx := p.state.Clusters[p.cfg.MyClusterName].Context
	dynClient, err := p.factory.Dynamic(myCtx)
	if err != nil {
		return false
	}
	crd, err := dynClient.Resource(pgGroupVersionResource()).Namespace(p.cfg.Namespace).Get(ctx, pg.Name, metav1.GetOptions{})
	if err != nil {
		return false
	}
	spec, ok := crd.Object["spec"].(map[string]interface{})
	if !ok {
		return false
	}
	standby, exists := spec["standby"]
	return exists && standby != nil
}

// ── Standby target selection ──────────────────────────────────────────────────

func (p *PrimaryMode) selectStandbyTarget(ctx context.Context) (string, ring.ClusterInfo, error) {
	newStandby := p.state.Standby
	if newStandby == "" {
		newStandby = p.state.Spare
	}
	if newStandby == "" {
		return "", ring.ClusterInfo{}, fmt.Errorf("no standby/spare in ring state")
	}
	standbyInfo, ok := p.state.Clusters[newStandby]
	if !ok {
		return "", ring.ClusterInfo{}, fmt.Errorf("cluster %q not found in ring state", newStandby)
	}
	// 3-cluster: if designated target is down but spare is immediately up, use spare
	if !portReachable(standbyInfo.NodeIP, "6443") {
		spare := p.state.Spare
		if spare != "" && spare != newStandby {
			if spareInfo, ok2 := p.state.Clusters[spare]; ok2 && portReachable(spareInfo.NodeIP, "6443") {
				p.log.Info("designated standby unreachable — falling back to spare",
					zap.String("designated", newStandby), zap.String("spare", spare))
				p.state.Standby, p.state.Spare = spare, newStandby
				return spare, spareInfo, nil
			}
		}
	}
	return newStandby, standbyInfo, nil
}

func (p *PrimaryMode) waitForNodeKubeAPI(ctx context.Context, nodeIP string) bool {
	const maxAttempts = 120
	for i := 0; i < maxAttempts; i++ {
		select {
		case <-ctx.Done():
			return false
		default:
		}
		if portReachable(nodeIP, "6443") {
			return true
		}
		p.log.Info("waiting for target K8s API", zap.String("ip", nodeIP), zap.Int("attempt", i+1))
		time.Sleep(30 * time.Second)
	}
	return false
}

// ── Per-postgres-cluster operations ──────────────────────────────────────────

// deleteOldPostgres removes only the specific PostgreSQL CRD object from the target cluster.
// The postgres-operator cascades deletion to the STS/pods for ONLY this cluster, leaving
// other postgres clusters (e.g. keycloak-postgresql-cluster) completely untouched.
func (p *PrimaryMode) deleteOldPostgres(ctx context.Context, kubeCtx string, pg config.ManagedPostgres) error {
	p.log.Info("deleting postgres CRD",
		zap.String("pg", pg.Name), zap.String("context", kubeCtx))

	dynClient, err := p.factory.Dynamic(kubeCtx)
	if err != nil {
		return fmt.Errorf("dynamic client: %w", err)
	}
	err = dynClient.Resource(pgGroupVersionResource()).Namespace(p.cfg.Namespace).Delete(
		ctx, pg.Name, metav1.DeleteOptions{},
	)
	if err != nil && !isNotFound(err) {
		p.log.Warn("postgresql CRD delete warning — continuing cleanup",
			zap.String("pg", pg.Name), zap.Error(err))
	}

	// Delete Patroni DCS endpoints so the new standby pod bootstraps fresh with the
	// standby_cluster config from the CRD. Without this, Patroni reuses the stale DCS
	// config endpoint (which lacks standby_cluster) and gets stuck in "stopped" state.
	if epClient, cerr := p.factory.Typed(kubeCtx); cerr == nil {
		_ = epClient.CoreV1().Endpoints(p.cfg.Namespace).Delete(ctx, pg.Name+"-config", metav1.DeleteOptions{})
		_ = epClient.CoreV1().Endpoints(p.cfg.Namespace).Delete(ctx, pg.Name, metav1.DeleteOptions{})
		p.log.Info("deleted Patroni DCS endpoints — fresh bootstrap will use standby_cluster config",
			zap.String("pg", pg.Name))
	}

	p.log.Info("waiting 30s for operator to cascade-delete pods", zap.String("pg", pg.Name))
	time.Sleep(30 * time.Second)

	client, err := p.factory.Typed(kubeCtx)
	if err != nil {
		return fmt.Errorf("client for pvc cleanup: %w", err)
	}
	pvcs, _ := client.CoreV1().PersistentVolumeClaims(p.cfg.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("application=spilo,cluster-name=%s", pg.Name),
	})
	for _, pvc := range pvcs.Items {
		p.log.Info("deleting PVC", zap.String("name", pvc.Name))
		_ = client.CoreV1().PersistentVolumeClaims(p.cfg.Namespace).Delete(ctx, pvc.Name, metav1.DeleteOptions{})
	}

	pods, _ := client.CoreV1().Pods(p.cfg.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("application=spilo,cluster-name=%s", pg.Name),
	})
	for _, pod := range pods.Items {
		_ = client.CoreV1().Pods(p.cfg.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{})
	}

	p.log.Info("old postgres cleanup complete", zap.String("pg", pg.Name))
	return nil
}

func (p *PrimaryMode) getCurrentPVCSizeGi(ctx context.Context, kubeCtx string, pg config.ManagedPostgres) int {
	client, err := p.factory.Typed(kubeCtx)
	if err != nil {
		return pg.InitialPVCSizeGi
	}
	pvcs, err := client.CoreV1().PersistentVolumeClaims(p.cfg.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("application=spilo,cluster-name=%s", pg.Name),
	})
	if err != nil || len(pvcs.Items) == 0 {
		return pg.InitialPVCSizeGi
	}
	q := pvcs.Items[0].Spec.Resources.Requests[corev1.ResourceStorage]
	gi := int(q.Value() / (1024 * 1024 * 1024))
	if gi <= 0 {
		return pg.InitialPVCSizeGi
	}
	return gi
}

// deployStandby creates the PostgreSQL CRD on the target cluster by copying it from the primary
// and injecting the standby spec. This avoids helm release ownership conflicts when multiple
// postgres clusters share the same chart.
func (p *PrimaryMode) deployStandby(ctx context.Context, primaryCtx, targetCtx, primaryIP string, sizeGi int, pg config.ManagedPostgres, targetInstances int64) error {
	p.log.Info("deploying postgres standby CRD",
		zap.String("pg", pg.Name),
		zap.String("target", targetCtx),
		zap.String("primary_ip", primaryIP),
		zap.String("port", pg.ReplNodePort),
		zap.Int("pvc_gi", sizeGi),
	)

	pgGVR := pgGroupVersionResource()

	// Get the CRD from the primary to use as a template
	primaryDyn, err := p.factory.Dynamic(primaryCtx)
	if err != nil {
		return fmt.Errorf("primary dynamic client: %w", err)
	}
	primaryCRD, err := primaryDyn.Resource(pgGVR).Namespace(p.cfg.Namespace).Get(ctx, pg.Name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get primary CRD %q: %w", pg.Name, err)
	}

	// Deep-copy and strip metadata so it can be created fresh on the standby
	standbyCRD := primaryCRD.DeepCopy()
	standbyCRD.SetResourceVersion("")
	standbyCRD.SetUID("")
	standbyCRD.SetGeneration(0)
	standbyCRD.SetCreationTimestamp(metav1.Time{})
	standbyCRD.SetManagedFields(nil)
	standbyCRD.SetAnnotations(nil)

	// Inject standby spec and update sizing
	spec, ok := standbyCRD.Object["spec"].(map[string]interface{})
	if !ok {
		return fmt.Errorf("invalid CRD spec for %q", pg.Name)
	}
	spec["standby"] = map[string]interface{}{
		"standby_host": primaryIP,
		"standby_port": pg.ReplNodePort,
	}
	// Restore the replica count from the target's old CRD so the standby cluster
	// has the same number of instances the target previously ran.
	if targetInstances > 0 {
		spec["numberOfInstances"] = targetInstances
		p.log.Info("restoring replica count from old target CRD",
			zap.String("pg", pg.Name), zap.Int64("instances", targetInstances))
	}
	if vol, ok := spec["volume"].(map[string]interface{}); ok {
		vol["size"] = fmt.Sprintf("%dGi", sizeGi)
	}

	// Create on standby cluster
	standbyDyn, err := p.factory.Dynamic(targetCtx)
	if err != nil {
		return fmt.Errorf("standby dynamic client: %w", err)
	}
	_, err = standbyDyn.Resource(pgGVR).Namespace(p.cfg.Namespace).Create(ctx, standbyCRD, metav1.CreateOptions{})
	if err != nil {
		if isAlreadyExists(err) {
			p.log.Info("standby CRD already exists — patching standby spec", zap.String("pg", pg.Name))
			patch := fmt.Sprintf(`{"spec":{"standby":{"standby_host":%q,"standby_port":%q}}}`, primaryIP, pg.ReplNodePort)
			_, err = standbyDyn.Resource(pgGVR).Namespace(p.cfg.Namespace).Patch(
				ctx, pg.Name, types.MergePatchType, []byte(patch), metav1.PatchOptions{},
			)
			if err != nil {
				return fmt.Errorf("patch existing standby CRD: %w", err)
			}
		} else {
			return fmt.Errorf("create standby CRD: %w", err)
		}
	}

	p.log.Info("standby CRD deployed", zap.String("pg", pg.Name))
	return nil
}

func (p *PrimaryMode) verifyAndResyncCredentials(ctx context.Context, primaryCtx, standbyCtx string, pg config.ManagedPostgres) error {
	secretName := fmt.Sprintf("standby.%s.credentials.postgresql.acid.zalan.do", pg.Name)
	primaryClient, err := p.factory.Typed(primaryCtx)
	if err != nil {
		return err
	}
	standbyClient, err := p.factory.Typed(standbyCtx)
	if err != nil {
		return err
	}
	primarySec, err := primaryClient.CoreV1().Secrets(p.cfg.Namespace).Get(ctx, secretName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("read primary standby secret: %w", err)
	}
	standbySec, err := standbyClient.CoreV1().Secrets(p.cfg.Namespace).Get(ctx, secretName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("read standby secret: %w", err)
	}
	if string(primarySec.Data["password"]) == string(standbySec.Data["password"]) {
		p.log.Info("standby credentials verified — passwords match", zap.String("pg", pg.Name))
		return nil
	}
	p.log.Warn("credential mismatch — re-syncing primary password to standby", zap.String("pg", pg.Name))
	standbySec.Data = primarySec.Data
	if _, err := standbyClient.CoreV1().Secrets(p.cfg.Namespace).Update(ctx, standbySec, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("update standby secret: %w", err)
	}
	podName := pg.Name + "-0"
	_ = standbyClient.CoreV1().Pods(p.cfg.Namespace).Delete(ctx, podName, metav1.DeleteOptions{})
	p.log.Info("restarted standby pod after credential re-sync", zap.String("pg", pg.Name))
	time.Sleep(10 * time.Second)
	if err := p.waitForStandbyReady(ctx, standbyCtx, pg); err != nil {
		p.log.Warn("standby slow to recover after credential re-sync",
			zap.String("pg", pg.Name), zap.Error(err))
	}
	return nil
}

func (p *PrimaryMode) ensureNodePort(ctx context.Context, kubeContext string, pg config.ManagedPostgres) error {
	client, err := p.factory.Typed(kubeContext)
	if err != nil {
		return err
	}
	port, _ := strconv.Atoi(pg.ReplNodePort)
	svcName := pg.Name + "-nodeport"

	if _, err := client.CoreV1().Services(p.cfg.Namespace).Get(ctx, svcName, metav1.GetOptions{}); err == nil {
		p.log.Info("NodePort service already exists",
			zap.String("pg", pg.Name), zap.Int("port", port))
		return nil
	}

	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      svcName,
			Namespace: p.cfg.Namespace,
			Labels:    map[string]string{"app": svcName},
		},
		Spec: corev1.ServiceSpec{
			Type: corev1.ServiceTypeNodePort,
			Selector: map[string]string{
				"application":  "spilo",
				"cluster-name": pg.Name,
				"spilo-role":   "master",
			},
			Ports: []corev1.ServicePort{{
				Name:       "postgres",
				Protocol:   corev1.ProtocolTCP,
				Port:       5432,
				TargetPort: intstr.FromInt(5432),
				NodePort:   int32(port),
			}},
		},
	}
	_, err = client.CoreV1().Services(p.cfg.Namespace).Create(ctx, svc, metav1.CreateOptions{})
	if err != nil && isAlreadyExists(err) {
		return nil
	}
	if err != nil {
		return err
	}
	p.log.Info("NodePort created", zap.String("pg", pg.Name), zap.Int("port", port))
	return nil
}

func (p *PrimaryMode) patchPgHBA(ctx context.Context, kubeContext string, pg config.ManagedPostgres) error {
	dynClient, err := p.factory.Dynamic(kubeContext)
	if err != nil {
		return err
	}
	patch := `{"spec":{"patroni":{"pg_hba":[
		"local   all             all                                   trust",
		"hostssl all             +zalandos    127.0.0.1/32       pam",
		"host    all             all                127.0.0.1/32       md5",
		"hostssl all             +zalandos    ::1/128            pam",
		"host    all             all                ::1/128            md5",
		"local   replication     standby                    trust",
		"hostssl replication     standby      all                      md5",
		"hostssl all             +zalandos    all                pam",
		"hostssl all             all                all                md5",
		"host    replication     standby      10.0.0.0/24        md5",
		"host    all             all          10.0.0.0/24        md5",
		"host    replication     standby      10.1.0.0/24        md5",
		"host    all             all          10.1.0.0/24        md5",
		"host    replication     standby      10.2.0.0/24        md5",
		"host    all             all          10.2.0.0/24        md5",
		"host    replication     standby      172.16.108.0/24    md5",
		"host    all             all          172.16.108.0/24    md5"
	]}}}`

	_, err = dynClient.Resource(pgGroupVersionResource()).Namespace(p.cfg.Namespace).Patch(
		ctx, pg.Name, types.MergePatchType, []byte(patch), metav1.PatchOptions{},
	)
	if err != nil {
		return fmt.Errorf("pg_hba patch for %s: %w", pg.Name, err)
	}
	p.log.Info("pg_hba patched on primary", zap.String("pg", pg.Name))
	return nil
}

func (p *PrimaryMode) syncCredentials(ctx context.Context, sourceCtx, targetCtx string, pg config.ManagedPostgres) error {
	secretName := fmt.Sprintf("standby.%s.credentials.postgresql.acid.zalan.do", pg.Name)
	sourceClient, err := p.factory.Typed(sourceCtx)
	if err != nil {
		return err
	}
	// Wait up to 3 minutes for the operator to create the standby secret (may be slow after failover)
	var secret *corev1.Secret
	credDeadline := time.Now().Add(3 * time.Minute)
	for {
		secret, err = sourceClient.CoreV1().Secrets(p.cfg.Namespace).Get(ctx, secretName, metav1.GetOptions{})
		if err == nil {
			break
		}
		if !isNotFound(err) || time.Now().After(credDeadline) {
			return fmt.Errorf("read standby secret for %s: %w", pg.Name, err)
		}
		p.log.Info("waiting for operator to create standby secret",
			zap.String("secret", secretName), zap.String("pg", pg.Name))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Second):
		}
	}
	targetClient, err := p.factory.Typed(targetCtx)
	if err != nil {
		return err
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: p.cfg.Namespace}}
	_, _ = targetClient.CoreV1().Namespaces().Create(ctx, ns, metav1.CreateOptions{})

	newSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: p.cfg.Namespace},
		Data:       secret.Data,
		Type:       secret.Type,
	}
	_, err = targetClient.CoreV1().Secrets(p.cfg.Namespace).Create(ctx, newSecret, metav1.CreateOptions{})
	if err != nil && isAlreadyExists(err) {
		_, err = targetClient.CoreV1().Secrets(p.cfg.Namespace).Update(ctx, newSecret, metav1.UpdateOptions{})
	}
	if err != nil {
		return fmt.Errorf("sync secret for %s to target: %w", pg.Name, err)
	}
	p.log.Info("standby credentials synced",
		zap.String("pg", pg.Name), zap.String("target_ctx", targetCtx))
	return nil
}

func (p *PrimaryMode) waitForStandbyReady(ctx context.Context, kubeContext string, pg config.ManagedPostgres) error {
	client, err := p.factory.Typed(kubeContext)
	if err != nil {
		return err
	}
	podName := pg.Name + "-0"
	deadline := time.Now().Add(8 * time.Minute)
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(15 * time.Second):
		}
		pod, err := client.CoreV1().Pods(p.cfg.Namespace).Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			continue
		}
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.Ready {
				return nil
			}
		}
	}
	return fmt.Errorf("standby pod %s not Ready after 8 minutes", podName)
}

func (p *PrimaryMode) ensureCiliumService(ctx context.Context, kubeContext, shared string, pg config.ManagedPostgres) {
	client, err := p.factory.Typed(kubeContext)
	if err != nil {
		p.log.Warn("cannot get client for Cilium service setup",
			zap.String("pg", pg.Name), zap.Error(err))
		return
	}
	patch := fmt.Sprintf(`{"metadata":{"annotations":{`+
		`"service.cilium.io/global":"true",`+
		`"service.cilium.io/shared":%q}}}`, shared)
	_, err = client.CoreV1().Services(p.cfg.Namespace).Patch(
		ctx, pg.Name, types.MergePatchType, []byte(patch), metav1.PatchOptions{},
	)
	if err != nil {
		p.log.Warn("Cilium service annotation failed",
			zap.String("pg", pg.Name), zap.String("ctx", kubeContext), zap.Error(err))
	} else {
		p.log.Info("Cilium service annotated",
			zap.String("pg", pg.Name), zap.String("ctx", kubeContext), zap.String("shared", shared))
	}
}

// ── Replication check ─────────────────────────────────────────────────────────

func (p *PrimaryMode) checkReplication(ctx context.Context) {
	standby := p.state.Standby
	standbyInfo, ok := p.state.Clusters[standby]
	if !ok {
		return
	}
	if portReachable(standbyInfo.NodeIP, "6443") {
		p.log.Info("replication healthy — standby node reachable", zap.String("standby", standby))
	} else {
		p.log.Warn("standby node unreachable (port 6443) — replication may be down",
			zap.String("standby", standby),
			zap.String("ip", standbyInfo.NodeIP),
		)
	}
}

// ── Standby reinit ────────────────────────────────────────────────────────────

func (p *PrimaryMode) reinitStandby(ctx context.Context, kubeCtx, primaryIP string, pg config.ManagedPostgres) error {
	podName := pg.Name + "-0"

	const checkInterval = 30 * time.Second
	deadline := time.Now().Add(10 * time.Minute)

	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		raw, _ := p.kubectlExec(ctx, kubeCtx, podName, `curl -s http://localhost:8008/patroni 2>/dev/null`)
		state := string(raw)

		// Patroni API returns space-separated JSON ("key": "value"), check both variants.
		if patroniHas(state, "replication_state", "streaming") {
			p.log.Info("standby streaming — reinit not needed", zap.String("pg", pg.Name))
			return nil
		}

		// Patroni is doing its own pg_basebackup — wait patiently, never interrupt.
		if patroniHas(state, "state", "creating replica") {
			p.log.Info("Patroni initializing from primary — waiting",
				zap.String("pg", pg.Name),
				zap.Duration("remaining", time.Until(deadline).Round(time.Second)),
			)
			time.Sleep(checkInterval)
			continue
		}

		// Standby Leader running means streaming is happening (role=standby_leader).
		if patroniHas(state, "role", "standby_leader") {
			p.log.Info("standby is Standby Leader — streaming active", zap.String("pg", pg.Name))
			return nil
		}

		// Pod stopped — the Patroni DCS config endpoint likely has stale state (initialize key
		// set but no standby_cluster config). Delete both DCS endpoints THEN the pod so that
		// on the next restart Patroni writes a fresh config with standby_cluster.
		if patroniHas(state, "state", "stopped") {
			p.log.Info("postgres stopped — deleting DCS endpoints and pod for fresh standby bootstrap",
				zap.String("pg", pg.Name))
			if client, err := p.factory.Typed(kubeCtx); err == nil {
				_ = client.CoreV1().Endpoints(p.cfg.Namespace).Delete(ctx, pg.Name+"-config", metav1.DeleteOptions{})
				_ = client.CoreV1().Endpoints(p.cfg.Namespace).Delete(ctx, pg.Name, metav1.DeleteOptions{})
				_ = client.CoreV1().Pods(p.cfg.Namespace).Delete(ctx, podName, metav1.DeleteOptions{})
				time.Sleep(20 * time.Second)
				_ = p.waitForStandbyReady(ctx, kubeCtx, pg)
			}
			time.Sleep(checkInterval)
			continue
		}

		// Running but not yet streaming — let Patroni keep trying (it will self-recover).
		if patroniHas(state, "state", "running") {
			p.log.Info("standby running, waiting for streaming to begin",
				zap.String("pg", pg.Name),
				zap.Duration("remaining", time.Until(deadline).Round(time.Second)),
			)
			time.Sleep(checkInterval)
			continue
		}

		// Unknown/empty state — wait for pod to initialize.
		p.log.Info("standby state unknown — waiting for Patroni to initialize",
			zap.String("pg", pg.Name), zap.String("raw", state))
		time.Sleep(checkInterval)
	}

	p.log.Warn("standby not streaming after 10 min — may need manual intervention",
		zap.String("pg", pg.Name))
	return nil
}

// patroniHas checks if a Patroni JSON blob contains key:value, handling both
// compact ("key":"value") and pretty-printed ("key": "value") JSON formats.
func patroniHas(json, key, value string) bool {
	compact := `"` + key + `":"` + value + `"`
	spaced := `"` + key + `": "` + value + `"`
	return strings.Contains(json, compact) || strings.Contains(json, spaced)
}

func (p *PrimaryMode) manualBasebackupReinit(ctx context.Context, kubeCtx, podName, primaryIP string, pg config.ManagedPostgres) error {
	myCtx := p.state.Clusters[p.cfg.MyClusterName].Context
	secretName := fmt.Sprintf("standby.%s.credentials.postgresql.acid.zalan.do", pg.Name)
	myClient, err := p.factory.Typed(myCtx)
	if err != nil {
		return err
	}
	secret, err := myClient.CoreV1().Secrets(p.cfg.Namespace).Get(ctx, secretName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("read standby secret: %w", err)
	}
	standbyPass := string(secret.Data["password"])

	pgVersionOut, _ := p.kubectlExec(ctx, kubeCtx, podName,
		`ls /usr/lib/postgresql/ 2>/dev/null | sort -n | tail -1`)
	pgVer := strings.TrimSpace(string(pgVersionOut))
	if pgVer == "" {
		pgVer = "15"
	}

	script := fmt.Sprintf(
		`sv stop patroni || true
sleep 3
rm -rf /home/postgres/pgdata/pgroot/data
su postgres -c "PGPASSWORD=%q /usr/lib/postgresql/%s/bin/pg_basebackup \
  --pgdata=/home/postgres/pgdata/pgroot/data \
  --dbname='host=%s port=%s user=standby sslmode=prefer' \
  --checkpoint=fast -X none 2>&1"
sv start patroni`,
		standbyPass, pgVer, primaryIP, pg.ReplNodePort,
	)
	out, err := p.kubectlExec(ctx, kubeCtx, podName, script)
	if err != nil {
		return fmt.Errorf("manual reinit exec: %w\noutput: %s", err, string(out))
	}
	p.log.Info("manual reinit: pg_basebackup and Patroni restart done", zap.String("pg", pg.Name))

	if _, walErr := p.kubectlExec(ctx, myCtx, pg.Name+"-0",
		`psql -U postgres -c "SELECT pg_switch_wal();" 2>&1`,
	); walErr != nil {
		p.log.Warn("WAL switch failed", zap.String("pg", pg.Name), zap.Error(walErr))
	} else {
		p.log.Info("WAL switch done on primary", zap.String("pg", pg.Name))
	}
	return nil
}

// ── ha-controller auto-deploy ─────────────────────────────────────────────────

func (p *PrimaryMode) hasHAController(ctx context.Context, kubeCtx string) bool {
	client, err := p.factory.Typed(kubeCtx)
	if err != nil {
		return false
	}
	pods, err := client.CoreV1().Pods(p.cfg.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "app=ha-controller",
	})
	if err != nil {
		return false
	}
	for _, pod := range pods.Items {
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.Ready {
				return true
			}
		}
	}
	return false
}

func (p *PrimaryMode) deployHAController(ctx context.Context, targetCtx, clusterKey string) error {
	if p.cfg.HAChartPath == "" {
		p.log.Warn("HA_CHART_PATH not configured — skipping ha-controller auto-deploy")
		return nil
	}
	kubeconfigBytes, err := os.ReadFile(p.cfg.KubeconfigPath)
	if err != nil {
		return fmt.Errorf("read kubeconfig: %w", err)
	}
	targetClient, err := p.factory.Typed(targetCtx)
	if err != nil {
		return err
	}
	kubeSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "ha-controller-kubeconfig", Namespace: p.cfg.Namespace},
		Data:       map[string][]byte{"config": kubeconfigBytes},
	}
	_, createErr := targetClient.CoreV1().Secrets(p.cfg.Namespace).Create(ctx, kubeSec, metav1.CreateOptions{})
	if createErr != nil && !isAlreadyExists(createErr) {
		return fmt.Errorf("create kubeconfig secret: %w", createErr)
	}

	imageRepo := p.cfg.ControllerImage
	imageTag := "latest"
	if idx := strings.LastIndex(p.cfg.ControllerImage, ":"); idx > 0 {
		imageRepo = p.cfg.ControllerImage[:idx]
		imageTag = p.cfg.ControllerImage[idx+1:]
	}

	args := []string{
		"upgrade", "--install", "ha-controller", p.cfg.HAChartPath,
		"--kube-context", targetCtx,
		"--kubeconfig", p.cfg.KubeconfigPath,
		"--namespace", p.cfg.Namespace,
		"--create-namespace",
		"--set", fmt.Sprintf("config.myClusterName=%s", clusterKey),
		"--set", fmt.Sprintf("image.repository=%s", imageRepo),
		"--set", fmt.Sprintf("image.tag=%s", imageTag),
		"--set", "image.pullPolicy=Always",
		"--timeout", "5m",
		"--wait",
	}
	args = append(args,
		"--set", fmt.Sprintf("ringState.primary=%s", p.state.Primary),
		"--set", fmt.Sprintf("ringState.standby=%s", p.state.Standby),
		"--set", fmt.Sprintf("ringState.spare=%s", p.state.Spare),
	)
	for id, info := range p.state.Clusters {
		args = append(args,
			"--set", fmt.Sprintf("ringState.%s.context=%s", id, info.Context),
			"--set", fmt.Sprintf("ringState.%s.nodeIP=%s", id, info.NodeIP),
			"--set", fmt.Sprintf("ringState.%s.nodeName=%s", id, info.NodeName),
		)
	}

	cmd := exec.CommandContext(ctx, "helm", args...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("helm deploy ha-controller: %w\n%s", err, string(out))
	}
	p.log.Info("ha-controller deployed on new standby", zap.String("cluster", clusterKey))
	return nil
}

// ── kubectl exec helper ───────────────────────────────────────────────────────

func (p *PrimaryMode) kubectlExec(ctx context.Context, kubeCtx, podName, script string) ([]byte, error) {
	args := []string{
		"exec", "-n", p.cfg.Namespace,
		"--context", kubeCtx,
		"--kubeconfig", p.cfg.KubeconfigPath,
		podName, "--", "bash", "-c", script,
	}
	cmd := exec.CommandContext(ctx, "kubectl", args...)
	return cmd.CombinedOutput()
}

func (p *PrimaryMode) isStateStale(ctx context.Context) (bool, error) {
	// Use the first managed cluster to check for master pod
	clusters := p.cfg.GetManagedClusters()
	if len(clusters) == 0 {
		return false, nil
	}
	pg := clusters[0]
	myCtx := p.state.Clusters[p.cfg.MyClusterName].Context
	client, err := p.factory.Typed(myCtx)
	if err != nil {
		return false, err
	}
	pods, err := client.CoreV1().Pods(p.cfg.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("spilo-role=master,cluster-name=%s", pg.Name),
	})
	if err != nil {
		return false, err
	}
	return len(pods.Items) == 0, nil
}
