package ring

import (
	"context"
	"fmt"
	"strconv"
	"sync"

	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/coredge/ha-controller/internal/k8s"
)

// ClusterInfo holds connection details for one cluster in the ring.
type ClusterInfo struct {
	Context  string // kubeconfig context name
	NodeIP   string // node IP for TCP health checks
	NodeName string // kubernetes.io/hostname label value
}

// State is the parsed ha-ring-state ConfigMap.
type State struct {
	Primary  string
	Standby  string
	Spare    string
	Clusters map[string]ClusterInfo // keyed by cluster id, e.g. "cluster1"
}

// GetMyRole returns "primary", "standby", or "spare" for the given cluster name.
func (s *State) GetMyRole(myCluster string) string {
	switch myCluster {
	case s.Primary:
		return "primary"
	case s.Standby:
		return "standby"
	default:
		return "spare"
	}
}

// Rotate produces the next ring state after the standby promotes itself:
//
//	old: Primary(A) → Standby(B) → Spare(C)
//	new: Primary(B) → Standby(C) → Spare(A)
func (s *State) Rotate() *State {
	return &State{
		Primary:  s.Standby,
		Standby:  s.Spare,
		Spare:    s.Primary,
		Clusters: s.Clusters,
	}
}

// Manager provides read/write access to ha-ring-state ConfigMaps across clusters.
// All ConfigMap names are scoped to the managed postgres cluster so that multiple
// ha-controller instances (each managing a different postgres cluster) can coexist
// in the same namespace without conflicting.
type Manager struct {
	namespace        string
	factory          *k8s.ClientFactory
	mu               sync.RWMutex
	localCtx         string

	// ConfigMap names — scoped per postgres cluster name to avoid conflicts
	// when multiple postgres clusters share a namespace.
	ringStateCM      string // e.g. "ha-ring-state-ccs-postgresql-cluster"
	failoverStateCM  string // e.g. "failover-state-ccs-postgresql-cluster"
	standbyCreatedCM string // e.g. "standby-created-state-ccs-postgresql-cluster"
}

// NewManager creates a Manager. pgClusterName is used to scope all ConfigMap names
// so that multiple ha-controller instances in the same namespace don't conflict.
func NewManager(namespace string, factory *k8s.ClientFactory, pgClusterName string) *Manager {
	return &Manager{
		namespace:        namespace,
		factory:          factory,
		ringStateCM:      "ha-ring-state-" + pgClusterName,
		failoverStateCM:  "failover-state-" + pgClusterName,
		standbyCreatedCM: "standby-created-state-" + pgClusterName,
	}
}

// RingStateCMName returns the ConfigMap name used for ring state (for helm template lookup).
func (m *Manager) RingStateCMName() string { return m.ringStateCM }

// SetLocalContext sets the kubeconfig context for local cluster ops.
// Called once on startup after resolving MY_CLUSTER_NAME from ring state.
func (m *Manager) SetLocalContext(ctx string) {
	m.mu.Lock()
	m.localCtx = ctx
	m.mu.Unlock()
}

func (m *Manager) localContext() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.localCtx
}

// Read reads ring state from the local cluster.
func (m *Manager) Read(ctx context.Context) (*State, error) {
	return m.readFrom(ctx, m.localContext())
}

// ReadFrom reads ring state from any cluster context.
func (m *Manager) ReadFrom(ctx context.Context, kubeContext string) (*State, error) {
	return m.readFrom(ctx, kubeContext)
}

func (m *Manager) readFrom(ctx context.Context, kubeContext string) (*State, error) {
	client, err := m.factory.Typed(kubeContext)
	if err != nil {
		return nil, fmt.Errorf("client for context %q: %w", kubeContext, err)
	}
	cm, err := client.CoreV1().ConfigMaps(m.namespace).Get(ctx, m.ringStateCM, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("get %s from context %q: %w", m.ringStateCM, kubeContext, err)
	}
	return parseState(cm), nil
}

// WriteLocal patches ring state on the local cluster only.
func (m *Manager) WriteLocal(ctx context.Context, s *State) error {
	return m.writeTo(ctx, m.localContext(), s)
}

// WriteToAll patches ring state on all reachable clusters.
// Returns errors for unreachable clusters without stopping on first failure.
func (m *Manager) WriteToAll(ctx context.Context, s *State) []error {
	var errs []error
	for id, info := range s.Clusters {
		if err := m.writeTo(ctx, info.Context, s); err != nil {
			errs = append(errs, fmt.Errorf("cluster %s: %w", id, err))
		}
	}
	return errs
}

func (m *Manager) writeTo(ctx context.Context, kubeContext string, s *State) error {
	client, err := m.factory.Typed(kubeContext)
	if err != nil {
		return fmt.Errorf("client for context %q: %w", kubeContext, err)
	}
	patch := fmt.Sprintf(`{"data":{"primary":%q,"standby":%q,"spare":%q}}`,
		s.Primary, s.Standby, s.Spare)
	_, err = client.CoreV1().ConfigMaps(m.namespace).Patch(
		ctx, m.ringStateCM, types.MergePatchType, []byte(patch), metav1.PatchOptions{},
	)
	return err
}

// SyncFromPeers reads ring state from peer clusters and updates local state if stale.
// Returns the authoritative state.
func (m *Manager) SyncFromPeers(ctx context.Context, myClusterName string) (*State, error) {
	local, err := m.Read(ctx)
	if err != nil {
		return nil, err
	}
	for id, info := range local.Clusters {
		if id == myClusterName {
			continue
		}
		remote, err := m.ReadFrom(ctx, info.Context)
		if err != nil {
			continue
		}
		// If this peer says we're NOT primary, trust it
		if remote.Primary != myClusterName {
			_ = m.WriteLocal(ctx, remote) // best-effort; error logged by caller
			return remote, nil
		}
	}
	return local, nil
}

// ── Failover state helpers ────────────────────────────────────────────────────

// EnsureFailoverState creates/updates the failover-state ConfigMap on the local cluster.
func (m *Manager) EnsureFailoverState(ctx context.Context, newPrimary, oldPrimary, reason string) error {
	client, err := m.factory.Typed(m.localContext())
	if err != nil {
		return err
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: m.failoverStateCM, Namespace: m.namespace},
		Data: map[string]string{
			"promoted":    "true",
			"new_primary": newPrimary,
			"old_primary": oldPrimary,
			"reason":      reason,
		},
	}
	_, err = client.CoreV1().ConfigMaps(m.namespace).Create(ctx, cm, metav1.CreateOptions{})
	if k8serrors.IsAlreadyExists(err) {
		patch := fmt.Sprintf(`{"data":{"promoted":"true","new_primary":%q,"old_primary":%q,"reason":%q}}`, newPrimary, oldPrimary, reason)
		_, err = client.CoreV1().ConfigMaps(m.namespace).Patch(
			ctx, m.failoverStateCM, types.MergePatchType, []byte(patch), metav1.PatchOptions{},
		)
	}
	return err
}

// GetFailoverReason returns the failover reason from the failover-state ConfigMap.
func (m *Manager) GetFailoverReason(ctx context.Context) string {
	client, err := m.factory.Typed(m.localContext())
	if err != nil {
		return ""
	}
	cm, err := client.CoreV1().ConfigMaps(m.namespace).Get(ctx, m.failoverStateCM, metav1.GetOptions{})
	if err != nil {
		return ""
	}
	return cm.Data["reason"]
}

// GetOldPrimary returns the old_primary from the failover-state ConfigMap.
func (m *Manager) GetOldPrimary(ctx context.Context) string {
	client, err := m.factory.Typed(m.localContext())
	if err != nil {
		return ""
	}
	cm, err := client.CoreV1().ConfigMaps(m.namespace).Get(ctx, m.failoverStateCM, metav1.GetOptions{})
	if err != nil {
		return ""
	}
	return cm.Data["old_primary"]
}

// GetNewPrimary returns the new_primary from the failover-state ConfigMap.
func (m *Manager) GetNewPrimary(ctx context.Context) string {
	client, err := m.factory.Typed(m.localContext())
	if err != nil {
		return ""
	}
	cm, err := client.CoreV1().ConfigMaps(m.namespace).Get(ctx, m.failoverStateCM, metav1.GetOptions{})
	if err != nil {
		return ""
	}
	return cm.Data["new_primary"]
}

// EnsureFailoverStateOn creates/updates the failover-state ConfigMap on a specific cluster context.
// Used by per-cluster failover to notify the old primary that it should create a new standby.
func (m *Manager) EnsureFailoverStateOn(ctx context.Context, kubeContext, newPrimary, oldPrimary, reason string) error {
	client, err := m.factory.Typed(kubeContext)
	if err != nil {
		return err
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: m.failoverStateCM, Namespace: m.namespace},
		Data: map[string]string{
			"promoted":    "true",
			"new_primary": newPrimary,
			"old_primary": oldPrimary,
			"reason":      reason,
		},
	}
	_, err = client.CoreV1().ConfigMaps(m.namespace).Create(ctx, cm, metav1.CreateOptions{})
	if k8serrors.IsAlreadyExists(err) {
		patch := fmt.Sprintf(`{"data":{"promoted":"true","new_primary":%q,"old_primary":%q,"reason":%q}}`, newPrimary, oldPrimary, reason)
		_, err = client.CoreV1().ConfigMaps(m.namespace).Patch(
			ctx, m.failoverStateCM, types.MergePatchType, []byte(patch), metav1.PatchOptions{},
		)
	}
	return err
}

// DeleteFailoverState removes the failover-state ConfigMap on the local cluster.
func (m *Manager) DeleteFailoverState(ctx context.Context) {
	client, err := m.factory.Typed(m.localContext())
	if err != nil {
		return
	}
	_ = client.CoreV1().ConfigMaps(m.namespace).Delete(ctx, m.failoverStateCM, metav1.DeleteOptions{})
}

// UpsertInstanceCountOn creates or patches the failover-state CM on a specific cluster
// to store the numberOfInstances field. Does NOT set promoted=true so FailoverPending
// won't trigger on this alone. Used to snapshot instance counts before promotion so
// createNewStandbyForSinglePG can restore the correct replica count.
func (m *Manager) UpsertInstanceCountOn(ctx context.Context, kubeContext string, count int64) error {
	client, err := m.factory.Typed(kubeContext)
	if err != nil {
		return err
	}
	val := strconv.FormatInt(count, 10)
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: m.failoverStateCM, Namespace: m.namespace},
		Data:       map[string]string{"numberOfInstances": val},
	}
	_, err = client.CoreV1().ConfigMaps(m.namespace).Create(ctx, cm, metav1.CreateOptions{})
	if k8serrors.IsAlreadyExists(err) {
		patch := fmt.Sprintf(`{"data":{"numberOfInstances":%q}}`, val)
		_, err = client.CoreV1().ConfigMaps(m.namespace).Patch(
			ctx, m.failoverStateCM, types.MergePatchType, []byte(patch), metav1.PatchOptions{},
		)
	}
	return err
}

// GetInstances reads numberOfInstances from the local failover-state CM.
// Returns 0 if not found or unparseable.
func (m *Manager) GetInstances(ctx context.Context) int64 {
	client, err := m.factory.Typed(m.localContext())
	if err != nil {
		return 0
	}
	cm, err := client.CoreV1().ConfigMaps(m.namespace).Get(ctx, m.failoverStateCM, metav1.GetOptions{})
	if err != nil {
		return 0
	}
	v, _ := strconv.ParseInt(cm.Data["numberOfInstances"], 10, 64)
	return v
}

// FailoverPending returns true if failover happened but standby hasn't been created yet.
func (m *Manager) FailoverPending(ctx context.Context) bool {
	client, err := m.factory.Typed(m.localContext())
	if err != nil {
		return false
	}
	fo, err := client.CoreV1().ConfigMaps(m.namespace).Get(ctx, m.failoverStateCM, metav1.GetOptions{})
	if err != nil || fo.Data["promoted"] != "true" {
		return false
	}
	sc, err := client.CoreV1().ConfigMaps(m.namespace).Get(ctx, m.standbyCreatedCM, metav1.GetOptions{})
	if err != nil {
		return true // failover exists, standby not yet created
	}
	return sc.Data["created"] != "true"
}

// EnsureStandbyCreatedState records that the new standby has been deployed.
func (m *Manager) EnsureStandbyCreatedState(ctx context.Context, primaryCluster, standbyCluster string) error {
	client, err := m.factory.Typed(m.localContext())
	if err != nil {
		return err
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: m.standbyCreatedCM, Namespace: m.namespace},
		Data: map[string]string{
			"created":         "true",
			"primary_cluster": primaryCluster,
			"standby_cluster": standbyCluster,
		},
	}
	_, err = client.CoreV1().ConfigMaps(m.namespace).Create(ctx, cm, metav1.CreateOptions{})
	if k8serrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// DeleteStandbyCreatedState removes the standby-created-state CM (run after promotion).
func (m *Manager) DeleteStandbyCreatedState(ctx context.Context) {
	client, err := m.factory.Typed(m.localContext())
	if err != nil {
		return
	}
	_ = client.CoreV1().ConfigMaps(m.namespace).Delete(ctx, m.standbyCreatedCM, metav1.DeleteOptions{})
}

// ── helpers ───────────────────────────────────────────────────────────────────

func parseState(cm *corev1.ConfigMap) *State {
	d := cm.Data
	clusters := make(map[string]ClusterInfo)
	for _, id := range []string{"cluster1", "cluster2", "cluster3"} {
		if c := d[id+"_context"]; c != "" {
			clusters[id] = ClusterInfo{
				Context:  c,
				NodeIP:   d[id+"_node_ip"],
				NodeName: d[id+"_node_name"],
			}
		}
	}
	return &State{Primary: d["primary"], Standby: d["standby"], Spare: d["spare"], Clusters: clusters}
}
