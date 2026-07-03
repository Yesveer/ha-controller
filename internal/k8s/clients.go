package k8s

import (
	"fmt"
	"sync"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// ClientFactory creates and caches Kubernetes clients per kubeconfig context.
// Safe for concurrent use. An empty context string uses the kubeconfig's current-context.
type ClientFactory struct {
	kubeconfig string
	typed      map[string]*kubernetes.Clientset
	dynamic    map[string]dynamic.Interface
	mu         sync.RWMutex
}

func NewClientFactory(kubeconfig string) (*ClientFactory, error) {
	return &ClientFactory{
		kubeconfig: kubeconfig,
		typed:      make(map[string]*kubernetes.Clientset),
		dynamic:    make(map[string]dynamic.Interface),
	}, nil
}

// Typed returns a typed clientset for the given kubeconfig context.
// Pass "" to use the kubeconfig's current-context (local cluster).
func (f *ClientFactory) Typed(ctx string) (*kubernetes.Clientset, error) {
	f.mu.RLock()
	if c, ok := f.typed[ctx]; ok {
		f.mu.RUnlock()
		return c, nil
	}
	f.mu.RUnlock()

	cfg, err := f.restConfig(ctx)
	if err != nil {
		return nil, err
	}
	c, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("clientset for context %q: %w", ctx, err)
	}
	f.mu.Lock()
	f.typed[ctx] = c
	f.mu.Unlock()
	return c, nil
}

// Dynamic returns a dynamic client for the given kubeconfig context.
// Used for CRD operations (e.g., patching the Zalando PostgreSQL resource).
func (f *ClientFactory) Dynamic(ctx string) (dynamic.Interface, error) {
	f.mu.RLock()
	if d, ok := f.dynamic[ctx]; ok {
		f.mu.RUnlock()
		return d, nil
	}
	f.mu.RUnlock()

	cfg, err := f.restConfig(ctx)
	if err != nil {
		return nil, err
	}
	d, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("dynamic client for context %q: %w", ctx, err)
	}
	f.mu.Lock()
	f.dynamic[ctx] = d
	f.mu.Unlock()
	return d, nil
}

func (f *ClientFactory) restConfig(context string) (*rest.Config, error) {
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		&clientcmd.ClientConfigLoadingRules{ExplicitPath: f.kubeconfig},
		&clientcmd.ConfigOverrides{CurrentContext: context},
	).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("rest config for context %q: %w", context, err)
	}
	return cfg, nil
}
