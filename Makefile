IMAGE      ?= kaa1bhairav/ha-controller
TAG        ?= latest
KUBECONFIG ?= /Users/yesveer/Downloads/Yesveer-Devops/Cilium Mesh\ Cluster/kubeconfig.yaml
NAMESPACE  ?= keycloak

POSTGRES_CHART_SRC ?= ../ha-ring-helm/postgres-chart
STANDBY_VALUES_SRC ?= ../../postgres-deploy/values-cluster2.yaml

.PHONY: setup build image push rollout deploy clean

# Copy chart + values, then tidy Go deps — run once before first build.
setup:
	@echo "Copying postgres chart..."
	cp -r $(POSTGRES_CHART_SRC) ./postgres-chart
	@echo "Copying standby values..."
	cp $(STANDBY_VALUES_SRC) ./values-standby.yaml
	go mod tidy && go mod download
	@echo "Setup complete. Edit helm/values.yaml, then run: make push rollout"

build:
	CGO_ENABLED=0 go build -o bin/ha-controller ./cmd/

# Build for linux/amd64 (cluster nodes are x86_64)
image:
	docker buildx build --platform linux/amd64 -t $(IMAGE):$(TAG) --load .

# Build + push amd64 image to Docker Hub in one step
push:
	docker buildx build --platform linux/amd64 -t $(IMAGE):$(TAG) --push .

# Restart pods on both clusters so they pull the new image
rollout:
	kubectl --kubeconfig "$(KUBECONFIG)" --context kubernetes-admin@kubernetes-1 rollout restart deployment/ha-controller -n $(NAMESPACE)
	kubectl --kubeconfig "$(KUBECONFIG)" --context kubernetes-admin@kubernetes-2 rollout restart deployment/ha-controller -n $(NAMESPACE)
	kubectl --kubeconfig "$(KUBECONFIG)" --context kubernetes-admin@kubernetes-1 rollout status deployment/ha-controller -n $(NAMESPACE) --timeout=5m
	kubectl --kubeconfig "$(KUBECONFIG)" --context kubernetes-admin@kubernetes-2 rollout status deployment/ha-controller -n $(NAMESPACE) --timeout=5m

# Full first-time install via helm
deploy:
	bash helm/deploy.sh

clean:
	rm -rf bin/ postgres-chart/ values-standby.yaml
