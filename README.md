# k8s-autohealer

A Kubernetes operator that automatically detects and heals unhealthy pods. When a pod enters a failed state, crashes repeatedly, or stays unready beyond a configurable threshold, k8s-autohealer captures debug information and deletes the pod so the scheduler can reschedule it.

## Features

- **Automatic pod healing**: Detects CrashLoopBackOff, PodFailed, and prolonged unready states
- **Debug capture**: Saves pod logs, events, and status before deletion for later analysis
- **Cooldown periods**: Prevents thrashing by enforcing minimum time between heals
- **Configurable thresholds**: Tune failure count, concurrency, and namespace scope
- **Graceful shutdown**: Responds to SIGTERM/SIGINT for clean operator lifecycle

## Quick Start

### Prerequisites

- Kubernetes 1.24+ cluster
- kubectl configured with cluster access
- Go 1.21+ (for building from source)

### Build

```bash
go build -o k8s-autohealer .
```

### Run

```bash
# Using default config ($HOME/.kube/config)
./k8s-autohealer

# Custom kubeconfig
KUBECONFIG=/path/to/config ./k8s-autohealer

# Watch specific namespace only
AUTOHEALER_NAMESPACE=production ./k8s-autohealer

# Limit concurrent heals
AUTOHEALER_MAX_CONCURRENT=3 ./k8s-autohealer
```

### Deploy to Cluster

```bash
kubectl apply -f manifests/deployment.yaml
kubectl apply -f manifests/rbac.yaml
```

## Configuration

| Environment Variable | Default | Description |
|---|---|---|
| `KUBECONFIG` | `~/.kube/config` | Path to kubeconfig file |
| `AUTOHEALER_NAMESPACE` | `""` (all) | Namespace to watch |
| `AUTOHEALER_MAX_CONCURRENT` | `5` | Max parallel heal operations |

## How It Works

1. **Watch**: Uses Kubernetes informers to watch pod state changes
2. **Detect**: Checks for CrashLoopBackOff, PodFailed, or prolonged unready states
3. **Capture**: Saves debug info (logs, events, status) to `/tmp/autohealer-debug-*.json`
4. **Heal**: Deletes the unhealthy pod with zero grace period for immediate rescheduling
5. **Cooldown**: Enforces a 5-minute cooldown per pod to prevent thrashing

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    k8s-autohealer                            │
│                                                              │
│  ┌──────────┐   ┌──────────┐   ┌───────────┐   ┌─────────┐  │
│  │ Informer │──▶│ Queue    │──▶│ Worker    │──▶│ Healer  │  │
│  │ (watch)  │   │ (rate    │   │ (process) │   │ (delete)│  │
│  │          │   │ limited) │   │           │   │         │  │
│  └──────────┘   └──────────┘   └───────────┘   └─────────┘  │
│       │                                      │               │
│       ▼                                      ▼               │
│  ┌──────────┐                           ┌──────────┐         │
│  │ Cache    │                           │ Debug    │         │
│  │ (shared) │                           │ Capture  │         │
│  └──────────┘                           └──────────┘         │
└─────────────────────────────────────────────────────────────┘
```

## License

MIT
