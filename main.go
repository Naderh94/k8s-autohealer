package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/workqueue"
)

// AutoHealerConfig defines the configuration for the autohealer operator.
type AutoHealerConfig struct {
	// Namespace to watch (empty means all namespaces)
	Namespace string `yaml:"namespace"`
	// MaxConcurrentHeals limits how many heals can run simultaneously
	MaxConcurrentHeals int `yaml:"max_concurrent_heals"`
	// UnhealthyThreshold is the number of consecutive failures before triggering a heal
	UnhealthyThreshold int `yaml:"unhealthy_threshold"`
	// CooldownPeriod is the minimum time between heals for the same pod
	CooldownPeriod time.Duration `yaml:"cooldown_period"`
	// DebugCapture controls whether to capture debug info before deleting a pod
	DebugCapture bool `yaml:"debug_capture"`
}

// DefaultConfig returns a sensible default configuration.
func DefaultConfig() *AutoHealerConfig {
	return &AutoHealerConfig{
		MaxConcurrentHeals: 5,
		UnhealthyThreshold: 3,
		CooldownPeriod:     5 * time.Minute,
		DebugCapture:       true,
	}
}

// AutoHealer is the core operator that watches for unhealthy pods and heals them.
type AutoHealer struct {
	clientset  *kubernetes.Clientset
	informer   cache.SharedIndexInformer
	queue      workqueue.RateLimitingInterface
	config     *AutoHealerConfig
	failures   map[string]int          // pod key -> failure count
	cooldowns  map[string]time.Time    // pod key -> last heal time
	stopCh     <-chan struct{}
}

// NewAutoHealer creates a new AutoHealer instance.
func NewAutoHealer(kubeconfig string, config *AutoHealerConfig) (*AutoHealer, error) {
	cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("building kubeconfig: %w", err)
	}

	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("creating clientset: %w", err)
	}

	factory := informers.NewSharedInformerFactoryWithOptions(
		clientset,
		30*time.Second,
		informers.WithNamespace(config.Namespace),
	)
	podInformer := factory.Core().V1().Pods().Informer()

	queue := workqueue.NewRateLimitingQueue(workqueue.DefaultControllerRateLimiter())

	ah := &AutoHealer{
		clientset: clientset,
		informer:  podInformer,
		queue:     queue,
		config:    config,
		failures:  make(map[string]int),
		cooldowns: make(map[string]time.Time),
	}

	// Set up event handlers
	_, err = podInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		UpdateFunc: ah.handleUpdate,
		DeleteFunc: ah.handleDelete,
	})
	if err != nil {
		return nil, fmt.Errorf("adding event handler: %w", err)
	}

	return ah, nil
}

func (ah *AutoHealer) handleUpdate(oldObj, newObj interface{}) {
	newPod, ok := newObj.(*corev1.Pod)
	if !ok {
		return
	}

	if ah.isUnhealthy(newPod) {
		key, err := cache.MetaNamespaceKeyFunc(newObj)
		if err != nil {
			runtime.HandleError(err)
			return
		}
		ah.queue.Add(key)
	}
}

func (ah *AutoHealer) handleDelete(obj interface{}) {
	key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
	if err != nil {
		runtime.HandleError(err)
		return
	}
	delete(ah.failures, key)
	delete(ah.cooldowns, key)
}

// isUnhealthy checks if a pod is in an unhealthy state.
func (ah *AutoHealer) isUnhealthy(pod *corev1.Pod) bool {
	// Check if pod is in a failed state
	if pod.Status.Phase == corev1.PodFailed {
		return true
	}

	// Check for containers in CrashLoopBackOff
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.RestartCount > int32(ah.config.UnhealthyThreshold) {
			if cs.State.Waiting != nil && cs.State.Waiting.Reason == "CrashLoopBackOff" {
				return true
			}
		}
	}

	// Check readiness
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady && condition.Status != corev1.ConditionTrue {
			// Only mark unhealthy if the pod has been running for a while
			if pod.Status.StartTime != nil &&
				time.Since(pod.Status.StartTime.Time) > 5*time.Minute {
				return true
			}
		}
	}

	return false
}

// Run starts the autohealer operator.
func (ah *AutoHealer) Run(stopCh <-chan struct{}) error {
	defer runtime.HandleCrash()
	defer ah.queue.ShutDown()

	log.Printf("Starting k8s-autohealer operator")
	log.Printf("Watching namespace: %q", ah.config.Namespace)
	log.Printf("Max concurrent heals: %d", ah.config.MaxConcurrentHeals)
	log.Printf("Unhealthy threshold: %d", ah.config.UnhealthyThreshold)
	log.Printf("Cooldown period: %s", ah.config.CooldownPeriod)

	go ah.informer.Run(stopCh)

	if !cache.WaitForCacheSync(stopCh, ah.informer.HasSynced) {
		return fmt.Errorf("timed out waiting for cache sync")
	}

	log.Printf("Cache synced, starting heal workers")

	for i := 0; i < ah.config.MaxConcurrentHeals; i++ {
		go wait.Until(ah.runWorker, time.Second, stopCh)
	}

	<-stopCh
	log.Printf("Shutting down k8s-autohealer operator")
	return nil
}

func (ah *AutoHealer) runWorker() {
	for ah.processNextItem() {
	}
}

func (ah *AutoHealer) processNextItem() bool {
	key, quit := ah.queue.Get()
	if quit {
		return false
	}
	defer ah.queue.Done(key)

	err := ah.syncHandler(key.(string))
	ah.handleErr(err, key)
	return true
}

func (ah *AutoHealer) syncHandler(key string) error {
	// Check cooldown
	if lastHeal, ok := ah.cooldowns[key]; ok {
		if time.Since(lastHeal) < ah.config.CooldownPeriod {
			log.Printf("Pod %q in cooldown, skipping", key)
			return nil
		}
	}

	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		return fmt.Errorf("invalid key %q: %w", key, err)
	}

	pod, err := ah.clientset.CoreV1().Pods(namespace).Get(
		context.TODO(), name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("getting pod: %w", err)
	}

	if !ah.isUnhealthy(pod) {
		ah.failures[key] = 0
		return nil
	}

	// Capture debug info if configured
	if ah.config.DebugCapture {
		if err := ah.captureDebugInfo(pod); err != nil {
			log.Printf("Failed to capture debug info for %s: %v", key, err)
		}
	}

	// Delete the unhealthy pod to trigger rescheduling
	log.Printf("Deleting unhealthy pod %s in namespace %s (restarts: %d)",
		name, namespace, pod.Status.ContainerStatuses[0].RestartCount)

	err = ah.clientset.CoreV1().Pods(namespace).Delete(
		context.TODO(), name, metav1.DeleteOptions{
			GracePeriodSeconds: ptrInt64(0), // immediate deletion
		})
	if err != nil {
		return fmt.Errorf("deleting pod: %w", err)
	}

	ah.failures[key] = 0
	ah.cooldowns[key] = time.Now()

	log.Printf("Successfully healed pod %s/%s", namespace, name)
	return nil
}

func (ah *AutoHealer) captureDebugInfo(pod *corev1.Pod) error {
	// Capture pod logs for debugging
	req := ah.clientset.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{
		TailLines: ptrInt64(100),
	})
	logs, err := req.DoRaw(context.TODO())
	if err != nil {
		return fmt.Errorf("getting pod logs: %w", err)
	}

	// In production, send these to a debug store or alerting system
	debugInfo := map[string]interface{}{
		"pod":       pod.Name,
		"namespace": pod.Namespace,
		"phase":     pod.Status.Phase,
		"reason":    pod.Status.Reason,
		"message":   pod.Status.Message,
		"logs":      string(logs),
		"events":    pod.Status.Conditions,
		"timestamp": time.Now().UTC().Format(time.RFC3339),
	}

	data, err := json.MarshalIndent(debugInfo, "", "  ")
	if err != nil {
		return err
	}

	// Write debug info to a local file for later review
	filename := fmt.Sprintf("/tmp/autohealer-debug-%s-%s.json", pod.Namespace, pod.Name)
	return os.WriteFile(filename, data, 0644)
}

func (ah *AutoHealer) handleErr(err error, key interface{}) {
	if err == nil {
		ah.queue.Forget(key)
		return
	}

	if ah.queue.NumRequeues(key) < 5 {
		log.Printf("Error processing %s: %v", key, err)
		ah.queue.AddRateLimited(key)
		return
	}

	ah.queue.Forget(key)
	runtime.HandleError(err)
	log.Printf("Dropping %s out of the queue: %v", key, err)
}

func ptrInt64(v int64) *int64 {
	return &v
}

func main() {
	kubeconfig := os.Getenv("KUBECONFIG")
	if kubeconfig == "" {
		kubeconfig = os.ExpandEnv("$HOME/.kube/config")
	}

	config := DefaultConfig()

	// Override with env vars if set
	if ns := os.Getenv("AUTOHEALER_NAMESPACE"); ns != "" {
		config.Namespace = ns
	}
	if max := os.Getenv("AUTOHEALER_MAX_CONCURRENT"); max != "" {
		fmt.Sscanf(max, "%d", &config.MaxConcurrentHeals)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()

	ah, err := NewAutoHealer(kubeconfig, config)
	if err != nil {
		log.Fatalf("Failed to create autohealer: %v", err)
	}

	if err := ah.Run(ctx.Done()); err != nil {
		log.Fatalf("Autohealer failed: %v", err)
	}
}
