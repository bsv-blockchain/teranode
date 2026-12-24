package servicemanager

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/jsontext"
	"golang.org/x/sync/errgroup"
)

type serviceWrapper struct {
	name     string
	instance Service
	index    int
	readyCh  chan struct{}
}

// DefaultStopTimeout is the per-service graceful Stop() timeout used during
// shutdown when none is configured. It must be comfortably long enough for the
// slowest Stop() — Kafka producer flushes and go-batcher drains — to complete,
// so it is deliberately well above the previous 5s. Override via
// ServiceManager.StopTimeout (the daemon sets it from
// settings.ServiceManagerStopTimeout).
const DefaultStopTimeout = 30 * time.Second

var (
	once      sync.Once
	mu        sync.RWMutex
	listeners []string
)

// ServiceManager manages the lifecycle and dependencies of multiple services,
// providing coordinated startup, shutdown, and signal handling capabilities.
type ServiceManager struct {
	services              []serviceWrapper
	dependencyChannelsMux sync.Mutex
	dependencyChannels    []chan bool
	logger                ulogger.Logger
	Ctx                   context.Context
	cancelFunc            context.CancelFunc
	g                     *errgroup.Group
	// StopTimeout bounds each service's graceful Stop() during shutdown.
	// Defaults to DefaultStopTimeout in NewServiceManager; the daemon overrides
	// it from settings.ServiceManagerStopTimeout.
	StopTimeout time.Duration
	// killed is set by Kill; Wait then skips every service's Stop().
	killed atomic.Bool
	// statusClient       status.ClientI
}

// NewServiceManager creates a new service manager with the provided context and logger.
// It sets up signal handling for SIGINT and SIGTERM to trigger graceful shutdown,
// and initializes an HTTP handler for the /services endpoint to expose listener information.
func NewServiceManager(ctx context.Context, logger ulogger.Logger) *ServiceManager {
	ctx, cancelFunc := context.WithCancel(ctx)
	g, ctx := errgroup.WithContext(ctx)

	sm := &ServiceManager{
		services:    make([]serviceWrapper, 0),
		logger:      logger,
		Ctx:         ctx,
		cancelFunc:  cancelFunc,
		g:           g,
		StopTimeout: DefaultStopTimeout,
		// statusClient: statusClient,
	}

	go func() {
		sigs := make(chan os.Signal, 1)
		signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)

		<-sigs
		sm.logger.Infof("🟠 Received shutdown signal. Stopping services...")
		sm.cancelFunc()
	}()

	once.Do(func() {
		http.HandleFunc("/services", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")

			_ = json.NewEncoder(w).Encode(GetListenerInfos())
		})
	})

	return sm
}

// GetService retrieves a service instance by its name.
// If the service is not found, it returns an error.
//
// Parameters:
//   - serviceName: The name of the service to retrieve.
//
// Returns:
//   - Service: The service instance if found.
//   - error: An error if the service is not found.
func (sm *ServiceManager) GetService(serviceName string) (Service, error) {
	for _, service := range sm.services {
		if service.name == serviceName {
			return service.instance, nil
		}
	}

	return nil, errors.NewServiceError("service %s not found", serviceName)
}

// AddListenerInfo adds a listener name to the global listeners list in a thread-safe manner.
// This function is used to track active listeners for monitoring and debugging purposes.
func AddListenerInfo(name string) {
	mu.Lock()
	defer mu.Unlock()

	listeners = append(listeners, name)
}

// GetListenerInfos returns a sorted copy of all registered listener names.
// This function provides thread-safe access to the listeners list and ensures
// the returned slice is sorted alphabetically for consistent output.
func GetListenerInfos() []string {
	mu.RLock()
	defer mu.RUnlock()

	// Sort the listeners
	sortedListeners := make([]string, len(listeners))
	copy(sortedListeners, listeners)
	sort.Strings(sortedListeners)

	return sortedListeners
}

// ResetContext creates a new context and cancel function for the service manager,
// replacing the existing ones. This is useful for reinitializing the manager
// after a previous shutdown or for testing scenarios.
func (sm *ServiceManager) ResetContext() error {
	sm.Ctx, sm.cancelFunc = context.WithCancel(context.Background())

	return nil
}

// AddService adds a service to the manager with the given name.
// It initializes the service, sets up dependency channels for ordered startup,
// and starts the service in a goroutine. Services are started sequentially
// based on their registration order, with each service waiting for the previous one.
func (sm *ServiceManager) AddService(name string, service Service) error {
	sm.dependencyChannelsMux.Lock()
	sm.dependencyChannels = append(sm.dependencyChannels, make(chan bool))

	sw := serviceWrapper{
		name:     name,
		instance: service,
		index:    len(sm.dependencyChannels) - 1,
		readyCh:  make(chan struct{}, 1),
	}

	sm.dependencyChannelsMux.Unlock()

	sm.services = append(sm.services, sw)

	sm.logger.Infof("⚪️ Initializing service %s...", name)

	if err := service.Init(sm.Ctx); err != nil {
		return err
	}

	sm.logger.Infof("🟢 Starting service %s...", name)

	sm.g.Go(func() error {
		ctx := sm.Ctx

		if sw.index > 0 {
			sm.dependencyChannelsMux.Lock()
			channel := sm.dependencyChannels[sw.index-1]
			sm.dependencyChannelsMux.Unlock()

			if err := sm.waitForPreviousServiceToStart(sw, channel); err != nil {
				return err
			}
		}

		sm.dependencyChannelsMux.Lock()
		close(sm.dependencyChannels[sw.index])
		sm.dependencyChannelsMux.Unlock()

		if err := service.Start(ctx, sw.readyCh); err != nil {
			// A service that returns because its own context was cancelled
			// (a signal, ForceShutdown, a cancelled parent context, or the
			// errgroup after another service failed) has stopped cleanly.
			// This must be decided here, before the error reaches the
			// errgroup: returning it cancels ctx, so any later check would
			// see a cancelled context whatever the cause. A cancellation
			// that arrives while ctx is still live, such as a gRPC
			// codes.Canceled from a remote service that is stopping (which
			// the project errors.Is matches against context.Canceled), is a
			// failure.
			if ctx.Err() != nil && errors.Is(err, context.Canceled) {
				sm.logger.Infof("[%s] Service stopped: %v", name, err)
				return nil
			}

			sm.logger.Errorf("Error from service start %s: %v", name, err)

			return err
		}

		return nil
	})

	return nil
}

// WaitForServiceToBeReady blocks until all registered services signal they are ready.
// It launches a goroutine for each service to wait on its ready channel and
// uses a WaitGroup to ensure all services are ready before returning.
func (sm *ServiceManager) WaitForServiceToBeReady() {
	var wg sync.WaitGroup

	for _, service := range sm.services {
		wg.Add(1)
		go func(s serviceWrapper) {
			defer wg.Done()
			<-s.readyCh
			sm.logger.Infof("🟢 Service %s is ready", s.name)
		}(service)
	}

	wg.Wait()
}

// ServicesNotReady returns a list of service names that are not yet ready.
// It performs a non-blocking check on each service's ready channel to determine
// which services haven't signaled readiness yet.
func (sm *ServiceManager) ServicesNotReady() []string {
	var notReadyServices []string

	for _, service := range sm.services {
		select {
		case _, ok := <-service.readyCh:
			if ok {
				notReadyServices = append(notReadyServices, service.name)
			}
		default:
			// Service is not ready
			notReadyServices = append(notReadyServices, service.name)
		}
	}

	return notReadyServices
}

// waitForPreviousServiceToStart waits for the previous service in the dependency chain
// to signal it has started. It implements a timeout mechanism (5 seconds) to prevent
// indefinite blocking if a service fails to start properly.
func (sm *ServiceManager) waitForPreviousServiceToStart(sw serviceWrapper, channel chan bool) error {
	timer := time.NewTimer(5 * time.Second)

	// Wait for previous service to start
	select {
	case <-channel:
		// Previous service has started
		return nil
	case <-timer.C:
		return errors.NewServiceError("%s (index %d) timed out waiting for previous service to start", sw.name, sw.index)
	}
}

// ForceShutdown triggers an immediate shutdown of all services by calling
// the context cancel function. This bypasses graceful shutdown procedures
// and should be used only in emergency situations.
func (sm *ServiceManager) ForceShutdown() {
	sm.cancelFunc()
}

// Kill cancels the services' context like ForceShutdown, but Wait then skips
// every service's Stop(), so no graceful shutdown work (Kafka flushes, batcher
// drains) runs. It lets the test daemon emulate a process crash in-process.
func (sm *ServiceManager) Kill() {
	sm.killed.Store(true)
	sm.cancelFunc()
}

// Wait starts all services and waits for them to complete or error.
// If any service errors, all other services are stopped gracefully and the error is returned.
func (sm *ServiceManager) Wait() error {
	// Wait for all services to complete or error
	// A service that stopped because its context was cancelled returns nil
	// from its errgroup worker (see AddService), so any error here is a real
	// failure, including a cancellation that did not come from this process.
	err := sm.g.Wait()
	if err != nil {
		sm.logger.Errorf("Received error: %v", err)
	}

	if sm.killed.Load() {
		sm.logger.Warnf("🛑 Services killed, skipping graceful stop")

		if errors.Is(err, context.Canceled) {
			err = nil
		}

		return err
	}

	// Per-service Stop() timeout; configurable (default DefaultStopTimeout)
	// and long enough for Kafka flushes and batcher drains.
	stopTimeout := sm.StopTimeout
	if stopTimeout <= 0 {
		stopTimeout = DefaultStopTimeout
	}

	// Aggregate Stop() failures separately from the original Wait error so a
	// failed Stop() is surfaced to the caller while still attempting every
	// remaining service's Stop() (one failure must not skip the rest).
	var stopErrs []error

	for i := len(sm.services) - 1; i >= 0; i-- {
		service := sm.services[i]

		stopCtx, stopCancel := context.WithTimeout(context.Background(), stopTimeout)

		sm.logger.Infof("🟠 Stopping service %s...", service.name)

		if stopErr := service.instance.Stop(stopCtx); stopErr != nil {
			sm.logger.Errorf("[%s] Failed to stop service: %v", service.name, stopErr)
			stopErrs = append(stopErrs, errors.NewServiceError("failed to stop service %s", service.name, stopErr))
		} else {
			sm.logger.Infof("[%s] Service stopped gracefully", service.name)
		}

		stopCancel()
	}

	sm.logger.Infof("🛑 All services stopped.")

	// Combine the original Wait error (if any) with any Stop() failures using
	// the PROJECT errors.Join (the repo's depguard lint forbids importing the
	// stdlib errors package outside the project errors package, so stdlib
	// errors.Join is not an option here). The original err is passed FIRST:
	// when it is a project *Error, errors.Join chains the Stop errors into its
	// wrapped chain and errors.Is walks that chain, so errors.Is matches BOTH
	// the original Wait error and each (project) Stop error. The Stop errors are
	// already project errors (errors.NewServiceError below). Tradeoff: identity
	// is preserved for project errors — the type teranode services return; a
	// non-project original error degrades to text-only joining.
	allErrs := make([]error, 0, len(stopErrs)+1)
	if err != nil {
		allErrs = append(allErrs, err)
	}

	allErrs = append(allErrs, stopErrs...)

	return errors.Join(allErrs...) // nil when there are no errors
}

// HealthHandler aggregates health status from all registered services and returns
// an overall health status code, JSON response, and error. It checks each service's
// health and returns HTTP 503 if any service is unhealthy, otherwise HTTP 200.
// The JSON response includes individual service health details.
func (sm *ServiceManager) HealthHandler(ctx context.Context, checkLiveness bool) (int, string, error) {
	overallStatus := http.StatusOK
	msgs := make([]string, 0, len(sm.services))

	for _, service := range sm.services {
		status, details, err := service.instance.Health(ctx, checkLiveness)

		if err != nil || status != http.StatusOK {
			overallStatus = http.StatusServiceUnavailable
		}

		if !json.Valid([]byte(details)) {
			details = fmt.Sprintf(`{"message": %s}`, jsontext.Quote(details))
		}

		jsonStr := fmt.Sprintf(`{"service": %s,"status": "%d","dependencies": [%s]}`, jsontext.Quote(service.name), status, details)

		msgs = append(msgs, jsonStr)
	}

	jsonStr := fmt.Sprintf(`{"status": "%d", "services": [%s]}`, overallStatus, strings.Join(msgs, ",\n"))

	var jsonFormatted bytes.Buffer

	err := json.Indent(&jsonFormatted, []byte(jsonStr), "", "  ")
	if err == nil {
		jsonStr = jsonFormatted.String()
	}

	return overallStatus, jsonStr, nil
}
