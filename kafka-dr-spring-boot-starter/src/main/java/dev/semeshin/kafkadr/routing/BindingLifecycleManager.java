package dev.semeshin.kafkadr.routing;

import dev.semeshin.kafkadr.config.ClusterTopology;
import dev.semeshin.kafkadr.config.KafkaClusterProperties;
import dev.semeshin.kafkadr.config.StartupClusterState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.cloud.stream.binder.Binding;
import org.springframework.cloud.stream.binder.BindingCreatedEvent;
import org.springframework.cloud.stream.binding.BindingsLifecycleController;
import org.springframework.cloud.stream.binding.BindingsLifecycleController.State;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.event.EventListener;
import org.springframework.core.annotation.Order;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Moves the consumer (input) bindings of a cluster group to its new active cluster on a
 * switch. Supports both startup-initialized and late-initialized clusters.
 *
 * <p>Producer bindings need nothing here: {@code ResilientProducer} names the target
 * cluster on every send, and StreamBridge caches one output channel per binder and
 * binding, so a switch simply starts using another cache entry.
 *
 * <p>Everything here touches the bindings of one cluster, and so of one cluster group, and is
 * serialized per group: a switch of one group never waits for another group's containers to
 * stop, while within a group a pause by the dependency guard never interleaves with a switch.
 * A cluster initialized late is started through {@link #startLateInitializedIfActive} under the
 * same monitor, against the cluster this manager last switched its group to — never against a
 * read of the active cluster that a switch can overtake.
 *
 * <p>Once the application begins to stop, no binding is started any more: a switch still queued
 * on a group's events thread, or a binding created late, would otherwise start consuming while
 * the context closes — late bindings are not even unbound by the binding service.
 */
@ConditionalOnProperty(name = "kafka-dr.enabled", havingValue = "true")
@Component
public class BindingLifecycleManager implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(BindingLifecycleManager.class);

    /** Listener order of {@link #onClusterSwitched}; later listeners see the bindings moved. */
    public static final int SWITCH_ORDER = 0;

    /**
     * Stops before Spring Cloud Stream's input bindings ({@code DEFAULT_PHASE - 3000}) and after
     * the health checker ({@code DEFAULT_PHASE}), so no switch starts what is being shut down.
     */
    public static final int PHASE = SmartLifecycle.DEFAULT_PHASE - 2000;

    private final BindingsLifecycleController bindingsController;
    private final StartupClusterState startupState;
    private final LateBindingInitializer lateBindingInitializer;
    private final ClusterTopology topology;
    private final Map<String, List<String>> inputBindingsByCluster;
    /** Cluster id of every input binding — the reverse of {@link #inputBindingsByCluster}. */
    private final Map<String, String> clusterByInputBinding = new HashMap<>();
    /** Whose election decides whether a binding created late should run; absent outside Spring. */
    private final ObjectProvider<ActiveClusterManager> clusterManager;
    private final Set<String> startupClusters;
    /** Diagnostic logging switch — see {@code kafka-dr.debug.enable}. */
    private final boolean debugEnabled;
    /**
     * One monitor per cluster group. Reentrant like the method-level lock it replaces: starting a
     * late-initialized cluster's bindings within a switch may publish a binding-created event on
     * the same thread.
     */
    private final Map<String, Object> groupLocks;
    /** For a cluster id the topology does not know; every method logs and returns for one anyway. */
    private final Object unknownClusterLock = new Object();
    /**
     * Per group, the cluster the last switch moved the bindings to — the one whose bindings run.
     * Written under the group's monitor; absent before the group's initial election.
     */
    private final Map<String, String> startedClusterByGroup = new ConcurrentHashMap<>();
    private volatile boolean running;
    /** Set when the application begins to stop; no binding is started after that. */
    private volatile boolean closing;

    /** Resolves the topology itself — for use outside a Spring context. */
    public BindingLifecycleManager(BindingsLifecycleController bindingsController,
                                   KafkaClusterProperties properties,
                                   StartupClusterState startupState,
                                   LateBindingInitializer lateBindingInitializer) {
        this(bindingsController, properties, properties.topology(), startupState, lateBindingInitializer);
    }

    public BindingLifecycleManager(BindingsLifecycleController bindingsController,
                                   KafkaClusterProperties properties,
                                   ClusterTopology topology,
                                   StartupClusterState startupState,
                                   LateBindingInitializer lateBindingInitializer) {
        this(bindingsController, properties, topology, startupState, lateBindingInitializer, null);
    }

    @Autowired
    public BindingLifecycleManager(BindingsLifecycleController bindingsController,
                                   KafkaClusterProperties properties,
                                   ClusterTopology topology,
                                   StartupClusterState startupState,
                                   LateBindingInitializer lateBindingInitializer,
                                   ObjectProvider<ActiveClusterManager> clusterManager) {
        this.clusterManager = clusterManager;
        this.bindingsController = bindingsController;
        this.startupState = startupState;
        this.lateBindingInitializer = lateBindingInitializer;
        this.debugEnabled = properties.getDebug().isEnable();
        this.startupClusters = Set.copyOf(startupState.getInitializedClusters());
        this.topology = topology;
        this.groupLocks = topology.groups().stream()
                .collect(Collectors.toUnmodifiableMap(ClusterTopology.Group::name, group -> new Object()));
        this.inputBindingsByCluster = buildInputBindingIndex(topology);
        inputBindingsByCluster.forEach((cluster, bindings) -> bindings.forEach(b -> clusterByInputBinding.put(b, cluster)));
        log.info("Input bindings by cluster: {}", inputBindingsByCluster);
    }

    /**
     * Every input binding a binder creates. Normally the controller knows each by name; one that
     * Spring Cloud Stream created after startup — its topic was missing then, and the binding
     * service retried until it appeared — it does not: the binding service keeps a placeholder
     * under the topic's name that passes on nothing but {@code unbind}. For such a binding this
     * is the only handle to start, stop, pause or resume it.
     */
    private final Map<String, Binding<?>> createdBindings = new ConcurrentHashMap<>();

    /**
     * Records the binding, and starts it when it arrives late on the active cluster of an elected
     * group: like every DR binding it is created stopped, and the switch that would have started
     * it happened long ago — it would stay idle until a restart.
     */
    @EventListener
    public void onBindingCreated(BindingCreatedEvent event) {
        if (!(event.getSource() instanceof Binding<?> binding) || !binding.isInput()) {
            return;
        }
        String cluster = clusterByInputBinding.get(binding.getBindingName());
        // Late-initialized clusters start their own bindings, see LateBindingInitializer.
        if (cluster == null || !startupClusters.contains(cluster)) {
            return;
        }
        synchronized (lockOf(cluster)) {
            recordCreated(binding, cluster);
        }
    }

    /**
     * Starts the bindings of a cluster initialized late if it is the one its group's bindings were
     * last switched to. Under the group's monitor, so a switch is either complete — and decided
     * against — or has not begun, and then starts the bindings itself.
     *
     * @return whether the bindings were started
     */
    public boolean startLateInitializedIfActive(String cluster) {
        ClusterTopology.Group group = topology.groupOfCluster(cluster);
        if (group == null) {
            return false;
        }
        synchronized (lockOf(cluster)) {
            if (closing || !cluster.equals(startedClusterByGroup.get(group.name()))) {
                return false;
            }
            lateBindingInitializer.startBindings(cluster);
            return true;
        }
    }

    private void recordCreated(Binding<?> binding, String cluster) {
        createdBindings.put(binding.getBindingName(), binding);
        ActiveClusterManager manager = clusterManager == null ? null : clusterManager.getIfAvailable();
        if (manager == null) {
            return;
        }
        String group = topology.groupOfCluster(cluster).name();
        // Before the initial election nothing runs yet; the election's switch starts it. On a
        // standby, the switch that makes it active will — through the record above.
        if (closing || !manager.hasHealthyCluster(group) || !cluster.equals(manager.getActiveCluster(group))
                || bindingsController.queryState(binding.getBindingName()).size() > 0) {
            return;
        }
        try {
            binding.start();
            log.info("[{}] Started binding created after startup: {}", cluster, binding.getBindingName());
        } catch (Exception e) {
            if (debugEnabled) {
                log.error("[{}] Failed to start late-created binding '{}'", cluster, binding.getBindingName(), e);
            } else {
                log.error("[{}] Failed to start late-created binding '{}': {}", cluster, binding.getBindingName(),
                        e.getMessage());
            }
        }
    }

    /**
     * Changes one binding of a startup-initialized cluster: through the controller, or — for a
     * binding created after startup, which the controller cannot find — through the binding
     * itself.
     */
    private void changeState(String binding, State state) {
        Binding<?> created = createdBindings.get(binding);
        if (created == null || !bindingsController.queryState(binding).isEmpty()) {
            bindingsController.changeState(binding, state);
            return;
        }
        switch (state) {
            case STARTED -> created.start();
            case STOPPED -> created.stop();
            case PAUSED -> created.pause();
            case RESUMED -> created.resume();
            default -> bindingsController.changeState(binding, state);
        }
    }

    /** Whether the binding exists — known to the controller, or created after startup. */
    private boolean exists(String binding) {
        return !bindingsController.queryState(binding).isEmpty() || createdBindings.containsKey(binding);
    }

    /**
     * Runs before every other listener of the switch, so that anything reacting to it — the
     * dependency guard pausing a consumer, for one — finds the new cluster's bindings started.
     */
    @EventListener
    @Order(SWITCH_ORDER)
    public void onClusterSwitched(ClusterSwitchedEvent event) {
        String previous = event.getPreviousCluster();
        String next = event.getNewCluster();

        // Both clusters belong to the event's group.
        synchronized (lockOf(next)) {
            log.info("DR_EVENT [{}] -> [{}] Switching bindings", previous, next);

            ClusterTopology.Group group = topology.groupOfCluster(next);
            if (group != null) {
                startedClusterByGroup.put(group.name(), next);
            }
            stopInputBindings(previous);
            if (closing) {
                log.info("DR_EVENT [{}] Application stopping — bindings not started", next);
                return;
            }
            startInputBindings(next);
        }
    }

    // --- lifecycle ------------------------------------------------------------------

    @Override
    public void start() {
        closing = false;
        running = true;
    }

    /**
     * From here on nothing is started. Under each group's monitor — so a switch in progress
     * finishes first — the bindings of every cluster initialized late are stopped: the binding
     * service stops only the bindings it created at startup, and nothing else would stop these,
     * so a group running on such a cluster would keep consuming while the context closes.
     */
    @Override
    public void stop() {
        closing = true;
        for (ClusterTopology.Group group : topology.groups()) {
            synchronized (groupLocks.get(group.name())) {
                for (ClusterTopology.ClusterRef ref : group.clusters()) {
                    if (!startupClusters.contains(ref.id()) && startupState.isInitialized(ref.id())) {
                        stopLateBindingsQuietly(ref.id());
                    }
                }
            }
        }
        running = false;
    }

    private void stopLateBindingsQuietly(String cluster) {
        try {
            lateBindingInitializer.stopBindings(cluster);
        } catch (Exception e) {
            // One cluster failing to stop must not keep the others running.
            log.warn("[{}] Failed to stop late bindings on shutdown: {}", cluster, e.getMessage());
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return PHASE;
    }

    private Object lockOf(String cluster) {
        ClusterTopology.Group group = cluster == null ? null : topology.groupOfCluster(cluster);
        return group == null ? unknownClusterLock : groupLocks.get(group.name());
    }

    private void stopInputBindings(String cluster) {
        if (startupClusters.contains(cluster)) {
            // Startup-initialized: use BindingsLifecycleController
            for (String binding : inputBindingsByCluster.getOrDefault(cluster, List.of())) {
                try {
                    changeState(binding, State.STOPPED);
                    log.info("[{}] Stopped binding: {}", cluster, binding);
                } catch (Exception e) {
                    if (debugEnabled) {
                        log.error("[{}] Failed to stop binding '{}'", cluster, binding, e);
                    } else {
                        log.error("[{}] Failed to stop binding '{}': {}", cluster, binding, e.getMessage());
                    }
                }
            }
        } else if (startupState.isInitialized(cluster)) {
            // Late-initialized: use LateBindingInitializer
            lateBindingInitializer.stopBindings(cluster);
        }
    }

    private void startInputBindings(String cluster) {
        if (!startupState.isInitialized(cluster)) {
            log.warn("[{}] Not yet initialized, cannot start bindings", cluster);
            return;
        }

        if (startupClusters.contains(cluster)) {
            // Startup-initialized: use BindingsLifecycleController
            for (String binding : inputBindingsByCluster.getOrDefault(cluster, List.of())) {
                try {
                    changeState(binding, State.STARTED);
                    log.info("[{}] Started binding: {}", cluster, binding);
                } catch (Exception e) {
                    if (debugEnabled) {
                        log.error("[{}] Failed to start binding '{}'", cluster, binding, e);
                    } else {
                        log.error("[{}] Failed to start binding '{}': {}", cluster, binding, e.getMessage());
                    }
                }
            }
        } else {
            // Late-initialized: use LateBindingInitializer
            lateBindingInitializer.startBindings(cluster);
        }
    }

    /**
     * Pauses one consumer's binding on a cluster: the container stops polling but keeps its
     * partitions, so there is no rebalance and nothing to seek when it resumes.
     *
     * <p>A paused container stays paused through a stop and a later start — spring-kafka keeps
     * the request — so whoever pauses a binding must also resume it, even after it was stopped.
     *
     * @return whether a binding was actually paused; false for a late-initialized cluster whose
     *         binding does not exist yet, or when the change failed
     */
    public boolean pauseConsumer(String cluster, String consumerName) {
        return changeConsumerState(cluster, consumerName, State.PAUSED);
    }

    /**
     * Resumes a binding paused by {@link #pauseConsumer} — also a stopped one, which clears the
     * pause it would otherwise start with next time.
     */
    public boolean resumeConsumer(String cluster, String consumerName) {
        return changeConsumerState(cluster, consumerName, State.RESUMED);
    }

    private boolean changeConsumerState(String cluster, String consumerName, State state) {
        synchronized (lockOf(cluster)) {
            return changeConsumerStateUnderLock(cluster, consumerName, state);
        }
    }

    private boolean changeConsumerStateUnderLock(String cluster, String consumerName, State state) {
        ClusterTopology.ClusterRef ref = topology.findCluster(cluster);
        if (ref == null) {
            log.warn("[{}] Unknown cluster, cannot {} consumer '{}'", cluster, state, consumerName);
            return false;
        }
        String binding = ref.bindingName(consumerName);
        try {
            boolean changed;
            if (startupClusters.contains(cluster)) {
                // changeState silently does nothing for a name it does not know, so a pause it
                // "made" on a missing binding would be recorded and never retried.
                changed = exists(binding);
                if (changed) {
                    changeState(binding, state);
                }
            } else if (state == State.PAUSED) {
                changed = lateBindingInitializer.pauseBinding(binding);
            } else {
                changed = lateBindingInitializer.resumeBinding(binding);
            }
            if (changed) {
                log.info("[{}] {} binding: {}", cluster, state == State.PAUSED ? "Paused" : "Resumed", binding);
            } else {
                log.debug("[{}] Binding '{}' does not exist yet, nothing to {}", cluster, binding, state);
            }
            return changed;
        } catch (Exception e) {
            if (debugEnabled) {
                log.error("[{}] Failed to {} binding '{}'", cluster, state, binding, e);
            } else {
                log.error("[{}] Failed to {} binding '{}': {}", cluster, state, binding, e.getMessage());
            }
            return false;
        }
    }

    /** Input bindings per cluster id — only the consumers of that cluster's own group. */
    private static Map<String, List<String>> buildInputBindingIndex(ClusterTopology topology) {
        Map<String, List<String>> index = new HashMap<>();
        for (ClusterTopology.Group group : topology.groups()) {
            for (ClusterTopology.ClusterRef ref : group.clusters()) {
                List<String> bindings = new ArrayList<>();
                for (KafkaClusterProperties.ConsumerConfig consumer : group.consumers()) {
                    bindings.add(ref.bindingName(consumer.getName()));
                }
                index.put(ref.id(), bindings);
            }
        }
        return index;
    }
}
