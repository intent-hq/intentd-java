package dev.intentapp.intentd.service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import dev.intentapp.intentd.service.Jobs.Handler;
import dev.intentapp.intentd.service.Jobs.JobClass;
import dev.intentapp.intentd.service.Jobs.JobPlacement;
import dev.intentapp.intentd.service.Jobs.Limits;
import dev.intentapp.intentd.service.Jobs.Run;
import dev.intentapp.intentd.service.Jobs.Spec;
import dev.intentapp.intentd.store.Store;

/**
 * Registers the daemon's keyed and periodic background jobs onto {@link Jobs}
 * (#4194 hook.run + pending_wake outbox, #4205 git.root-maintenance,
 * #4219 pr.refresh, #4247/#4251 pr.monitor under job lease).
 */
public final class BackgroundJobs {
    private BackgroundJobs() {}

    public static AutoCloseable start(Store store, WorkspaceService workspaces, HookService hooks,
            AgentService agents) {
        var jobs = new Jobs(store);
        var handlers = new ArrayList<Handler>();

        // #4205: git.root-maintenance every 180s (first run 60s), full sweep every 10th tick.
        var maintenanceTick = new AtomicInteger();
        handlers.add(new Handler() {
            @Override
            public Spec spec() {
                return Spec.periodic("git.root-maintenance", Duration.ofSeconds(180)).withFirstDelay(Duration.ofSeconds(60));
            }

            @Override
            public Long run(Run run, AtomicBoolean stop) {
                boolean full = maintenanceTick.incrementAndGet() % 10 == 0;
                workspaces.runGitRootMaintenance(full);
                return null;
            }
        });

        // #4260: git.tracked-changes-sweep as a RuntimeHost periodic job (30m period, 120s first delay).
        var tracking = agents.runtime.fileTracking;
        if (tracking != null && !DaemonMode.orchestrator()) {
            handlers.add(new Handler() {
                @Override
                public Spec spec() {
                    return Spec.periodic("git.tracked-changes-sweep", Duration.ofMillis(FileTracking.SWEEP_INTERVAL_MS))
                            .withFirstDelay(Duration.ofMillis(FileTracking.SWEEP_INITIAL_DELAY_MS))
                            .withJobClass(JobClass.UPKEEP)
                            .withPlacement(JobPlacement.RUNTIME_HOST);
                }

                @Override
                public Long run(Run run, AtomicBoolean stop) {
                    tracking.sweepOnce();
                    return null;
                }
            });
        }

        // #4194: keyed hook.run + hook_pending_wake outbox drain.
        handlers.add(new Handler() {
            @Override
            public Spec spec() {
                return Spec.keyed("hook.run");
            }

            @Override
            public Long run(Run run, AtomicBoolean stop) {
                Long next = hooks.runHookJob(run.key());
                if (next == null) {
                    jobs.cancelKeyedJob("hook.run", run.key());
                }
                return next;
            }
        });

        // #4219: keyed pr.refresh per active git workspace.
        var prRefresh = agents.prRefresh;
        if (prRefresh != null) {
            handlers.add(new Handler() {
                @Override
                public Spec spec() {
                    return Spec.keyed("pr.refresh");
                }

                @Override
                public Long run(Run run, AtomicBoolean stop) {
                    Long next = prRefresh.runPrRefreshJob(run.key());
                    if (next == null) {
                        jobs.cancelKeyedJob("pr.refresh", run.key());
                    }
                    return next;
                }
            });
        }

        // #4247/#4251: keyed pr.monitor per active PR monitor under job lease.
        var prMonitors = agents.prMonitors;
        if (prMonitors != null) {
            handlers.add(new Handler() {
                @Override
                public Spec spec() {
                    return Spec.keyed("pr.monitor");
                }

                @Override
                public Long run(Run run, AtomicBoolean stop) {
                    Long next = prMonitors.runPrMonitorJob(run.key());
                    if (next == null) {
                        jobs.cancelKeyedJob("pr.monitor", run.key());
                    }
                    return next;
                }
            });
        }

        var runner = jobs.start(handlers, Limits.defaults());
        if (prMonitors != null) {
            prMonitors.useJobs(jobs, runner);
            prMonitors.seedActiveMonitors(jobs);
        }
        if (prRefresh != null) {
            prRefresh.seedActiveWorkspaces(jobs);
        }
        Thread.ofVirtual()
                .name("hook-pending-wake-drain")
                .start(hooks::drainPendingWakes);
        return runner::stop;
    }
}
