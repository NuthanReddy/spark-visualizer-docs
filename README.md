# Spark Visualizer — Interactive Apache Spark on YARN Architecture & 59-Fault Simulator

[![Live App](https://img.shields.io/badge/Live_App-spark--visualizer.vercel.app-ff6b35?style=for-the-badge)](https://spark-visualizer.vercel.app/)
[![Components](https://img.shields.io/badge/Components-100_Spark_&_YARN-1f6feb?style=for-the-badge)](https://spark-visualizer.vercel.app/)
[![Fault Modes](https://img.shields.io/badge/Simulated_Faults-58_Failure_Modes-d9383a?style=for-the-badge)](https://spark-visualizer.vercel.app/simulator)
[![Languages](https://img.shields.io/badge/Languages-PySpark_%C2%B7_Scala_%C2%B7_Java-2ea043?style=for-the-badge)](https://spark-visualizer.vercel.app/)

[![Spark Visualizer Preview](./assets/og-preview.png)](https://spark-visualizer.vercel.app/)

> **Launch the interactive app:** [https://spark-visualizer.vercel.app/](https://spark-visualizer.vercel.app/)
> **Machine-readable LLM index:** [llms.txt](https://spark-visualizer.vercel.app/llms.txt) · [llms-full.txt](https://spark-visualizer.vercel.app/llms-full.txt) · [sitemap.xml](https://spark-visualizer.vercel.app/sitemap.xml)

**Spark Visualizer** is a free, browser-based, source-grounded architecture explorer and execution simulator for **Apache Spark on Hadoop YARN** (grounded in Apache Spark `dada2a6` and Apache Hadoop `3.4.1`). It traces RPC hops, JVM/Python bridges, Catalyst planning, WholeStageCodegen, Tungsten off-heap memory, shuffle I/O, and production failures step-by-step across **PySpark, Scala, and Java**.

---

## What It Covers

| Dimension | Coverage | Interactive Entry Point |
| --- | --- | --- |
| **Architecture Components** | **100** Spark & YARN components across 10 subsystems | [Component Reference](./docs/components.md) · [Live Canvas](https://spark-visualizer.vercel.app/) |
| **End-to-End Lifecycle Flows** | **11** core execution flows (cluster & client mode) | [Flows & Scenarios](./docs/flows-and-scenarios.md#11-end-to-end-lifecycle-flows) |
| **Production Debugging Scenarios** | **28** real-world tuning & incident traces (AQE, skew, spill, ESS, broadcast OOM, Py4J, GC) | [Flows & Scenarios](./docs/flows-and-scenarios.md#28-production-debugging-scenarios) |
| **Job, Data & Fault Simulator** | **58** injectable failure modes across 8 workload patterns & 16 presets | [Fault & SIGKILL 137 Guide](./docs/faults-and-sigkill-137.md) · [Open Simulator](https://spark-visualizer.vercel.app/simulator) |
| **Multi-Language Execution** | **PySpark** (Py4J + `python3` workers), **Scala** (native JVM Dataset/Encoder), **Java** (`JavaSparkContext` + Bean encoders) | Switch language live in any trace |
| **Canvas Views** | Topology Canvas, 2D Cluster Map (multi-host YARN racks), and Protocol Sequence Diagram | Packet-level payload, config & source inspection |

---

## SIGKILL (Exit Code 137), YARN Container Kills & Distinctions

One of the hardest debugging problems on Spark-on-YARN is distinguishing **which component sent SIGKILL (exit code 137)** — YARN NodeManager PMEM (`-104`), YARN VMEM (`-103`), Linux host OOM killer, cgroup `memory.max`, PySpark Python worker RSS spikes, or YARN preemption (`-102`). Click any row to step through the exact RPCs, exit statuses, and log evidence interactively:

| Fault Mode | Exit Code / Exception | Killed / Detected By | Primary Config / Limit |
| --- | --- | --- | --- |
| [YARN Physical Memory Kill (PMEM / -104 / cgroup OOM)](https://spark-visualizer.vercel.app/faults/oom-pmem) | `ContainerExitStatus.KILLED_EXCEEDED_PMEM (-104); lower-level process log may show 137 (SIGKILL)` | YARN NodeManager ContainersMonitor / Linux cgroup memory controller | `spark.executor.memory + spark.executor.memoryOverhead (e.g. 400g heap + 20g overhead = 420g on a 425 GiB node leaves tight native/Python/off-heap headroom)` |
| [YARN Virtual Memory Kill (VMEM / -103)](https://spark-visualizer.vercel.app/faults/oom-vmem) | `ContainerExitStatus.KILLED_EXCEEDED_VMEM (-103); process terminated with SIGKILL (137)` | YARN NodeManager virtual memory monitor (ContainersMonitorImpl) | `yarn.nodemanager.vmem-check-enabled=true; yarn.nodemanager.vmem-pmem-ratio (default 2.1x)` |
| [Linux Kernel Node-Wide OOM Killer (SIGKILL 137)](https://spark-visualizer.vercel.app/faults/kernel-node-oom) | `Exit 137 (128 + SIGKILL 9); ExecutorExitCode: "Unknown executor exit code (137) (died from signal 9?)"` | Linux kernel OOM killer (host-wide memory pressure across all processes) | `Host RAM ceiling (e.g. 425 GiB node oversubscribed by sibling containers, OS page cache, Python/native libs, or yarn.nodemanager.resource.memory-mb)` |
| [YARN Application Kill (yarn application -kill)](https://spark-visualizer.vercel.app/faults/yarn-app-kill) | `YARN ContainerExitStatus: KILLED_BY_RESOURCEMANAGER (-106) for RM heartbeat-directed stop or KILLED_AFTER_APP_COMPLETION (-107) for post-finish NM cleanup; NM stop escalates SIGTERM -> SIGKILL (137); FinalApplicationStatus.KILLED; Spark exitCausedByApp=false` | Operator / external scheduler via YARN ResourceManager (AMLauncher & ResourceTracker) | `External CLI/API kill (yarn application -kill <appId>)` |
| [YARN Container Preemption (PREEMPTED / -102)](https://spark-visualizer.vercel.app/faults/yarn-preemption) | `ContainerExitStatus.PREEMPTED (-102); container killed by NM (SIGTERM -> SIGKILL 137)` | YARN CapacityScheduler / FairScheduler preemption monitor | `YARN queue capacity / yarn.resourcemanager.scheduler.monitor.enable` |
| [Spark Intentional Executor Removal (ABORTED -100 / Released)](https://spark-visualizer.vercel.app/faults/exec-intentional-remove) | `YARN ContainerExitStatus: ABORTED (-100) via amClient.releaseAssignedContainer() (KILLED_BY_APPMASTER = -105 occurs only on direct NM stopContainers); NM OS kill: SIGTERM -> SIGKILL (137 if stalled); Spark exitCausedByApp=false (alreadyReleased)` | Spark ExecutorAllocationManager / explicit sc.killExecutors via YarnAllocator.internalReleaseContainer | `spark.dynamicAllocation.executorIdleTimeout (default 60s) or explicit SparkContext.killExecutors` |
| [Executor Heartbeat Timeout (120s -> Kill & Replace)](https://spark-visualizer.vercel.app/faults/heartbeat-timeout) | `ExecutorLostFailure ("Executor heartbeat timed out after ... ms"); timeout itself is NOT SIGKILL, but subsequent NM release may SIGKILL stale JVM` | Driver HeartbeatReceiver.expireDeadHosts | `spark.network.timeout (default 120s) / spark.executor.heartbeatInterval (default 10s)` |
| [Cluster-Mode AM Crash -> Attempt 2 Container Cleanup](https://spark-visualizer.vercel.app/faults/am-crash-retry) | `AM Attempt 1 dies with SIGKILL (137, 0 JVM shutdown hooks); YARN cleans up Attempt 1 containers and launches Attempt 2 via am-nm startContainers` | YARN ResourceManager (AM failure detection & app attempt retry) | `spark.yarn.maxAppAttempts (default yarn.resourcemanager.am.max-attempts = 2)` |
| [SIGTERM Escalated to SIGKILL (Single Exit 137)](https://spark-visualizer.vercel.app/faults/sigterm-escalated-sigkill) | `OS signals: SIGTERM -> SIGKILL (9); single process/shell exit code: 137 (128 + 9; process never exited 143); Spark exitCausedByApp depends on whether YARN/Spark already requested container release (true only if unexpected/unreleased)` | YARN NodeManager container-executor signal escalation timer | `yarn.nodemanager.sleep-delay-before-sigkill.ms (default 250ms)` |
| [External Manual / Watchdog kill -9 (SIGKILL 137)](https://spark-visualizer.vercel.app/faults/external-manual-kill) | `Exit 137 (128 + 9); ExecutorExitCode: "Unknown executor exit code (137) (died from signal 9?)"` | Admin, host watchdog, or security/cleanup agent outside YARN | `External OS signal (SIGKILL / signal 9); bypasses JVM shutdown hooks and YARN memory monitor` |
| [JVM Heap OutOfMemoryError (Exit 52 != SIGKILL 137)](https://spark-visualizer.vercel.app/faults/jvm-heap-oom) | `java.lang.OutOfMemoryError -> SparkExitCode.OOM = 52 (SparkUncaughtExceptionHandler calls System.exit(52), falling back to Runtime.halt(52) if the handler itself encounters OOM)` | JVM GC / SparkUncaughtExceptionHandler (NOT YARN PMEM / NOT SIGKILL 137) | `spark.executor.memory (-Xmx) / spark.memory.fraction (default 0.6)` |
| [Worker Node Crash / Power Loss (No Process Exit / YARN ABORTED -100)](https://spark-visualizer.vercel.app/faults/node-crash-power-loss) | `OS process exit code: NONE (host powered off / kernel panic, no 137 or 52); YARN RM synthesized status: ContainerExitStatus.ABORTED (-100) on NM expiry; Spark exitCausedByApp=false (ABORTED in NOT_APP_AND_SYSTEM_FAULT_EXIT_STATUS)` | YARN ResourceManager NMLivelinessMonitor (:8031) & Driver HeartbeatReceiver | `yarn.nm.liveness-monitor.expiry-interval-ms (default 600000ms) / spark.network.timeout (120s)` |

See all **58 simulated Spark-on-YARN failure modes** in [**docs/faults-and-sigkill-137.md**](./docs/faults-and-sigkill-137.md).

---

## 10 Spark-on-YARN Subsystems (100 Components)

| Subsystem | Components | Live Deep Link |
| --- | --- | --- |
| [Submission & Allocation](https://spark-visualizer.vercel.app/subsystems/submission) | 5 | [Explore subsystem](https://spark-visualizer.vercel.app/subsystems/submission) |
| [YARN & HDFS Services](https://spark-visualizer.vercel.app/subsystems/cluster-hdfs) | 5 | [Explore subsystem](https://spark-visualizer.vercel.app/subsystems/cluster-hdfs) |
| [Driver Runtime](https://spark-visualizer.vercel.app/subsystems/driver-runtime) | 14 | [Explore subsystem](https://spark-visualizer.vercel.app/subsystems/driver-runtime) |
| [DAG & Task Scheduling](https://spark-visualizer.vercel.app/subsystems/scheduling) | 6 | [Explore subsystem](https://spark-visualizer.vercel.app/subsystems/scheduling) |
| [Executor & Netty RPC](https://spark-visualizer.vercel.app/subsystems/executor-rpc) | 8 | [Explore subsystem](https://spark-visualizer.vercel.app/subsystems/executor-rpc) |
| [Capacity & Observability](https://spark-visualizer.vercel.app/subsystems/observability) | 13 | [Explore subsystem](https://spark-visualizer.vercel.app/subsystems/observability) |
| [Block Storage & Broadcast](https://spark-visualizer.vercel.app/subsystems/block-storage) | 8 | [Explore subsystem](https://spark-visualizer.vercel.app/subsystems/block-storage) |
| [Shuffle Plane](https://spark-visualizer.vercel.app/subsystems/shuffle) | 8 | [Explore subsystem](https://spark-visualizer.vercel.app/subsystems/shuffle) |
| [SQL Physical Execution](https://spark-visualizer.vercel.app/subsystems/sql-execution) | 25 | [Explore subsystem](https://spark-visualizer.vercel.app/subsystems/sql-execution) |
| [Python Workers & Commits](https://spark-visualizer.vercel.app/subsystems/python-output) | 8 | [Explore subsystem](https://spark-visualizer.vercel.app/subsystems/python-output) |

Browse the full 100-component reference table in [**docs/components.md**](./docs/components.md).

---

## Reference Guides in This Repository

- [**docs/faults-and-sigkill-137.md**](./docs/faults-and-sigkill-137.md) — Complete diagnostic matrix for all 58 Spark-on-YARN failure modes (SIGKILL 137, JVM/Memory/GC, Shuffle & ESS, PySpark/Arrow, Catalyst/SQL, YARN/RM/AM, Storage/HDFS, Network/RPC, Speculation/Retry) with exact source references and interactive simulation links.
- [**docs/components.md**](./docs/components.md) — All 100 Apache Spark and Hadoop YARN components with owning process, language scope, role, and interactive component deep-dive links.
- [**docs/flows-and-scenarios.md**](./docs/flows-and-scenarios.md) — All 11 core lifecycle flows and 28 production debugging scenarios with deploy mode, step counts, and direct links.

---

## Frequently Asked Questions

### What causes Apache Spark executor exit code 137 (SIGKILL) on YARN?
Exit code `137` (`128 + SIGKILL 9`) on YARN can come from 10 distinct mechanisms: NodeManager physical memory kills (`PMEM` / `ContainerExitStatus -104`), virtual memory kills (`VMEM` / `-103`), Linux kernel host OOM killer, cgroup `memory.max` OOM, PySpark Python worker RSS spikes pushing container RSS past `spark.executor.memoryOverhead`, YARN preemption (`-102`), RM/AM container expiry, ApplicationMaster crash retries, disk/local-dir failures, or external `SIGKILL`. Spark Visualizer models all 10 paths side-by-side with exact YARN exit codes and log lines.

### How does PySpark execution on YARN differ from Scala and Java?
PySpark launches a Python driver bridged to the JVM over Py4J loopback sockets (`GatewayServer`) and spawns `python3` worker processes per executor task via `PythonWorkerFactory` for Python UDFs and Arrow Pandas UDFs. Scala and Java jobs launch directly in the JVM via `--class` from `__app__.jar` using Catalyst, `WholeStageCodegen`, Tungsten `UnsafeRow`, and typed Dataset `ExpressionEncoders` with zero Python IPC overhead.

### How does the YARN External Shuffle Service (ESS) prevent `FetchFailedException`?
When `spark.shuffle.service.enabled=true`, the NodeManager auxiliary service (default port `7337`) continues serving shuffle `.data` and `.index` files after an executor JVM exits or is reclaimed by Dynamic Allocation, preventing `FetchFailedException` and cascading stage recomputation.

### What is the difference between YARN cluster mode and client mode?
In **YARN cluster mode**, the Spark Driver runs inside the `ApplicationMaster` container allocated by `ResourceManager` on a worker node. In **YARN client mode**, the Spark Driver stays on the submit edge host while `ExecutorLauncher` runs inside a lightweight `ApplicationMaster` container solely to negotiate executor containers.

### How does Adaptive Query Execution (AQE) optimize skew joins and shuffle partitions?
Between shuffle stages at runtime, `AdaptiveSparkPlanExec` inspects `MapOutputTrackerMaster` partition statistics to coalesce small shuffle partitions (`CoalesceShufflePartitions`), dynamically switch `SortMergeJoin` to `BroadcastHashJoin`, and split skewed partitions in `OptimizeSkewedJoin`.

---

## Author

Built by **Nuthan Reddy** — Lead Data & Software Engineer (Distributed Systems, Apache Spark, Data Platforms).

- Portfolio: [https://nuthanreddy.github.io/](https://nuthanreddy.github.io/)
- GitHub: [https://github.com/NuthanReddy](https://github.com/NuthanReddy)
- Live App: [https://spark-visualizer.vercel.app/](https://spark-visualizer.vercel.app/)
