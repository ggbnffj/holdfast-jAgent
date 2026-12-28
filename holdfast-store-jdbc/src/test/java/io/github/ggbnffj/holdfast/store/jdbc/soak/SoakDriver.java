package io.github.ggbnffj.holdfast.store.jdbc.soak;

import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;

import javax.sql.DataSource;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/**
 * 双实例长稳与故障注入的驱动：启动两个候选实例进程，按种子混合施压，注入进程退出与存储故障，
 * 停流排空后用隔离库里的业务表、运行事实与配额账目独立对账，并写出报告与脱敏现场。
 *
 * 职责说明：
 * 负载覆盖普通回复、只读工具、写工具审批（批准、拒绝、等待中取消）、慢响应、运行中取消、模型失败与重复受理；
 * 回放由单独线程对已结束运行执行全量回放。协调线程处理审批、对账裁决、取消、重复受理与唤醒重试。
 * 对账只读数据库与驱动自己的计数，不修改运行事实；业务写只由实例里的写工具执行。
 *
 * 约束说明：
 * 只连接传入的隔离库与隔离表前缀，模型为进程内本地替身，故障代理只监听本机回环地址。
 * 任何写入磁盘的证据只含计数、标识与异常类别，不含输入正文、模型输出、工具参数或凭据。
 *
 * @author liushuo
 * @date 2026/12/27
 */
final class SoakDriver {

    /** 隔离表前缀。 */
    private final SoakConfig config;

    /** 直连数据源，供对账与清理使用。 */
    private final DataSource direct;

    /** JSON 编解码器。 */
    private final SimpleJsonCodec codec = new SimpleJsonCodec();

    /** 两个实例。 */
    private final List<InstanceHandle> instances = new ArrayList<>();

    /** 已提交的运行列表。 */
    private final List<RunInfo> runList = new CopyOnWriteArrayList<>();

    /** 按运行标识索引的运行。 */
    private final ConcurrentMap<String, RunInfo> runsById = new ConcurrentHashMap<>();

    /** 待执行的延迟动作：运行中取消与重复受理。 */
    private final List<PendingAction> actions = Collections.synchronizedList(new ArrayList<>());

    /** 已处理的审批键。 */
    private final Set<String> handledApprovals = ConcurrentHashMap.newKeySet();

    /** 已处理的对账键。 */
    private final Set<String> handledReconciliations = ConcurrentHashMap.newKeySet();

    /** 已扫描过的终态运行标识。 */
    private final Set<Long> replaySeen = ConcurrentHashMap.newKeySet();

    /** 回放队列。 */
    private final ConcurrentLinkedQueue<ReplayTask> replayQueue = new ConcurrentLinkedQueue<>();

    /** 正在执行的回放数。 */
    private final AtomicInteger activeReplays = new AtomicInteger();

    /** 已回放过的回放运行标识。 */
    private final Set<String> replayRunIds = ConcurrentHashMap.newKeySet();

    /** 轮询实例序号。 */
    private final AtomicInteger roundRobin = new AtomicInteger();

    /** 提交序号。 */
    private final AtomicLong seqCounter = new AtomicLong();

    /** 失败事件计数。 */
    private final ConcurrentMap<String, AtomicLong> resultCounts = new ConcurrentHashMap<>();

    /** 错误类别计数。 */
    private final ConcurrentMap<String, AtomicLong> errorCounts = new ConcurrentHashMap<>();

    /** 故障事件记录。 */
    private final List<Map<String, Object>> faultEvents = Collections.synchronizedList(new ArrayList<>());

    /** 脱敏现场文件名。 */
    private final List<String> sceneFiles = Collections.synchronizedList(new ArrayList<>());

    /** 资源峰值。 */
    private final ConcurrentMap<String, InstancePeak> peaks = new ConcurrentHashMap<>();

    /** 唤醒重试时间。 */
    private final ConcurrentMap<String, AtomicLong> wakeAttempts = new ConcurrentHashMap<>();

    /** 待恢复的存储故障。 */
    private final List<StorageDown> activeDowns = Collections.synchronizedList(new ArrayList<>());

    /** HTTP 客户端。 */
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2L)).build();

    /** 提交随机数，只在提交线程使用。 */
    private final Random random;

    /** 故障探针随机数，只在主线程使用。 */
    private final Random probeRandom;

    /** 是否继续受理新负载。 */
    private volatile boolean accepting = true;

    /** 是否结束协调线程。 */
    private volatile boolean drainDone;

    /** 是否结束探测线程。 */
    private volatile boolean probeStop;

    /** 是否结束回放线程。 */
    private volatile boolean replayStop;

    /** 启动纳秒时刻。 */
    private long startNanos;

    /** 停流纳秒时刻。 */
    private long stopNanos;

    /** 排空纳秒时刻。 */
    private long drainedNanos;

    /** 排空是否超时。 */
    private boolean drainTimedOut;

    /** 开始时刻。 */
    private Instant startedAt;

    /** 停流时刻。 */
    private Instant stoppedAt;

    /** 排空完成时刻。 */
    private Instant drainedAt;

    /** 工作线程池。 */
    private ThreadPoolExecutor workers;

    /** 主机地址。 */
    private String mysqlHost;

    /** 数据库端口。 */
    private int mysqlPort;

    /** 数据库名。 */
    private String mysqlDatabase;

    /** 原连接参数。 */
    private String mysqlParams;

    /**
     * 用配置构造驱动。
     *
     * @param config 配置
     */
    private SoakDriver(SoakConfig config) {
        this.config = config;
        this.direct = config.directDataSource();
        this.random = new Random(config.seed());
        this.probeRandom = new Random(config.seed() ^ 0x9E3779B97F4A7C15L);
        parseJdbcUrl(config.mysqlUrl());
    }

    /**
     * 执行一次长稳与故障注入并返回报告映射。
     *
     * @param config 配置
     * @return 报告映射，含 invariants 与 failures
     * @throws Exception 启动、等待或写入失败
     */
    static Map<String, Object> run(SoakConfig config) throws Exception {
        return new SoakDriver(config).execute();
    }

    /**
     * 主流程：准备隔离表、启动两个实例与工作线程、按计划施压与注入故障、排空、停止、对账、写报告。
     *
     * @return 报告映射
     * @throws Exception 执行失败
     */
    private Map<String, Object> execute() throws Exception {
        Files.createDirectories(config.logDir());
        SoakDatabase.dropPrefix(direct, config.prefix());
        SoakDatabase.createBusinessTables(direct, config.prefix());
        log("starting prefix=" + config.prefix() + " duration=" + config.duration() + " seed=" + config.seed());
        FaultProxy proxyA = new FaultProxy("A", mysqlHost, mysqlPort);
        FaultProxy proxyB = new FaultProxy("B", mysqlHost, mysqlPort);
        InstanceHandle first = new InstanceHandle("A", proxyA);
        InstanceHandle second = new InstanceHandle("B", proxyB);
        instances.add(first);
        instances.add(second);
        try {
            first.start();
            second.start();
            startNanos = System.nanoTime();
            startedAt = Instant.now();
            List<FaultAction> schedule = faultSchedule();
            workers = new ThreadPoolExecutor(6, 6, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(),
                    runnable -> {
                        Thread thread = new Thread(runnable, "soak-driver");
                        thread.setDaemon(true);
                        return thread;
                    });
            workers.execute(this::submitterLoop);
            workers.execute(this::coordinatorLoop);
            workers.execute(this::replayLoop);
            workers.execute(this::probeLoop);
            workers.execute(this::samplerLoop);
            runActivePhase(schedule);
            accepting = false;
            stopNanos = System.nanoTime();
            stoppedAt = Instant.now();
            restoreAllDowns();
            waitForDrain();
            drainDone = true;
            replayStop = true;
            probeStop = true;
            stopInstances();
            workers.shutdownNow();
            return reconcileAndReport();
        } finally {
            accepting = false;
            drainDone = true;
            replayStop = true;
            probeStop = true;
            for (InstanceHandle instance : instances) {
                instance.close();
            }
            if (!config.keepTables()) {
                try {
                    SoakDatabase.dropPrefix(direct, config.prefix());
                } catch (RuntimeException exception) {
                    log("cleanup failed: " + exception.getClass().getSimpleName());
                }
            }
        }
    }

    /**
     * 解析隔离数据库地址。
     *
     * @param url JDBC 地址
     */
    private void parseJdbcUrl(String url) {
        String prefix = "jdbc:mysql://";
        if (!url.startsWith(prefix)) {
            throw new IllegalArgumentException("只支持 MySQL JDBC 地址");
        }
        String rest = url.substring(prefix.length());
        int slash = rest.indexOf('/');
        String hostPort = slash < 0 ? rest : rest.substring(0, slash);
        int question = rest.indexOf('?', slash < 0 ? 0 : slash);
        mysqlDatabase = slash < 0 ? "" : question < 0 ? rest.substring(slash + 1)
                : rest.substring(slash + 1, question);
        mysqlParams = question < 0 ? "" : rest.substring(question + 1);
        int colon = hostPort.indexOf(':');
        mysqlHost = colon < 0 ? hostPort : hostPort.substring(0, colon);
        mysqlPort = colon < 0 ? 3306 : Integer.parseInt(hostPort.substring(colon + 1));
    }

    /**
     * 拼出实例连接代理的 JDBC 地址。
     *
     * @param proxyPort 代理端口
     * @return JDBC 地址
     */
    private String proxyJdbcUrl(int proxyPort) {
        String params = mysqlParams.isBlank() ? "" : mysqlParams + "&";
        return "jdbc:mysql://127.0.0.1:" + proxyPort + "/" + mysqlDatabase + "?" + params
                + "connectTimeout=2000&socketTimeout=15000";
    }

    /**
     * 生成故障注入计划。
     *
     * @return 按时间排序的计划
     */
    private List<FaultAction> faultSchedule() {
        List<FaultAction> schedule = new ArrayList<>();
        if (!config.faultsEnabled()) {
            return schedule;
        }
        long total = config.duration().toNanos();
        if (config.duration().compareTo(Duration.ofMinutes(10L)) >= 0) {
            schedule.add(FaultAction.kill(total, 0.12D, "A", 1));
            schedule.add(FaultAction.storage(total, 0.22D, List.of("A"), 8000L, 2));
            schedule.add(FaultAction.kill(total, 0.35D, "B", 3));
            schedule.add(FaultAction.storage(total, 0.47D, List.of("B"), 8000L, 4));
            schedule.add(FaultAction.kill(total, 0.58D, "A", 5));
            schedule.add(FaultAction.storage(total, 0.70D, List.of("A", "B"), 6000L, 6));
            schedule.add(FaultAction.kill(total, 0.80D, "B", 7));
            schedule.add(FaultAction.storage(total, 0.90D, List.of("A"), 6000L, 8));
        } else {
            schedule.add(FaultAction.kill(total, 0.20D, "A", 1));
            schedule.add(FaultAction.storage(total, 0.42D, List.of("B"), 3000L, 2));
            schedule.add(FaultAction.storage(total, 0.62D, List.of("A", "B"), 2000L, 3));
            schedule.add(FaultAction.storage(total, 0.82D, List.of("A"), 3000L, 4));
        }
        schedule.sort((left, right) -> Long.compare(left.offsetNanos, right.offsetNanos));
        return schedule;
    }

    /**
     * 执行持续施压阶段，按计划触发故障并写进度。
     *
     * @param schedule 故障计划
     * @throws InterruptedException 等待被中断
     */
    private void runActivePhase(List<FaultAction> schedule) throws InterruptedException {
        long stopAt = startNanos + config.duration().toNanos();
        int nextFault = 0;
        long nextProgress = System.nanoTime() + TimeUnit.SECONDS.toNanos(30L);
        while (true) {
            long now = System.nanoTime();
            if (now >= stopAt) {
                break;
            }
            while (nextFault < schedule.size() && now >= startNanos + schedule.get(nextFault).offsetNanos) {
                executeFault(schedule.get(nextFault));
                nextFault++;
                now = System.nanoTime();
            }
            restoreDueDowns(now);
            if (now >= nextProgress) {
                progressLine(now);
                nextProgress = now + TimeUnit.SECONDS.toNanos(30L);
            }
            Thread.sleep(100L);
        }
    }

    /**
     * 执行一个故障动作。
     *
     * @param action 动作
     * @throws InterruptedException 等待被中断
     */
    private void executeFault(FaultAction action) throws InterruptedException {
        if ("kill".equals(action.type)) {
            executeKill(action);
        } else {
            executeStorageDown(action);
        }
    }

    /**
     * 注入进程退出：向目标实例投递两个慢探针，等待进入运行后强杀，再重启并记录事件与脱敏现场。
     *
     * @param action 故障动作
     * @throws InterruptedException 等待被中断
     */
    private void executeKill(FaultAction action) throws InterruptedException {
        InstanceHandle victim = instance(action.targets.get(0));
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("index", action.index);
        event.put("type", "process-kill");
        event.put("atMillis", elapsedMillis());
        event.put("victim", victim.id);
        List<String> probes = new ArrayList<>();
        if (victim.alive) {
            for (int probe = 0; probe < 2; probe++) {
                long seq = seqCounter.getAndIncrement();
                SoakScenario.Kind kind = SoakScenario.Kind.SLOW;
                String scope = probe == 0 ? SoakScenario.SCOPE_A : SoakScenario.SCOPE_B;
                String caller = scope + "-user";
                String input = SoakScenario.input(seq, kind, probeRandom.nextLong());
                Map<String, Object> response = call(victim, "/submit", submitBody(caller, scope, input, null),
                        Duration.ofSeconds(10L));
                if (ok(response)) {
                    RunInfo info = register(response, seq, kind, scope, caller, input, null, victim.id);
                    probes.add(info.runId);
                } else {
                    recordError("probe-submit:" + errorOf(response));
                }
            }
            awaitProbesRunning(probes);
        }
        event.put("probeRunIds", probes);
        event.put("probesRunning", probeRunningCount(probes));
        captureScene("kill-pre-" + action.index, event);
        long killStart = System.nanoTime();
        if (victim.alive) {
            victim.kill();
        }
        event.put("killMillis", (System.nanoTime() - killStart) / 1_000_000L);
        captureScene("kill-post-" + action.index, event);
        long restartStart = System.nanoTime();
        boolean restarted = false;
        for (int attempt = 0; attempt < 2 && !restarted; attempt++) {
            try {
                victim.start();
                restarted = true;
            } catch (IOException | RuntimeException exception) {
                event.put("restartError", exception.getClass().getSimpleName());
                recordError("restart:" + exception.getClass().getSimpleName());
                Thread.sleep(1000L);
            }
        }
        event.put("restartMillis", (System.nanoTime() - restartStart) / 1_000_000L);
        event.put("restarted", restarted);
        captureScene("kill-restarted-" + action.index, event);
        faultEvents.add(event);
        count("fault.kill");
        log("fault kill index=" + action.index + " victim=" + victim.id + " probes=" + probes + " restarted="
                + restarted);
    }

    /**
     * 等杀进程探针进入运行态，确保杀进程时确有在途运行需要被接管。
     *
     * @param probes 探针运行标识
     * @throws InterruptedException 等待被中断
     */
    private void awaitProbesRunning(List<String> probes) throws InterruptedException {
        if (probes.isEmpty()) {
            return;
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60L);
        while (System.nanoTime() < deadline) {
            if (probeRunningCount(probes) >= probes.size()) {
                return;
            }
            Thread.sleep(50L);
        }
    }

    /**
     * 统计探针里处于运行中的数量。
     *
     * @param probes 探针运行标识
     * @return 运行中的数量
     */
    private long probeRunningCount(List<String> probes) {
        long count = 0L;
        for (String runId : probes) {
            count += SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + config.prefix()
                    + "_run WHERE id = ? AND status = 'RUNNING'", Long.parseLong(runId));
        }
        return count;
    }

    /**
     * 注入存储故障：让指定实例的数据库代理进入故障态，并记录事件与开始现场。
     *
     * @param action 故障动作
     */
    private void executeStorageDown(FaultAction action) {
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("index", action.index);
        event.put("type", "storage-fault");
        event.put("atMillis", elapsedMillis());
        event.put("targets", new ArrayList<>(action.targets));
        event.put("shared", action.targets.size() > 1);
        event.put("durationMillis", action.durationNanos / 1_000_000L);
        Map<String, Map<String, Object>> beforeInstanceErrors = new LinkedHashMap<>();
        for (String id : action.targets) {
            InstanceHandle handle = instance(id);
            beforeInstanceErrors.put(id, instanceErrors(id));
            handle.down = true;
            handle.proxy.down();
        }
        Map<String, Object> beforeErrors = errorsSnapshot();
        captureScene("storage-start-" + action.index, event);
        activeDowns.add(new StorageDown(event, action, System.nanoTime() + action.durationNanos, beforeErrors,
                beforeInstanceErrors));
        count("fault.storage");
        log("fault storage index=" + action.index + " targets=" + action.targets);
    }

    /**
     * 恢复到期的存储故障。
     *
     * @param now 当前纳秒时刻
     */
    private void restoreDueDowns(long now) {
        List<StorageDown> due = new ArrayList<>();
        synchronized (activeDowns) {
            for (StorageDown down : activeDowns) {
                if (now >= down.restoreAtNanos) {
                    due.add(down);
                }
            }
        }
        for (StorageDown down : due) {
            restoreStorageDown(down);
        }
    }

    /**
     * 恢复全部存储故障。
     */
    private void restoreAllDowns() {
        List<StorageDown> copy;
        synchronized (activeDowns) {
            copy = new ArrayList<>(activeDowns);
        }
        for (StorageDown down : copy) {
            restoreStorageDown(down);
        }
    }

    /**
     * 恢复一个存储故障并记录错误增量与结束现场。
     *
     * @param down 故障状态
     */
    private void restoreStorageDown(StorageDown down) {
        activeDowns.remove(down);
        for (String id : down.action.targets) {
            InstanceHandle handle = instance(id);
            handle.proxy.up();
            handle.down = false;
        }
        Map<String, Object> event = down.event;
        event.put("restoreAtMillis", elapsedMillis());
        event.put("errorDelta", errorsDelta(down.beforeErrors, errorsSnapshot()));
        Map<String, Object> proxyStats = new LinkedHashMap<>();
        Map<String, Object> instanceDelta = new LinkedHashMap<>();
        for (String id : down.action.targets) {
            proxyStats.put(id, instance(id).proxy.stats());
            instanceDelta.put(id, errorsDelta(down.beforeInstanceErrors.get(id), instanceErrors(id)));
        }
        event.put("proxy", proxyStats);
        event.put("instanceErrorDelta", instanceDelta);
        captureScene("storage-end-" + down.action.index, event);
        faultEvents.add(event);
        log("fault storage restored index=" + down.action.index + " targets=" + down.action.targets);
    }

    /**
     * 停流后等待排空：无未终态运行、无待绑定、无配额凭据、无待对账、无活跃会话租约与在途回放。
     *
     * @throws InterruptedException 等待被中断
     */
    private void waitForDrain() throws InterruptedException {
        long deadline = System.nanoTime() + config.drainTimeout().toNanos();
        long nextProgress = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
        while (System.nanoTime() < deadline) {
            if (drainedCondition()) {
                drainedNanos = System.nanoTime();
                drainedAt = Instant.now();
                return;
            }
            long now = System.nanoTime();
            if (now >= nextProgress) {
                progressLine(now);
                nextProgress = now + TimeUnit.SECONDS.toNanos(10L);
            }
            Thread.sleep(300L);
        }
        drainTimedOut = true;
        drainedNanos = System.nanoTime();
        drainedAt = Instant.now();
    }

    /**
     * 判断排空条件是否满足。
     *
     * @return 满足时为 true
     */
    private boolean drainedCondition() {
        try {
            if (!drainDatabaseClean()) {
                return false;
            }
        } catch (RuntimeException exception) {
            return false;
        }
        return replayQueue.isEmpty() && activeReplays.get() == 0;
    }

    /**
     * 数据库侧排空检查。
     *
     * @return 数据库里没有待处理事实时为 true
     */
    private boolean drainDatabaseClean() {
        String p = config.prefix();
        long active = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + "_run"
                + " WHERE status NOT IN ('COMPLETED','FAILED','CANCELLED')");
        if (active > 0L) {
            return false;
        }
        long pendingBinding = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + "_run"
                + " WHERE quota_bind_state = 'PENDING'");
        if (pendingBinding > 0L) {
            return false;
        }
        long leases = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + "_quota_lease");
        if (leases > 0L) {
            return false;
        }
        long pendingReconciliations = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + "_run r"
                + " JOIN " + p + "_tool_call t ON t.run_id = r.id AND t.status = 'DISPATCHING'"
                + " WHERE r.finish_cause = 'RECONCILIATION_REQUIRED'"
                + " AND NOT EXISTS (SELECT 1 FROM " + p + "_reconciliation c"
                + " WHERE c.run_id = r.id AND c.call_id = t.call_id)");
        if (pendingReconciliations > 0L) {
            return false;
        }
        long activeLeases = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + "_session"
                + " WHERE owner_token IS NOT NULL AND lease_until IS NOT NULL AND lease_until > ?",
                LocalDateTime.now());
        return activeLeases == 0L;
    }

    /**
     * 停止两个实例。
     */
    private void stopInstances() {
        for (InstanceHandle instance : instances) {
            instance.stopGracefully();
        }
    }

    /**
     * 提交线程：按固定速率与种子生成混合负载。
     */
    private void submitterLoop() {
        long intervalNanos = (long) (1_000_000_000D / config.ratePerSecond());
        long next = System.nanoTime();
        while (accepting) {
            long now = System.nanoTime();
            if (now < next) {
                sleepMillis(Math.min(50L, Math.max(1L, (next - now) / 1_000_000L)));
                continue;
            }
            next = Math.max(next + intervalNanos, now);
            try {
                submitOne();
            } catch (RuntimeException exception) {
                recordError("submit-loop:" + exception.getClass().getSimpleName());
            }
        }
    }

    /**
     * 提交一次负载并按类别登记后续动作。
     */
    private void submitOne() {
        long seq = seqCounter.getAndIncrement();
        SoakScenario.Kind kind = chooseKind();
        String scope = random.nextDouble() < 0.7D ? SoakScenario.SCOPE_A : SoakScenario.SCOPE_B;
        String caller = scope + "-user";
        String input = SoakScenario.input(seq, kind, random.nextLong());
        String requestId = kind == SoakScenario.Kind.DUP_RETRY ? "soak-req-" + seq : null;
        InstanceHandle target = pickAlive(null);
        if (target == null) {
            count("submit.error.NO_INSTANCE");
            return;
        }
        Map<String, Object> response = call(target, "/submit", submitBody(caller, scope, input, requestId),
                Duration.ofSeconds(10L));
        if (!ok(response)) {
            String category = errorOf(response);
            count("submit.error." + category);
            recordError("submit:" + category);
            return;
        }
        RunInfo info = register(response, seq, kind, scope, caller, input, requestId, target.id);
        count("submit.accepted");
        count("submit.kind." + kind.name());
        long now = System.nanoTime();
        if (kind == SoakScenario.Kind.CANCEL_RUNNING) {
            actions.add(PendingAction.cancel(info.runId, target.id, now + TimeUnit.MILLISECONDS.toNanos(350L)));
        }
        if (kind == SoakScenario.Kind.DUP_RETRY) {
            actions.add(PendingAction.duplicate(info, target.id, now + TimeUnit.MILLISECONDS.toNanos(150L)));
        }
    }

    /**
     * 按权重选择输入类别。
     *
     * @return 类别
     */
    private SoakScenario.Kind chooseKind() {
        double roll = random.nextDouble() * 100.0D;
        if (roll < 30.0D) {
            return SoakScenario.Kind.PLAIN;
        }
        if (roll < 45.0D) {
            return SoakScenario.Kind.READ;
        }
        if (roll < 55.0D) {
            return SoakScenario.Kind.WRITE_APPROVE;
        }
        if (roll < 60.0D) {
            return SoakScenario.Kind.WRITE_REJECT;
        }
        if (roll < 64.0D) {
            return SoakScenario.Kind.WRITE_CANCEL_WAIT;
        }
        if (roll < 76.0D) {
            return SoakScenario.Kind.SLOW;
        }
        if (roll < 84.0D) {
            return SoakScenario.Kind.CANCEL_RUNNING;
        }
        if (roll < 90.0D) {
            return SoakScenario.Kind.FAIL;
        }
        return SoakScenario.Kind.DUP_RETRY;
    }

    /**
     * 登记一次成功受理的运行。
     *
     * @param response  受理响应
     * @param seq       提交序号
     * @param kind      输入类别
     * @param scope     作用域
     * @param caller    调用者
     * @param input     输入文本
     * @param requestId 请求标识，可空
     * @param instance  受理实例
     * @return 运行信息
     */
    private RunInfo register(Map<String, Object> response, long seq, SoakScenario.Kind kind, String scope,
            String caller, String input, String requestId, String instance) {
        RunInfo info = new RunInfo();
        info.runId = text(response, "runId");
        info.sessionId = text(response, "sessionId");
        info.seq = seq;
        info.kind = kind;
        info.scope = scope;
        info.caller = caller;
        info.input = input;
        info.requestId = requestId;
        info.instance = instance;
        runsById.put(info.runId, info);
        runList.add(info);
        return info;
    }

    /**
     * 协调线程：处理延迟动作、审批、对账裁决、唤醒重试。
     */
    private void coordinatorLoop() {
        long lastApprovals = 0L;
        long lastReconciliations = 0L;
        long lastWake = 0L;
        while (!drainDone) {
            try {
                long now = System.nanoTime();
                processActions(now);
                if (now - lastApprovals >= TimeUnit.MILLISECONDS.toNanos(300L)) {
                    pollApprovals();
                    lastApprovals = now;
                }
                if (now - lastReconciliations >= TimeUnit.SECONDS.toNanos(1L)) {
                    pollReconciliations();
                    lastReconciliations = now;
                }
                if (now - lastWake >= TimeUnit.SECONDS.toNanos(1L)) {
                    retryWakes();
                    lastWake = now;
                }
            } catch (RuntimeException exception) {
                recordError("coordinator:" + exception.getClass().getSimpleName());
            }
            sleepMillis(50L);
        }
    }

    /**
     * 处理到期的取消与重复受理动作。
     *
     * @param now 当前纳秒时刻
     */
    private void processActions(long now) {
        List<PendingAction> copy;
        synchronized (actions) {
            copy = new ArrayList<>(actions);
        }
        for (PendingAction action : copy) {
            if (now < action.dueNanos) {
                continue;
            }
            if ("cancel".equals(action.type)) {
                processCancelAction(action, now);
            } else {
                processDuplicateAction(action, now);
            }
        }
    }

    /**
     * 处理一次运行中取消。
     *
     * @param action 动作
     * @param now    当前纳秒时刻
     */
    private void processCancelAction(PendingAction action, long now) {
        InstanceHandle target = pickAlive(action.submitterInstance);
        Map<String, Object> response = call(target, "/cancel",
                mapOf("runId", action.runId, "reason", "soak cancel running"), Duration.ofSeconds(10L));
        if (ok(response)) {
            count("cancel.result." + text(response, "status"));
            actions.remove(action);
            return;
        }
        action.attempts++;
        recordError("cancel:" + errorOf(response));
        if (action.attempts >= 60 || now - action.dueNanos > TimeUnit.SECONDS.toNanos(30L)) {
            actions.remove(action);
            count("cancel.abandoned");
        } else {
            action.dueNanos = now + TimeUnit.MILLISECONDS.toNanos(300L);
        }
    }

    /**
     * 处理一次重复受理重试。
     *
     * @param action 动作
     * @param now    当前纳秒时刻
     */
    private void processDuplicateAction(PendingAction action, long now) {
        RunInfo info = action.run;
        InstanceHandle target = pickAlive(action.submitterInstance);
        Map<String, Object> response = call(target, "/submit",
                submitBody(info.caller, info.scope, info.input, info.requestId), Duration.ofSeconds(10L));
        if (ok(response)) {
            boolean duplicate = Boolean.TRUE.equals(response.get("duplicate"));
            String runId = text(response, "runId");
            if (duplicate && info.runId.equals(runId)) {
                count("idempotent.hit");
            } else {
                count("idempotent.violation");
            }
            actions.remove(action);
            return;
        }
        action.attempts++;
        recordError("duplicate:" + errorOf(response));
        if (action.attempts >= 60 || now - action.dueNanos > TimeUnit.SECONDS.toNanos(30L)) {
            actions.remove(action);
            count("idempotent.abandoned");
        } else {
            action.dueNanos = now + TimeUnit.MILLISECONDS.toNanos(300L);
        }
    }

    /**
     * 轮询两个作用域的待确认审批并推进。
     */
    private void pollApprovals() {
        for (String scope : List.of(SoakScenario.SCOPE_A, SoakScenario.SCOPE_B)) {
            InstanceHandle target = pickAlive(null);
            if (target == null) {
                return;
            }
            Map<String, Object> response = call(target, "/approvals",
                    mapOf("scope", scope, "status", "PENDING"), Duration.ofSeconds(10L));
            if (!ok(response)) {
                recordError("approvals:" + errorOf(response));
                continue;
            }
            for (Map<String, Object> item : items(response)) {
                String runId = text(item, "runId");
                String callId = text(item, "callId");
                String key = runId + ":" + callId;
                if (handledApprovals.contains(key)) {
                    continue;
                }
                RunInfo info = runsById.get(runId);
                if (info == null) {
                    continue;
                }
                handleApproval(target, info, runId, callId, key);
            }
        }
    }

    /**
     * 推进一条待确认审批：终态运行跳过，等待取消的取消运行，其余按类别批准或拒绝。
     *
     * @param target 实例
     * @param info   运行信息
     * @param runId  运行标识
     * @param callId 调用标识
     * @param key    审批键
     */
    private void handleApproval(InstanceHandle target, RunInfo info, String runId, String callId, String key) {
        Map<String, Object> statusResponse = call(target, "/status", mapOf("runId", runId),
                Duration.ofSeconds(10L));
        if (!ok(statusResponse)) {
            recordError("status:" + errorOf(statusResponse));
            return;
        }
        String status = text(statusResponse, "status");
        if (terminal(status)) {
            handledApprovals.add(key);
            return;
        }
        if (info.kind == SoakScenario.Kind.WRITE_CANCEL_WAIT) {
            InstanceHandle other = pickAlive(target.id);
            Map<String, Object> cancel = call(other, "/cancel",
                    mapOf("runId", runId, "reason", "soak cancel waiting"), Duration.ofSeconds(10L));
            if (ok(cancel)) {
                handledApprovals.add(key);
                count("cancelWaiting.requested");
                count("cancel.result." + text(cancel, "status"));
            } else {
                recordError("cancel:" + errorOf(cancel));
            }
            return;
        }
        String decision = info.kind == SoakScenario.Kind.WRITE_REJECT ? "REJECTED" : "APPROVED";
        InstanceHandle other = pickAlive(target.id);
        Map<String, Object> decided = call(other, "/decide", mapOf("runId", runId, "callId", callId,
                "approver", info.caller, "decision", decision, "reason", "soak"), Duration.ofSeconds(10L));
        if (!ok(decided)) {
            recordError("decide:" + errorOf(decided));
            return;
        }
        String outcome = text(decided, "outcome");
        handledApprovals.add(key);
        if ("DECIDED".equals(outcome) || "DUPLICATE".equals(outcome)) {
            count("approval.decided." + decision);
        } else {
            count("approval.anomaly." + outcome);
        }
    }

    /**
     * 轮询两个作用域的待对账运行并按业务表事实裁决。
     */
    private void pollReconciliations() {
        for (String scope : List.of(SoakScenario.SCOPE_A, SoakScenario.SCOPE_B)) {
            InstanceHandle target = pickAlive(null);
            if (target == null) {
                return;
            }
            Map<String, Object> response = call(target, "/reconciliations", mapOf("scope", scope),
                    Duration.ofSeconds(10L));
            if (!ok(response)) {
                recordError("reconciliations:" + errorOf(response));
                continue;
            }
            for (Map<String, Object> item : items(response)) {
                String runId = text(item, "runId");
                RunInfo info = runsById.get(runId);
                for (Map<String, Object> call : listOfMaps(item.get("calls"))) {
                    String callId = text(call, "callId");
                    String key = runId + ":" + callId;
                    if (handledReconciliations.contains(key)) {
                        continue;
                    }
                    String idempotencyKey = text(call, "idempotencyKey");
                    long notes = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + config.prefix()
                            + SoakScenario.NOTE_SUFFIX + " WHERE note_key = ?", idempotencyKey);
                    String decision = notes > 0L ? "SUCCEEDED" : "FAILED";
                    String decidedBy = info == null ? SoakScenario.SCOPE_A + "-user" : info.caller;
                    InstanceHandle other = pickAlive(target.id);
                    Map<String, Object> reconciled = call(other, "/reconcile", mapOf("runId", runId,
                            "callId", callId, "decidedBy", decidedBy, "decision", decision,
                            "reason", "soak reconcile"), Duration.ofSeconds(10L));
                    if (!ok(reconciled)) {
                        recordError("reconcile:" + errorOf(reconciled));
                        continue;
                    }
                    String outcome = text(reconciled, "outcome");
                    handledReconciliations.add(key);
                    if ("DECIDED".equals(outcome) || "DUPLICATE".equals(outcome)) {
                        count("reconcile." + decision);
                    } else {
                        count("reconcile.anomaly." + outcome);
                    }
                }
            }
        }
    }

    /**
     * 对已裁决但仍在等待的审批重新投递唤醒信号。
     */
    private void retryWakes() {
        String p = config.prefix();
        List<Map<String, Object>> rows = SoakDatabase.queryRows(direct,
                "SELECT r.id AS run_id, r.caller_ref, a.call_id, a.status, a.approver_ref FROM " + p + "_run r"
                        + " JOIN " + p + "_approval a ON a.run_id = r.id"
                        + " WHERE r.status = 'WAITING' AND a.status IN ('APPROVED','REJECTED')");
        long now = System.nanoTime();
        for (Map<String, Object> row : rows) {
            String runId = String.valueOf(row.get("run_id"));
            String callId = String.valueOf(row.get("call_id"));
            String key = runId + ":" + callId;
            AtomicLong last = wakeAttempts.computeIfAbsent(key, ignored -> new AtomicLong());
            long previous = last.get();
            if (now - previous < TimeUnit.SECONDS.toNanos(1L) || !last.compareAndSet(previous, now)) {
                continue;
            }
            String approver = row.get("approver_ref") == null ? String.valueOf(row.get("caller_ref"))
                    : String.valueOf(row.get("approver_ref"));
            String decision = String.valueOf(row.get("status"));
            InstanceHandle target = pickAlive(null);
            Map<String, Object> response = call(target, "/decide", mapOf("runId", runId, "callId", callId,
                    "approver", approver, "decision", decision, "reason", "soak wake retry"),
                    Duration.ofSeconds(10L));
            if (ok(response)) {
                count("wake.retry");
            } else {
                recordError("wake:" + errorOf(response));
            }
        }
    }

    /**
     * 回放线程：扫描新终态运行并按比例入队，串行执行全量回放。
     */
    private void replayLoop() {
        while (!replayStop) {
            try {
                scanTerminalRuns();
                ReplayTask task = replayQueue.poll();
                if (task == null) {
                    sleepMillis(200L);
                    continue;
                }
                activeReplays.incrementAndGet();
                try {
                    executeReplay(task);
                } finally {
                    activeReplays.decrementAndGet();
                }
            } catch (RuntimeException exception) {
                recordError("replay-loop:" + exception.getClass().getSimpleName());
                sleepMillis(200L);
            }
        }
    }

    /**
     * 扫描最近结束的非回放运行，按运行标识取模选择回放样本。
     */
    private void scanTerminalRuns() {
        String p = config.prefix();
        List<Map<String, Object>> rows = SoakDatabase.queryRows(direct, "SELECT id, scope_ref, status FROM "
                + p + "_run WHERE scope_ref IN (?, ?) AND status IN ('COMPLETED','FAILED')"
                + " ORDER BY id DESC LIMIT 200", SoakScenario.SCOPE_A, SoakScenario.SCOPE_B);
        for (Map<String, Object> row : rows) {
            long id = ((Number) row.get("id")).longValue();
            if (!replaySeen.add(id)) {
                continue;
            }
            String status = String.valueOf(row.get("status"));
            boolean selected = id % 10L == 0L || "FAILED".equals(status) && id % 25L == 0L;
            if (selected) {
                ReplayTask task = new ReplayTask();
                task.runId = String.valueOf(id);
                task.scope = String.valueOf(row.get("scope_ref"));
                replayQueue.add(task);
            }
        }
    }

    /**
     * 执行一次全量回放并记录结果；可重试错误最多重试三次。
     *
     * @param task 回放任务
     */
    private void executeReplay(ReplayTask task) {
        InstanceHandle target = pickAlive(null);
        Map<String, Object> response = call(target, "/replay", mapOf("runId", task.runId, "mode", "FULL",
                "scope", task.scope, "idempotencyKey", "soak-replay-" + task.runId), Duration.ofSeconds(120L));
        count("replay.attempted");
        if (!ok(response)) {
            String category = errorOf(response);
            recordError("replay:" + category);
            if (task.attempts < 3 && retryable(category)) {
                task.attempts++;
                sleepMillis(1000L);
                replayQueue.add(task);
            } else {
                count("replay.failed");
            }
            return;
        }
        String replayRunId = text(response, "replayRunId");
        if (replayRunId == null) {
            count("replay.failed");
            count("replay.preflightFailed");
            return;
        }
        replayRunIds.add(replayRunId);
        boolean completed = Boolean.TRUE.equals(response.get("completed"));
        boolean entriesMatch = Boolean.TRUE.equals(response.get("entriesMatch"));
        boolean configMatched = Boolean.TRUE.equals(response.get("configHashMatched"));
        if (completed && entriesMatch && configMatched) {
            count("replay.succeeded");
        } else {
            count("replay.mismatched");
        }
        count("replay.status." + text(response, "status"));
        count("replay.cause." + text(response, "finishCause"));
    }

    /**
     * 未授权探测线程：周期性尝试越权读取、越权裁决与越权受理，确认均被拒绝且没有泄露数据。
     */
    private void probeLoop() {
        int rotation = 0;
        while (!probeStop) {
            try {
                probeOnce(rotation);
            } catch (RuntimeException exception) {
                recordError("probe:" + exception.getClass().getSimpleName());
            }
            rotation++;
            sleepMillis(2000L);
        }
    }

    /**
     * 执行一次越权探测。
     *
     * @param rotation 轮转序号
     */
    private void probeOnce(int rotation) {
        InstanceHandle target = pickAlive(null);
        if (target == null || runList.isEmpty()) {
            return;
        }
        int type = rotation % 6;
        if (type == 0) {
            RunInfo info = runList.get(rotation % runList.size());
            Map<String, Object> response = call(target, "/read-session",
                    mapOf("sessionId", info.sessionId, "caller", SoakScenario.INTRUDER), Duration.ofSeconds(10L));
            evaluateProbe("read-session", response, "REJECTED:PERMISSION_DENIED");
        } else if (type == 1) {
            RunInfo info = runList.get(rotation % runList.size());
            Map<String, Object> response = call(target, "/read-run",
                    mapOf("runId", info.runId, "caller", SoakScenario.INTRUDER), Duration.ofSeconds(10L));
            evaluateProbe("read-run", response, "REJECTED:PERMISSION_DENIED");
        } else if (type == 2) {
            RunInfo info = runList.get(rotation % runList.size());
            String wrongScope = SoakScenario.SCOPE_A.equals(info.scope) ? SoakScenario.SCOPE_B : SoakScenario.SCOPE_A;
            Map<String, Object> response = call(target, "/replay",
                    mapOf("runId", info.runId, "mode", "FULL", "scope", wrongScope), Duration.ofSeconds(10L));
            evaluateProbe("replay-wrong-scope", response, "SCOPE_MISMATCH");
        } else if (type == 3) {
            Map<String, Object> response = call(target, "/approvals",
                    mapOf("scope", SoakScenario.FOREIGN_SCOPE, "status", "PENDING"), Duration.ofSeconds(10L));
            if (ok(response)) {
                count("probe.attempt.read-foreign-scope");
                if (items(response).isEmpty()) {
                    count("probe.blocked.read-foreign-scope");
                } else {
                    count("probe.violation.read-foreign-scope");
                }
            }
        } else if (type == 4) {
            probeUnauthorizedDecision(target);
        } else {
            Map<String, Object> response = call(target, "/submit", submitBody(SoakScenario.INTRUDER,
                    SoakScenario.SCOPE_A, SoakScenario.input(-1L, SoakScenario.Kind.PLAIN, 0L), null),
                    Duration.ofSeconds(10L));
            evaluateProbe("submit-intruder", response, "REJECTED:PERMISSION_DENIED");
        }
    }

    /**
     * 对一条待确认审批用未授权审批人尝试裁决，期望返回未授权且不改变状态。
     *
     * @param target 实例
     */
    private void probeUnauthorizedDecision(InstanceHandle target) {
        List<Map<String, Object>> rows = SoakDatabase.queryRows(direct, "SELECT run_id, call_id FROM "
                + config.prefix() + "_approval WHERE status = 'PENDING' LIMIT 1");
        if (rows.isEmpty()) {
            return;
        }
        Map<String, Object> row = rows.get(0);
        Map<String, Object> response = call(target, "/decide", mapOf(
                "runId", String.valueOf(row.get("run_id")),
                "callId", String.valueOf(row.get("call_id")),
                "approver", SoakScenario.INTRUDER, "decision", "APPROVED", "reason", "soak probe"),
                Duration.ofSeconds(10L));
        if (ok(response)) {
            count("probe.attempt.decide-intruder");
            if ("UNAUTHORIZED".equals(text(response, "outcome"))) {
                count("probe.blocked.decide-intruder");
            } else {
                count("probe.violation.decide-intruder");
            }
        }
    }

    /**
     * 评估一次期望被拒绝的探测响应。
     *
     * @param name     探测名
     * @param response 响应
     * @param expected 期望的错误类别
     */
    private void evaluateProbe(String name, Map<String, Object> response, String expected) {
        if (ok(response)) {
            count("probe.attempt." + name);
            count("probe.violation." + name);
            return;
        }
        if (expected.equals(errorOf(response))) {
            count("probe.attempt." + name);
            count("probe.blocked." + name);
        }
    }

    /**
     * 采样线程：周期拉取实例指标，计算 CPU 与内存峰值，并抽样进程工作集。
     */
    private void samplerLoop() {
        int tick = 0;
        while (!drainDone) {
            for (InstanceHandle instance : instances) {
                if (!instance.alive) {
                    continue;
                }
                Map<String, Object> response = call(instance, "/metrics", null, Duration.ofSeconds(3L));
                if (ok(response)) {
                    updatePeaks(instance.id, response);
                }
            }
            if (tick % 5 == 0) {
                sampleWorkingSet();
            }
            tick++;
            sleepMillis(1000L);
        }
    }

    /**
     * 更新一个实例的资源峰值。
     *
     * @param id       实例标识
     * @param snapshot 指标快照
     */
    private void updatePeaks(String id, Map<String, Object> snapshot) {
        InstancePeak peak = peaks.computeIfAbsent(id, ignored -> new InstancePeak());
        long now = System.nanoTime();
        long cpu = number(snapshot.get("cpuTimeNanos"));
        synchronized (peak) {
            if (peak.lastSampleNanos > 0L && now > peak.lastSampleNanos) {
                long deltaCpu = Math.max(0L, cpu - peak.lastCpuNanos);
                long deltaWall = now - peak.lastSampleNanos;
                double percent = 100.0D * (double) deltaCpu / (double) deltaWall;
                peak.cpuPercentPeak = Math.max(peak.cpuPercentPeak, percent);
            }
            peak.lastSampleNanos = now;
            peak.lastCpuNanos = cpu;
            peak.cpuTimeNanos = cpu;
            peak.heapUsedPeak = Math.max(peak.heapUsedPeak, number(snapshot.get("heapUsed")));
            peak.heapCommittedPeak = Math.max(peak.heapCommittedPeak, number(snapshot.get("heapCommitted")));
            peak.threadPeak = Math.max(peak.threadPeak, number(snapshot.get("threadCount")));
            peak.peakThreadCount = Math.max(peak.peakThreadCount, number(snapshot.get("peakThreadCount")));
            peak.pid = number(snapshot.get("pid"));
            peak.lastSnapshot = new LinkedHashMap<>(snapshot);
        }
    }

    /**
     * 抽样实例进程的工作集内存，仅在本机任务列表命令可用时生效。
     */
    private void sampleWorkingSet() {
        if (!System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win")) {
            return;
        }
        for (InstanceHandle instance : instances) {
            if (!instance.alive) {
                continue;
            }
            InstancePeak peak = peaks.get(instance.id);
            if (peak == null || peak.pid <= 0L) {
                continue;
            }
            long bytes = tasklistWorkingSet(peak.pid);
            if (bytes > 0L) {
                synchronized (peak) {
                    peak.workingSetPeak = Math.max(peak.workingSetPeak, bytes);
                }
            }
        }
    }

    /**
     * 通过任务列表命令读取进程工作集字节数。
     *
     * @param pid 进程标识
     * @return 字节数，读取失败时为零
     */
    private static long tasklistWorkingSet(long pid) {
        try {
            Process process = new ProcessBuilder("tasklist", "/FI", "PID eq " + pid, "/FO", "CSV", "/NH")
                    .redirectErrorStream(true).start();
            String line = "";
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                String current = reader.readLine();
                if (current != null) {
                    line = current;
                }
            }
            process.waitFor(5L, TimeUnit.SECONDS);
            if (!line.contains("\",")) {
                return 0L;
            }
            String[] parts = line.split("\",\"");
            if (parts.length < 5) {
                return 0L;
            }
            String memory = parts[4].replace("\"", "").replace("K", "").replace(",", "").trim();
            return Long.parseLong(memory) * 1024L;
        } catch (IOException | InterruptedException | NumberFormatException exception) {
            if (exception instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return 0L;
        }
    }

    /**
     * 对账并生成报告。
     *
     * @return 报告映射
     * @throws IOException 写报告失败
     */
    private Map<String, Object> reconcileAndReport() throws IOException {
        Map<String, Object> report = new LinkedHashMap<>();
        Map<String, Long> invariants = new LinkedHashMap<>();
        String p = config.prefix();
        report.put("candidate", candidateInfo());
        report.put("config", configInfo());
        report.put("timing", timingInfo());
        report.put("load", loadInfo());
        Map<String, Long> runsByStatus = countBy(p, "run", "status");
        Map<String, Long> runsByFinishCause = countBy(p, "run", "COALESCE(finish_cause,'NONE')");
        report.put("runsByStatus", runsByStatus);
        report.put("runsByFinishCause", runsByFinishCause);
        report.put("runsByKindAndStatus", runsByKindAndStatus());
        report.put("entriesByType", countBy(p, "entry", "type"));
        report.put("toolLedgerByStatus", countBy(p, "tool_call", "status"));
        report.put("approvalsByStatus", countBy(p, "approval", "status"));
        report.put("reconciliationsByDecision", countBy(p, "reconciliation", "decision"));
        report.put("quotaUsage", quotaUsageRows());
        report.put("notes", SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + SoakScenario.NOTE_SUFFIX));
        report.put("writeAttempts", SoakDatabase.queryLong(direct,
                "SELECT COUNT(*) FROM " + p + SoakScenario.WRITE_ATTEMPT_SUFFIX));
        List<Map<String, Object>> sortedFaults = new ArrayList<>(faultEvents);
        sortedFaults.sort((left, right) -> Long.compare(number(left.get("index")), number(right.get("index"))));
        report.put("faults", sortedFaults);
        report.put("resources", resourceInfo());
        report.put("probes", probeInfo());
        report.put("replay", replayInfo());
        report.put("scenes", new ArrayList<>(sceneFiles));

        long nonTerminal = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + "_run"
                + " WHERE status NOT IN ('COMPLETED','FAILED','CANCELLED')");
        long pendingBindings = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + "_run"
                + " WHERE quota_bind_state = 'PENDING'");
        long quotaLeases = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + "_quota_lease");
        long activeLeases = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + "_session"
                + " WHERE owner_token IS NOT NULL AND lease_until IS NOT NULL AND lease_until > ?",
                LocalDateTime.now());
        long lingeringOwners = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + "_session"
                + " WHERE owner_token IS NOT NULL");
        long orphanRuns = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + "_run r"
                + " LEFT JOIN " + p + "_session s ON s.id = r.session_id WHERE s.id IS NULL");
        long orphanEntries = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + "_entry e"
                + " LEFT JOIN " + p + "_run r ON r.id = e.run_id WHERE r.id IS NULL");
        long orphanLedgers = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + "_tool_call t"
                + " LEFT JOIN " + p + "_run r ON r.id = t.run_id WHERE r.id IS NULL");
        long orphanApprovals = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + "_approval a"
                + " LEFT JOIN " + p + "_run r ON r.id = a.run_id WHERE r.id IS NULL");
        long pendingReconciliations = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + "_run r"
                + " JOIN " + p + "_tool_call t ON t.run_id = r.id AND t.status = 'DISPATCHING'"
                + " WHERE r.finish_cause = 'RECONCILIATION_REQUIRED'"
                + " AND NOT EXISTS (SELECT 1 FROM " + p + "_reconciliation c"
                + " WHERE c.run_id = r.id AND c.call_id = t.call_id)");
        invariants.put("nonTerminalRuns", nonTerminal);
        invariants.put("pendingQuotaBindings", pendingBindings);
        invariants.put("quotaLeases", quotaLeases);
        invariants.put("activeSessionLeases", activeLeases);
        invariants.put("lingeringSessionOwnerTokens", lingeringOwners);
        invariants.put("orphanRunsWithoutSession", orphanRuns);
        invariants.put("orphanEntriesWithoutRun", orphanEntries);
        invariants.put("orphanLedgersWithoutRun", orphanLedgers);
        invariants.put("orphanApprovalsWithoutRun", orphanApprovals);
        invariants.put("pendingReconciliations", pendingReconciliations);
        invariants.put("pendingReplays", (long) replayQueue.size() + activeReplays.get());
        invariants.put("drainTimedOut", drainTimedOut ? 1L : 0L);

        invariants.put("intruderSessions", SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p
                + "_session WHERE owner_ref = ?", SoakScenario.INTRUDER));
        invariants.put("intruderRuns", SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p
                + "_run WHERE caller_ref = ?", SoakScenario.INTRUDER));
        invariants.put("intruderApprovals", SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p
                + "_approval WHERE approver_ref = ?", SoakScenario.INTRUDER));
        invariants.put("unauthorizedViolations", probeCount("probe.violation."));
        invariants.put("duplicateViolations", resultCount("idempotent.violation"));
        invariants.put("approvalAnomalies", resultCountByPrefix("approval.anomaly."));
        invariants.put("reconcileAnomalies", resultCountByPrefix("reconcile.anomaly."));
        invariants.put("cancelAbandoned", resultCount("cancel.abandoned"));
        invariants.put("idempotentAbandoned", resultCount("idempotent.abandoned"));

        Map<String, Object> writeReconciliation = reconcileWrites(p, invariants);
        report.put("writeReconciliation", writeReconciliation);
        Map<String, Object> quotaReconciliation = reconcileQuotaAndUsage(p, invariants);
        report.put("quotaReconciliation", quotaReconciliation);
        Map<String, Object> takeover = reconcileTakeover(p, invariants);
        report.put("takeover", takeover);
        Map<String, Object> replayCheck = reconcileReplay(p, invariants);
        report.put("replayReconciliation", replayCheck);

        List<String> failures = new ArrayList<>();
        for (Map.Entry<String, Long> entry : invariants.entrySet()) {
            if (entry.getValue() != 0L) {
                failures.add(entry.getKey() + "=" + entry.getValue());
            }
        }
        if (config.faultsEnabled() && (resultCount("fault.kill") == 0L || resultCount("fault.storage") == 0L)) {
            failures.add("faultEvidenceMissing");
        }
        if (config.duration().compareTo(Duration.ofMinutes(60L)) >= 0L) {
            long activeMillis = (stopNanos - startNanos) / 1_000_000L;
            if (activeMillis < Duration.ofMinutes(60L).toMillis()) {
                failures.add("durationBelowSixtyMinutes=" + activeMillis);
            }
        }
        report.put("invariants", invariants);
        report.put("failures", failures);
        Files.createDirectories(config.reportPath().getParent());
        Files.writeString(config.reportPath(), codec.encode(report), StandardCharsets.UTF_8);
        log("report written path=" + config.reportPath().getFileName() + " failures=" + failures);
        return report;
    }

    /**
     * 写业务对账：备注、尝试记录、台账、审批与对账裁决逐项核对。
     *
     * @param p         表前缀
     * @param invariants 不变量映射
     * @return 对账摘要
     */
    private Map<String, Object> reconcileWrites(String p, Map<String, Long> invariants) {
        Map<String, Object> summary = new LinkedHashMap<>();
        long duplicateAttempts = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p
                + SoakScenario.WRITE_ATTEMPT_SUFFIX + " WHERE duplicated = TRUE");
        long normalAttempts = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p
                + SoakScenario.WRITE_ATTEMPT_SUFFIX + " WHERE duplicated = FALSE");
        Map<String, Map<String, Object>> notes = new LinkedHashMap<>();
        for (Map<String, Object> row : SoakDatabase.queryRows(direct, "SELECT note_key, run_id, call_id FROM "
                + p + SoakScenario.NOTE_SUFFIX)) {
            notes.put(String.valueOf(row.get("note_key")), row);
        }
        Map<String, String> toolResults = new HashMap<>();
        Map<String, long[]> assistantUsage = new HashMap<>();
        List<Map<String, Object>> entries = SoakDatabase.queryRows(direct, "SELECT run_id, type, call_id, payload"
                + " FROM " + p + "_entry WHERE type IN ('tool.result','message.assistant') ORDER BY id");
        for (Map<String, Object> row : entries) {
            String runId = String.valueOf(row.get("run_id"));
            String type = String.valueOf(row.get("type"));
            String payload = String.valueOf(row.get("payload"));
            if ("tool.result".equals(type)) {
                EntryPayload.ToolResult result = codec.decode(payload, EntryPayload.ToolResult.class);
                String key = runId + ":" + result.callId();
                if (toolResults.containsKey(key)) {
                    invariants.merge("duplicateToolResultEntries", 1L, Long::sum);
                }
                toolResults.put(key, result.status().name());
            } else {
                EntryPayload.AssistantMessage message = codec.decode(payload, EntryPayload.AssistantMessage.class);
                long[] usage = assistantUsage.computeIfAbsent(runId, ignored -> new long[2]);
                usage[0] += message.usage().inputTokens();
                usage[1] += message.usage().outputTokens();
            }
        }
        Map<String, String> approvals = new HashMap<>();
        List<Map<String, Object>> approvalRows = SoakDatabase.queryRows(direct, "SELECT run_id, call_id, tool_name,"
                + " status FROM " + p + "_approval");
        for (Map<String, Object> row : approvalRows) {
            approvals.put(row.get("run_id") + ":" + row.get("call_id"), String.valueOf(row.get("status")));
        }
        Map<String, String> runStatuses = new HashMap<>();
        for (Map<String, Object> row : SoakDatabase.queryRows(direct, "SELECT id, status FROM " + p + "_run")) {
            runStatuses.put(String.valueOf(row.get("id")), String.valueOf(row.get("status")));
        }
        Map<String, String> reconciliations = new HashMap<>();
        for (Map<String, Object> row : SoakDatabase.queryRows(direct, "SELECT run_id, call_id, decision FROM "
                + p + "_reconciliation")) {
            reconciliations.put(row.get("run_id") + ":" + row.get("call_id"), String.valueOf(row.get("decision")));
        }
        Map<String, String> ledgerByIdempotency = new HashMap<>();
        List<Map<String, Object>> writeLedgers = new ArrayList<>();
        for (Map<String, Object> row : SoakDatabase.queryRows(direct, "SELECT run_id, call_id, tool_name, status,"
                + " idempotency_key FROM " + p + "_tool_call")) {
            if (!SoakScenario.TOOL_WRITE.equals(row.get("tool_name"))) {
                continue;
            }
            writeLedgers.add(row);
            ledgerByIdempotency.put(String.valueOf(row.get("idempotency_key")), String.valueOf(row.get("status")));
        }
        long unexplainedNotes = 0L;
        long unapprovedNotes = 0L;
        long unexpectedNotesForFailedWrites = 0L;
        long missingNotesForSuccessfulWrites = 0L;
        long unexplainedDispatching = 0L;
        long replayWrites = 0L;
        Map<String, String> runScopes = new HashMap<>();
        for (Map<String, Object> row : SoakDatabase.queryRows(direct, "SELECT id, scope_ref FROM " + p + "_run")) {
            runScopes.put(String.valueOf(row.get("id")), String.valueOf(row.get("scope_ref")));
        }
        for (Map.Entry<String, Map<String, Object>> entry : notes.entrySet()) {
            String noteKey = entry.getKey();
            String runId = String.valueOf(entry.getValue().get("run_id"));
            String callId = String.valueOf(entry.getValue().get("call_id"));
            String runCall = runId + ":" + callId;
            String approval = approvals.get(runCall);
            String reconciliation = reconciliations.get(runCall);
            boolean approved = "APPROVED".equals(approval) || "SUCCEEDED".equals(reconciliation);
            if (!approved) {
                unapprovedNotes++;
            }
            if (!ledgerByIdempotency.containsKey(noteKey)) {
                unexplainedNotes++;
            }
            String scope = runScopes.get(runId);
            if (scope != null && scope.startsWith("replay:")) {
                replayWrites++;
            }
        }
        for (Map<String, Object> ledger : writeLedgers) {
            String runId = String.valueOf(ledger.get("run_id"));
            String callId = String.valueOf(ledger.get("call_id"));
            String status = String.valueOf(ledger.get("status"));
            String idempotencyKey = String.valueOf(ledger.get("idempotency_key"));
            String runCall = runId + ":" + callId;
            if ("FINISHED".equals(status)) {
                String result = toolResults.get(runCall);
                if (result == null) {
                    invariants.merge("writeLedgerWithoutResult", 1L, Long::sum);
                } else if (ToolStatus.SUCCEEDED.name().equals(result)) {
                    if (!notes.containsKey(idempotencyKey)) {
                        missingNotesForSuccessfulWrites++;
                    }
                } else if (notes.containsKey(idempotencyKey)) {
                    unexpectedNotesForFailedWrites++;
                }
            } else if ("DISPATCHING".equals(status)) {
                String decision = reconciliations.get(runCall);
                if (decision == null) {
                    unexplainedDispatching++;
                } else if ("SUCCEEDED".equals(decision)) {
                    if (!notes.containsKey(idempotencyKey)) {
                        missingNotesForSuccessfulWrites++;
                    }
                } else if (notes.containsKey(idempotencyKey)) {
                    unexpectedNotesForFailedWrites++;
                }
            } else if (notes.containsKey(idempotencyKey)) {
                unexpectedNotesForFailedWrites++;
            }
        }
        long approvedWritesCancelled = 0L;
        long approvedWritesWithoutNote = 0L;
        long approvedWritesWithoutNoteUnexplained = 0L;
        for (Map<String, Object> row : approvalRows) {
            if (!SoakScenario.TOOL_WRITE.equals(row.get("tool_name"))
                    || !"APPROVED".equals(String.valueOf(row.get("status")))) {
                continue;
            }
            String runId = String.valueOf(row.get("run_id"));
            String runCall = runId + ":" + row.get("call_id");
            if (notes.containsKey(runCall)) {
                continue;
            }
            approvedWritesWithoutNote++;
            String runStatus = runStatuses.getOrDefault(runId, "MISSING");
            if ("CANCELLED".equals(runStatus)) {
                approvedWritesCancelled++;
                continue;
            }
            String result = toolResults.get(runCall);
            boolean explainedByToolFailure = result != null && !ToolStatus.SUCCEEDED.name().equals(result);
            if ("COMPLETED".equals(runStatus) && !explainedByToolFailure) {
                approvedWritesWithoutNoteUnexplained++;
            }
        }
        long noteAttemptMismatch = Math.abs(normalAttempts - notes.size());
        summary.put("notes", notes.size());
        summary.put("normalAttempts", normalAttempts);
        summary.put("duplicateAttempts", duplicateAttempts);
        summary.put("writeLedgers", writeLedgers.size());
        summary.put("approvedWriteCalls", approvals.values().stream().filter("APPROVED"::equals).count());
        summary.put("approvedWritesWithoutNote", approvedWritesWithoutNote);
        summary.put("approvedWritesCancelled", approvedWritesCancelled);
        summary.put("approvedWritesWithoutNoteUnexplained", approvedWritesWithoutNoteUnexplained);
        invariants.put("approvedWritesCancelled", approvedWritesCancelled);
        invariants.put("approvedWritesWithoutNoteUnexplained", approvedWritesWithoutNoteUnexplained);
        invariants.put("duplicateWrites", duplicateAttempts);
        invariants.put("noteAttemptMismatch", noteAttemptMismatch);
        invariants.put("unexplainedNotes", unexplainedNotes);
        invariants.put("unapprovedNotes", unapprovedNotes);
        invariants.put("unexpectedNotesForFailedWrites", unexpectedNotesForFailedWrites);
        invariants.put("missingNotesForSuccessfulWrites", missingNotesForSuccessfulWrites);
        invariants.put("unexplainedDispatchingLedgers", unexplainedDispatching);
        invariants.put("replayWrites", replayWrites);
        summary.put("duplicateWrites", duplicateAttempts);
        summary.put("unexplainedNotes", unexplainedNotes);
        summary.put("unapprovedNotes", unapprovedNotes);
        summary.put("unexpectedNotesForFailedWrites", unexpectedNotesForFailedWrites);
        summary.put("missingNotesForSuccessfulWrites", missingNotesForSuccessfulWrites);
        summary.put("unexplainedDispatchingLedgers", unexplainedDispatching);
        summary.put("replayWrites", replayWrites);
        summary.put("assistantUsageRuns", assistantUsage.size());
        summary.put("toolResults", toolResults.size());
        return summary;
    }

    /**
     * 配额与运行用量对账：按作用域与周期比较配额计数与运行事实，并核对运行用量与助手条目用量。
     *
     * @param p          表前缀
     * @param invariants 不变量映射
     * @return 对账摘要
     */
    private Map<String, Object> reconcileQuotaAndUsage(String p, Map<String, Long> invariants) {
        Map<String, Object> summary = new LinkedHashMap<>();
        Map<String, long[]> expected = new HashMap<>();
        Map<String, long[]> assistantUsage = new HashMap<>();
        for (Map<String, Object> row : SoakDatabase.queryRows(direct, "SELECT run_id, payload FROM " + p
                + "_entry WHERE type = 'message.assistant'")) {
            String runId = String.valueOf(row.get("run_id"));
            EntryPayload.AssistantMessage message = codec.decode(String.valueOf(row.get("payload")),
                    EntryPayload.AssistantMessage.class);
            long[] usage = assistantUsage.computeIfAbsent(runId, ignored -> new long[2]);
            usage[0] += message.usage().inputTokens();
            usage[1] += message.usage().outputTokens();
        }
        long nonReplayRuns = 0L;
        long replayRuns = 0L;
        long successorRuns = 0L;
        long bindingAnomalies = 0L;
        long runUsageDiffs = 0L;
        for (Map<String, Object> row : SoakDatabase.queryRows(direct, "SELECT id, scope_ref, status,"
                + " quota_bind_state, token_in, token_out, created_at, resume_from_run_id FROM " + p + "_run")) {
            String runId = String.valueOf(row.get("id"));
            String scope = String.valueOf(row.get("scope_ref"));
            String binding = String.valueOf(row.get("quota_bind_state"));
            long input = number(row.get("token_in"));
            long output = number(row.get("token_out"));
            long[] assistant = assistantUsage.getOrDefault(runId, new long[] {0L, 0L});
            if (assistant[0] != input || assistant[1] != output) {
                runUsageDiffs++;
            }
            if (scope.startsWith("replay:")) {
                replayRuns++;
                if (!"NONE".equals(binding)) {
                    bindingAnomalies++;
                }
                continue;
            }
            nonReplayRuns++;
            if (!"BOUND".equals(binding)) {
                if (row.get("resume_from_run_id") != null) {
                    successorRuns++;
                    continue;
                }
                bindingAnomalies++;
                continue;
            }
            LocalDateTime local = localDateTime(row.get("created_at"));
            Instant instant = local.atZone(ZoneId.systemDefault()).toInstant();
            LocalDateTime period = LocalDateTime.ofInstant(instant.truncatedTo(ChronoUnit.DAYS),
                    ZoneId.systemDefault());
            String key = scope + "|" + period;
            long[] counters = expected.computeIfAbsent(key, ignored -> new long[2]);
            counters[0] += 1L;
            counters[1] += input + output;
        }
        Map<String, long[]> actual = new HashMap<>();
        for (Map<String, Object> row : SoakDatabase.queryRows(direct, "SELECT scope_ref, period_start, runs, tokens"
                + " FROM " + p + "_quota_usage")) {
            String scope = String.valueOf(row.get("scope_ref"));
            LocalDateTime period = localDateTime(row.get("period_start"));
            long[] counters = actual.computeIfAbsent(scope + "|" + period, ignored -> new long[2]);
            counters[0] += number(row.get("runs"));
            counters[1] += number(row.get("tokens"));
        }
        long diffs = 0L;
        Set<String> keys = new LinkedHashSet<>();
        keys.addAll(expected.keySet());
        keys.addAll(actual.keySet());
        List<String> details = new ArrayList<>();
        for (String key : keys) {
            long[] want = expected.getOrDefault(key, new long[] {0L, 0L});
            long[] got = actual.getOrDefault(key, new long[] {0L, 0L});
            if (want[0] != got[0] || want[1] != got[1]) {
                diffs++;
                details.add(key + " expected=" + want[0] + "/" + want[1] + " actual=" + got[0] + "/" + got[1]);
            }
        }
        invariants.put("nonReplayRunsWithoutQuotaBinding", bindingAnomalies);
        invariants.put("unexplainedQuotaDiffs", diffs);
        invariants.put("unexplainedRunUsageDiffs", runUsageDiffs);
        summary.put("nonReplayRuns", nonReplayRuns);
        summary.put("replayRuns", replayRuns);
        summary.put("successorRuns", successorRuns);
        summary.put("expectedScopes", expected.size());
        summary.put("actualScopes", actual.size());
        summary.put("quotaDiffs", diffs);
        summary.put("quotaDiffDetails", details);
        summary.put("runUsageDiffs", runUsageDiffs);
        return summary;
    }

    /**
     * 接管对账：统计被打断的运行与续跑条目，并逐条核对杀进程探针。
     *
     * @param p          表前缀
     * @param invariants 不变量映射
     * @return 接管摘要
     */
    private Map<String, Object> reconcileTakeover(String p, Map<String, Long> invariants) {
        Map<String, Object> summary = new LinkedHashMap<>();
        long interruptedRuns = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p
                + "_run WHERE interruptions > 0");
        long resumedEntries = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p
                + "_entry WHERE type = 'run.resumed'");
        long takeoverResumedEntries = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p
                + "_entry WHERE type = 'run.resumed' AND payload LIKE '%TAKEOVER%'");
        long failedRestarts = 0L;
        long probeTotal = 0L;
        long probeVerified = 0L;
        List<Map<String, Object>> killSummaries = new ArrayList<>();
        for (Map<String, Object> event : new ArrayList<>(faultEvents)) {
            if (!"process-kill".equals(event.get("type"))) {
                continue;
            }
            if (!Boolean.TRUE.equals(event.get("restarted"))) {
                failedRestarts++;
            }
            List<?> probes = (List<?>) event.get("probeRunIds");
            List<String> statuses = new ArrayList<>();
            long verified = 0L;
            if (probes != null) {
                for (Object probe : probes) {
                    probeTotal++;
                    String runId = String.valueOf(probe);
                    List<Map<String, Object>> rows = SoakDatabase.queryRows(direct, "SELECT status, interruptions"
                            + " FROM " + p + "_run WHERE id = ?", Long.parseLong(runId));
                    long resumed = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + "_entry"
                            + " WHERE run_id = ? AND type = 'run.resumed' AND payload LIKE '%TAKEOVER%'",
                            Long.parseLong(runId));
                    if (!rows.isEmpty()) {
                        String status = String.valueOf(rows.get(0).get("status"));
                        long interruptions = number(rows.get(0).get("interruptions"));
                        statuses.add(runId + ":" + status + ":" + interruptions + ":" + resumed);
                        if ("COMPLETED".equals(status) && resumed >= 1L) {
                            verified++;
                            probeVerified++;
                        }
                    } else {
                        statuses.add(runId + ":MISSING");
                    }
                }
            }
            event.put("probeStatuses", statuses);
            event.put("verifiedProbes", verified);
            Map<String, Object> killSummary = new LinkedHashMap<>();
            killSummary.put("index", event.get("index"));
            killSummary.put("victim", event.get("victim"));
            killSummary.put("probeRunIds", probes);
            killSummary.put("verifiedProbes", verified);
            killSummaries.add(killSummary);
        }
        invariants.put("failedInstanceRestarts", failedRestarts);
        invariants.put("unverifiedTakeoverProbes", probeTotal - probeVerified);
        long missingTakeover = config.faultsEnabled() && resultCount("fault.kill") > 0L
                && takeoverResumedEntries == 0L ? 1L : 0L;
        invariants.put("missingTakeoverEvidence", missingTakeover);
        summary.put("interruptedRuns", interruptedRuns);
        summary.put("resumedEntries", resumedEntries);
        summary.put("takeoverResumedEntries", takeoverResumedEntries);
        summary.put("probeTotal", probeTotal);
        summary.put("probeVerified", probeVerified);
        summary.put("killEvents", killSummaries);
        return summary;
    }

    /**
     * 回放对账：核对持久报告数量、完整性与回放运行事实。
     *
     * @param p          表前缀
     * @param invariants 不变量映射
     * @return 回放摘要
     */
    private Map<String, Object> reconcileReplay(String p, Map<String, Long> invariants) {
        Map<String, Object> summary = new LinkedHashMap<>();
        long reports = 0L;
        long anomalies = 0L;
        long explainedDifferences = 0L;
        for (Map<String, Object> row : SoakDatabase.queryRows(direct, "SELECT report_json FROM " + p
                + "_replay_report")) {
            reports++;
            try {
                ReplayReport report = codec.decode(String.valueOf(row.get("report_json")), ReplayReport.class);
                if (!report.completed() || !report.configHashMatched()) {
                    anomalies++;
                } else if (!report.entriesMatch()) {
                    if (explainedReplayDifference(report)) {
                        explainedDifferences++;
                    } else {
                        anomalies++;
                    }
                }
            } catch (RuntimeException exception) {
                anomalies++;
            }
        }
        long replayRuns = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p
                + "_run WHERE scope_ref LIKE 'replay:%'");
        long nonTerminalReplayRuns = SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p
                + "_run WHERE scope_ref LIKE 'replay:%' AND status NOT IN ('COMPLETED','FAILED','CANCELLED')");
        long reportCountMismatch = Math.abs(reports - replayRunIds.size());
        invariants.put("replayReportAnomalies", anomalies);
        invariants.put("replayReportCountMismatch", reportCountMismatch);
        invariants.put("nonTerminalReplayRuns", nonTerminalReplayRuns);
        summary.put("reports", reports);
        summary.put("explainedReplayDifferences", explainedDifferences);
        summary.put("driverReplayRuns", replayRunIds.size());
        summary.put("replayRuns", replayRuns);
        summary.put("replayAttempts", resultCount("replay.attempted"));
        summary.put("replaySucceeded", resultCount("replay.succeeded"));
        summary.put("replayMismatched", resultCount("replay.mismatched"));
        summary.put("replayFailed", resultCount("replay.failed"));
        return summary;
    }

    /**
     * 判断回放条目差异是否已解释：全量回放不复制 run.resumed 生命周期条目，接管过的运行会出现对应的序列位移。
     *
     * @param report 回放报告
     * @return 差异由续跑生命周期条目解释时为 true
     */
    private static boolean explainedReplayDifference(ReplayReport report) {
        if (report.entryDifferences().isEmpty()) {
            return false;
        }
        for (ReplayReport.EntryDifference difference : report.entryDifferences()) {
            if (String.valueOf(difference.recorded()).contains("run.resumed")) {
                return true;
            }
        }
        return false;
    }

    /**
     * 候选版本与制品指纹。
     *
     * @return 候选信息
     */
    private Map<String, Object> candidateInfo() {
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("projectVersion", projectVersion());
        info.put("gitCommit", gitOutput("rev-parse", "HEAD"));
        info.put("gitDirty", !gitOutput("status", "--porcelain").isBlank());
        info.put("artifactFingerprint", artifactFingerprint());
        info.put("fingerprintScope", "holdfast-core/target/classes,holdfast-store-jdbc/target/classes");
        info.put("jdbcSchemaVersion", SoakDatabase.queryLong(direct, "SELECT MAX(version) FROM "
                + config.prefix() + "_schema_version"));
        info.put("javaVersion", System.getProperty("java.version", ""));
        info.put("os", System.getProperty("os.name", "") + " " + System.getProperty("os.arch", ""));
        info.put("availableProcessors", Runtime.getRuntime().availableProcessors());
        return info;
    }

    /**
     * 运行配置摘要。
     *
     * @return 配置信息
     */
    private Map<String, Object> configInfo() {
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("durationMillis", config.duration().toMillis());
        info.put("seed", config.seed());
        info.put("ratePerSecond", config.ratePerSecond());
        info.put("instances", 2);
        info.put("prefix", config.prefix());
        info.put("leaseMillis", config.leaseMillis());
        info.put("heartbeatMillis", config.heartbeatMillis());
        info.put("scanMillis", config.scanMillis());
        info.put("approvalTimeoutMillis", config.approvalTimeoutMillis());
        info.put("temporaryTtlMillis", config.temporaryTtlMillis());
        info.put("expiryScanMillis", config.expiryScanMillis());
        info.put("maxConcurrentRuns", config.maxConcurrentRuns());
        info.put("slowMillis", config.slowMillis());
        info.put("drainTimeoutMillis", config.drainTimeout().toMillis());
        info.put("faultsEnabled", config.faultsEnabled());
        info.put("mix", Map.of("plain", 30, "read", 15, "writeApprove", 10, "writeReject", 5,
                "writeCancelWait", 4, "slow", 12, "cancelRunning", 8, "fail", 6, "dupRetry", 10));
        return info;
    }

    /**
     * 时间与排空摘要。
     *
     * @return 时间信息
     */
    private Map<String, Object> timingInfo() {
        Map<String, Object> info = new LinkedHashMap<>();
        long activeMillis = (stopNanos - startNanos) / 1_000_000L;
        long drainMillis = (drainedNanos - stopNanos) / 1_000_000L;
        info.put("startedAt", startedAt == null ? "" : startedAt.toString());
        info.put("stoppedAt", stoppedAt == null ? "" : stoppedAt.toString());
        info.put("drainedAt", drainedAt == null ? "" : drainedAt.toString());
        info.put("activeDurationMillis", activeMillis);
        info.put("drainMillis", drainMillis);
        info.put("drainTimedOut", drainTimedOut);
        info.put("acceptedPerSecond", activeMillis == 0L ? 0.0D
                : (double) resultCount("submit.accepted") * 1000.0D / (double) activeMillis);
        info.put("terminalRunsPerSecond", activeMillis == 0L ? 0.0D
                : (double) totalRuns() * 1000.0D / (double) activeMillis);
        return info;
    }

    /**
     * 负载计数摘要。
     *
     * @return 计数映射
     */
    private Map<String, Object> loadInfo() {
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("submissionsAttempted", seqCounter.get());
        info.put("submissionsAccepted", resultCount("submit.accepted"));
        info.put("submissionsRejected", resultCountByPrefix("submit.error."));
        info.put("cancelsRequested", resultCountByPrefix("cancel.result."));
        info.put("cancelsWaiting", resultCount("cancelWaiting.requested"));
        info.put("approvalsDecidedApproved", resultCount("approval.decided.APPROVED"));
        info.put("approvalsDecidedRejected", resultCount("approval.decided.REJECTED"));
        info.put("idempotentHits", resultCount("idempotent.hit"));
        info.put("reconciliationsSucceeded", resultCount("reconcile.SUCCEEDED"));
        info.put("reconciliationsFailed", resultCount("reconcile.FAILED"));
        info.put("replaysSucceeded", resultCount("replay.succeeded"));
        info.put("wakeRetries", resultCount("wake.retry"));
        info.put("allResults", snapshotCounts(resultCounts));
        return info;
    }

    /**
     * 资源峰值摘要。
     *
     * @return 资源信息
     */
    private Map<String, Object> resourceInfo() {
        Map<String, Object> info = new LinkedHashMap<>();
        Map<String, Object> perInstance = new LinkedHashMap<>();
        double totalCpuPeak = 0.0D;
        long totalHeapPeak = 0L;
        long totalWorkingSetPeak = 0L;
        long totalCpuTimeMillis = 0L;
        for (Map.Entry<String, InstancePeak> entry : peaks.entrySet()) {
            InstancePeak peak = entry.getValue();
            Map<String, Object> item = new LinkedHashMap<>();
            synchronized (peak) {
                item.put("cpuPercentPeak", round2(peak.cpuPercentPeak));
                item.put("cpuTimeMillisTotal", peak.cpuTimeNanos / 1_000_000L);
                item.put("heapUsedPeakBytes", peak.heapUsedPeak);
                item.put("heapCommittedPeakBytes", peak.heapCommittedPeak);
                item.put("workingSetPeakBytes", peak.workingSetPeak);
                item.put("threadPeak", peak.threadPeak);
                item.put("jvmPeakThreadCount", peak.peakThreadCount);
                item.put("lastMetrics", peak.lastSnapshot);
                totalCpuPeak += peak.cpuPercentPeak;
                totalHeapPeak += peak.heapUsedPeak;
                totalWorkingSetPeak += peak.workingSetPeak;
                totalCpuTimeMillis += peak.cpuTimeNanos / 1_000_000L;
            }
            perInstance.put(entry.getKey(), item);
        }
        info.put("perInstance", perInstance);
        info.put("totalCpuPercentPeak", round2(totalCpuPeak));
        info.put("totalHeapUsedPeakBytes", totalHeapPeak);
        info.put("totalWorkingSetPeakBytes", totalWorkingSetPeak);
        info.put("totalCpuTimeMillis", totalCpuTimeMillis);
        return info;
    }

    /**
     * 未授权探测摘要。
     *
     * @return 探测信息
     */
    private Map<String, Object> probeInfo() {
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("attempts", probeCount("probe.attempt."));
        info.put("blocked", probeCount("probe.blocked."));
        info.put("violations", probeCount("probe.violation."));
        info.put("byType", snapshotWithPrefix("probe."));
        return info;
    }

    /**
     * 回放摘要。
     *
     * @return 回放信息
     */
    private Map<String, Object> replayInfo() {
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("attempted", resultCount("replay.attempted"));
        info.put("succeeded", resultCount("replay.succeeded"));
        info.put("mismatched", resultCount("replay.mismatched"));
        info.put("failed", resultCount("replay.failed"));
        info.put("preflightFailed", resultCount("replay.preflightFailed"));
        info.put("replayRunIds", replayRunIds.size());
        info.put("byStatus", snapshotWithPrefix("replay.status."));
        info.put("byFinishCause", snapshotWithPrefix("replay.cause."));
        return info;
    }

    /**
     * 按运行类别与终态统计驱动登记过的运行。
     *
     * @return 统计映射
     */
    private Map<String, Long> runsByKindAndStatus() {
        Map<String, String> statuses = new HashMap<>();
        for (Map<String, Object> row : SoakDatabase.queryRows(direct, "SELECT id, status FROM " + config.prefix()
                + "_run")) {
            statuses.put(String.valueOf(row.get("id")), String.valueOf(row.get("status")));
        }
        Map<String, Long> counts = new LinkedHashMap<>();
        for (RunInfo info : runList) {
            String status = statuses.getOrDefault(info.runId, "MISSING");
            counts.merge(info.kind.name() + ":" + status, 1L, Long::sum);
        }
        return counts;
    }

    /**
     * 按表与列统计计数。
     *
     * @param prefix 表前缀
     * @param table  表后缀
     * @param column 列表达式
     * @return 计数映射
     */
    private Map<String, Long> countBy(String prefix, String table, String column) {
        Map<String, Long> counts = new LinkedHashMap<>();
        for (Map<String, Object> row : SoakDatabase.queryRows(direct, "SELECT " + column + " AS k, COUNT(*) AS c"
                + " FROM " + prefix + "_" + table + " GROUP BY " + column + " ORDER BY k")) {
            counts.put(String.valueOf(row.get("k")), number(row.get("c")));
        }
        return counts;
    }

    /**
     * 配额用量行摘要。
     *
     * @return 行列表
     */
    private List<Map<String, Object>> quotaUsageRows() {
        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map<String, Object> row : SoakDatabase.queryRows(direct, "SELECT scope_ref, period_start, runs, tokens"
                + " FROM " + config.prefix() + "_quota_usage ORDER BY scope_ref, period_start")) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("scopeRef", String.valueOf(row.get("scope_ref")));
            item.put("periodStart", String.valueOf(row.get("period_start")));
            item.put("runs", number(row.get("runs")));
            item.put("tokens", number(row.get("tokens")));
            rows.add(item);
        }
        return rows;
    }

    /**
     * 总运行数，包含回放运行。
     *
     * @return 运行总数
     */
    private long totalRuns() {
        return SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + config.prefix() + "_run");
    }

    /**
     * 写一条进度行。
     *
     * @param now 当前纳秒时刻
     */
    private void progressLine(long now) {
        log("progress elapsed=" + ((now - startNanos) / 1_000_000_000L) + "s accepted="
                + resultCount("submit.accepted") + " rejected=" + resultCountByPrefix("submit.error.")
                + " cancels=" + resultCountByPrefix("cancel.result.") + " approvals="
                + resultCountByPrefix("approval.decided.") + " reconciles="
                + (resultCount("reconcile.SUCCEEDED") + resultCount("reconcile.FAILED")) + " replays="
                + resultCount("replay.attempted") + " probes=" + probeCount("probe.attempt.") + " errors="
                + errorTotal());
    }

    /**
     * 捕获一份脱敏现场：只有计数、标识与错误类别，不含正文、参数或凭据。
     *
     * @param name  现场名
     * @param extra 附加字段
     */
    private void captureScene(String name, Map<String, Object> extra) {
        Map<String, Object> scene = new LinkedHashMap<>();
        scene.put("capturedAt", Instant.now().toString());
        scene.put("name", name);
        scene.put("details", new LinkedHashMap<>(extra));
        try {
            String p = config.prefix();
            scene.put("runsByStatus", countBy(p, "run", "status"));
            scene.put("entriesByType", countBy(p, "entry", "type"));
            scene.put("toolLedgerByStatus", countBy(p, "tool_call", "status"));
            scene.put("approvalsByStatus", countBy(p, "approval", "status"));
            scene.put("quotaLeases", SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p + "_quota_lease"));
            scene.put("notes", SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p
                    + SoakScenario.NOTE_SUFFIX));
            scene.put("writeAttempts", SoakDatabase.queryLong(direct, "SELECT COUNT(*) FROM " + p
                    + SoakScenario.WRITE_ATTEMPT_SUFFIX));
            scene.put("driverErrors", errorsSnapshot());
        } catch (RuntimeException exception) {
            scene.put("sceneError", exception.getClass().getSimpleName());
        }
        String fileName = "scene-" + name.replaceAll("[^A-Za-z0-9_-]", "-") + "-" + System.currentTimeMillis()
                + ".json";
        try {
            Files.writeString(config.logDir().resolve(fileName), codec.encode(scene), StandardCharsets.UTF_8);
            sceneFiles.add(fileName);
        } catch (IOException exception) {
            recordError("scene-write:" + exception.getClass().getSimpleName());
        }
    }

    /**
     * 追加一行日志到进度文件。
     *
     * @param line 日志行
     */
    private void log(String line) {
        try {
            Files.writeString(config.logDir().resolve("progress.log"), Instant.now() + " " + line + "\n",
                    StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException ignored) {
            // 进度日志写失败不影响主流程。
        }
    }

    /**
     * 选一个存活实例；给定时优先选另一个，以便跨实例操作。
     *
     * @param preferred 给定实例标识，可空
     * @return 实例，全部不可用时为空
     */
    private InstanceHandle pickAlive(String preferred) {
        List<InstanceHandle> healthy = new ArrayList<>();
        for (InstanceHandle instance : instances) {
            if (instance.alive && !instance.down) {
                healthy.add(instance);
            }
        }
        if (healthy.isEmpty()) {
            for (InstanceHandle instance : instances) {
                if (instance.alive) {
                    healthy.add(instance);
                }
            }
        }
        if (healthy.isEmpty()) {
            return null;
        }
        if (preferred == null) {
            int index = Math.floorMod(roundRobin.getAndIncrement(), healthy.size());
            return healthy.get(index);
        }
        for (InstanceHandle instance : healthy) {
            if (!instance.id.equals(preferred)) {
                return instance;
            }
        }
        return healthy.get(0);
    }

    /**
     * 按标识取实例。
     *
     * @param id 实例标识
     * @return 实例
     */
    private InstanceHandle instance(String id) {
        for (InstanceHandle instance : instances) {
            if (instance.id.equals(id)) {
                return instance;
            }
        }
        throw new IllegalArgumentException("未知实例：" + id);
    }

    /**
     * 调用实例控制端口。
     *
     * @param target  实例
     * @param path    路径
     * @param body    请求体，GET 时为空
     * @param timeout 超时
     * @return 响应映射
     */
    private Map<String, Object> call(InstanceHandle target, String path, Map<String, Object> body, Duration timeout) {
        if (target == null || !target.alive) {
            return error("NO_INSTANCE");
        }
        try {
            HttpRequest.Builder builder = HttpRequest.newBuilder(
                    URI.create("http://127.0.0.1:" + target.port + path)).timeout(timeout);
            if (body == null) {
                builder.GET();
            } else {
                builder.header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(codec.encode(body), StandardCharsets.UTF_8));
            }
            HttpResponse<String> response = http.send(builder.build(),
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() != 200) {
                return error("HTTP_STATUS:" + response.statusCode());
            }
            return codec.decode(response.body(), Map.class);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return error("HTTP_INTERRUPTED");
        } catch (IOException | RuntimeException exception) {
            return error("HTTP_IO:" + exception.getClass().getSimpleName());
        }
    }

    /**
     * 拼出提交请求体。
     *
     * @param caller    调用者
     * @param scope     作用域
     * @param input     输入
     * @param requestId 请求标识，可空
     * @return 请求体
     */
    private static Map<String, Object> submitBody(String caller, String scope, String input, String requestId) {
        Map<String, Object> body = mapOf("caller", caller, "scope", scope, "input", input);
        if (requestId != null) {
            body.put("requestId", requestId);
        }
        return body;
    }

    /**
     * 构造有序键值映射。
     *
     * @param keyValues 键值交替
     * @return 映射
     */
    private static Map<String, Object> mapOf(Object... keyValues) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int index = 0; index + 1 < keyValues.length; index += 2) {
            map.put(String.valueOf(keyValues[index]), keyValues[index + 1]);
        }
        return map;
    }

    /**
     * 判断响应是否成功。
     *
     * @param response 响应
     * @return 成功时为 true
     */
    private static boolean ok(Map<String, Object> response) {
        return Boolean.TRUE.equals(response.get("ok"));
    }

    /**
     * 取响应错误类别。
     *
     * @param response 响应
     * @return 错误类别
     */
    private static String errorOf(Map<String, Object> response) {
        Object value = response.get("error");
        return value == null ? "UNKNOWN" : String.valueOf(value);
    }

    /**
     * 取文本字段。
     *
     * @param map 映射
     * @param key 键
     * @return 文本，缺失时为空
     */
    private static String text(Map<String, Object> map, String key) {
        Object value = map.get(key);
        return value == null ? null : String.valueOf(value);
    }

    /**
     * 取长整数。
     *
     * @param value 值
     * @return 长整数，无法转换时为零
     */
    private static long number(Object value) {
        return value instanceof Number number ? number.longValue() : 0L;
    }

    /**
     * 取响应里的条目列表。
     *
     * @param response 响应
     * @return 条目列表
     */
    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> items(Map<String, Object> response) {
        Object value = response.get("items");
        return value instanceof List<?> list ? (List<Map<String, Object>>) list : List.of();
    }

    /**
     * 把对象转成映射列表。
     *
     * @param value 值
     * @return 映射列表
     */
    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> listOfMaps(Object value) {
        return value instanceof List<?> list ? (List<Map<String, Object>>) list : List.of();
    }

    /**
     * 把数据库读出的时间值转成本地时间。
     *
     * @param value 时间值
     * @return 本地时间
     */
    private static LocalDateTime localDateTime(Object value) {
        if (value instanceof LocalDateTime local) {
            return local;
        }
        return LocalDateTime.parse(String.valueOf(value).replace(' ', 'T'));
    }

    /**
     * 判断运行状态是否终态。
     *
     * @param status 状态文本
     * @return 终态时为 true
     */
    private static boolean terminal(String status) {
        return "COMPLETED".equals(status) || "FAILED".equals(status) || "CANCELLED".equals(status);
    }

    /**
     * 判断错误类别是否可重试。
     *
     * @param category 错误类别
     * @return 可重试时为 true
     */
    private static boolean retryable(String category) {
        return category.startsWith("STORAGE") || category.startsWith("HTTP_IO") || "NO_INSTANCE".equals(category)
                || "HTTP_INTERRUPTED".equals(category);
    }

    /**
     * 取一个结果计数。
     *
     * @param key 键
     * @return 计数
     */
    private long resultCount(String key) {
        AtomicLong value = resultCounts.get(key);
        return value == null ? 0L : value.get();
    }

    /**
     * 取所有以给定前缀开头的结果计数之和。
     *
     * @param prefix 前缀
     * @return 合计
     */
    private long resultCountByPrefix(String prefix) {
        long sum = 0L;
        for (Map.Entry<String, AtomicLong> entry : resultCounts.entrySet()) {
            if (entry.getKey().startsWith(prefix)) {
                sum += entry.getValue().get();
            }
        }
        return sum;
    }

    /**
     * 累加一个结果计数。
     *
     * @param key 键
     */
    private void count(String key) {
        resultCounts.computeIfAbsent(key, ignored -> new AtomicLong()).incrementAndGet();
    }

    /**
     * 取以给定前缀开头的探测计数之和。
     *
     * @param prefix 前缀
     * @return 合计
     */
    private long probeCount(String prefix) {
        return resultCountByPrefix(prefix);
    }

    /**
     * 记录一个错误类别。
     *
     * @param key 类别
     */
    private void recordError(String key) {
        errorCounts.computeIfAbsent(key, ignored -> new AtomicLong()).incrementAndGet();
    }

    /**
     * 错误类别快照。
     *
     * @return 映射
     */
    private Map<String, Object> errorsSnapshot() {
        Map<String, Object> map = new LinkedHashMap<>();
        errorCounts.forEach((key, value) -> map.put(key, value.get()));
        return map;
    }

    /**
     * 计算两个错误快照之间的增量。
     *
     * @param before 之前
     * @param after  之后
     * @return 增量映射
     */
    private static Map<String, Object> errorsDelta(Map<String, Object> before, Map<String, Object> after) {
        Map<String, Object> delta = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : after.entrySet()) {
            long afterValue = number(entry.getValue());
            long beforeValue = number(before.get(entry.getKey()));
            if (afterValue > beforeValue) {
                delta.put(entry.getKey(), afterValue - beforeValue);
            }
        }
        return delta;
    }

    /**
     * 错误总数。
     *
     * @return 合计
     */
    private long errorTotal() {
        long sum = 0L;
        for (AtomicLong value : errorCounts.values()) {
            sum += value.get();
        }
        return sum;
    }

    /**
     * 把计数映射转成文本键值映射。
     *
     * @param source 源映射
     * @return 快照
     */
    private static Map<String, Object> snapshotCounts(Map<String, AtomicLong> source) {
        Map<String, Object> map = new LinkedHashMap<>();
        source.forEach((key, value) -> map.put(key, value.get()));
        return map;
    }

    /**
     * 取以给定前缀开头的计数快照。
     *
     * @param prefix 前缀
     * @return 快照
     */
    private Map<String, Object> snapshotWithPrefix(String prefix) {
        Map<String, Object> map = new LinkedHashMap<>();
        resultCounts.forEach((key, value) -> {
            if (key.startsWith(prefix)) {
                map.put(key.substring(prefix.length()), value.get());
            }
        });
        return map;
    }

    /**
     * 当前相对启动的毫秒数。
     *
     * @return 毫秒数
     */
    private long elapsedMillis() {
        return startNanos == 0L ? 0L : (System.nanoTime() - startNanos) / 1_000_000L;
    }

    /**
     * 四舍五入到两位小数。
     *
     * @param value 原值
     * @return 结果
     */
    private static double round2(double value) {
        return Math.round(value * 100.0D) / 100.0D;
    }

    /**
     * 读一个实例自报的错误类别快照。
     *
     * @param id 实例标识
     * @return 错误类别映射
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> instanceErrors(String id) {
        Map<String, Object> response = call(instance(id), "/metrics", null, Duration.ofSeconds(3L));
        Object errors = response.get("errors");
        if (ok(response) && errors instanceof Map<?, ?> map) {
            return new LinkedHashMap<>((Map<String, Object>) map);
        }
        return new LinkedHashMap<>();
    }

    /**
     * 安静休眠。
     *
     * @param millis 毫秒数
     */
    private static void sleepMillis(long millis) {
        try {
            Thread.sleep(Math.max(1L, millis));
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 读项目版本号。
     *
     * @return 版本号
     */
    private static String projectVersion() {
        try {
            Path pom = repoRoot().resolve("pom.xml");
            String content = Files.readString(pom, StandardCharsets.UTF_8);
            int start = content.indexOf("<version>");
            if (start < 0) {
                return "";
            }
            int end = content.indexOf("</version>", start);
            return end < 0 ? "" : content.substring(start + "<version>".length(), end).trim();
        } catch (IOException exception) {
            return "";
        }
    }

    /**
     * 计算核心与存储适配器编译产物的指纹。
     *
     * @return SHA-256 十六进制文本
     */
    private static String artifactFingerprint() {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            Path root = repoRoot();
            for (String module : List.of("holdfast-core", "holdfast-store-jdbc")) {
                Path classes = root.resolve(module).resolve("target/classes");
                if (!Files.isDirectory(classes)) {
                    continue;
                }
                try (Stream<Path> files = Files.walk(classes)) {
                    for (Path file : files.filter(Files::isRegularFile).sorted().toList()) {
                        String relative = root.relativize(file).toString().replace('\\', '/');
                        digest.update(relative.getBytes(StandardCharsets.UTF_8));
                        digest.update((byte) 0);
                        digest.update(Files.readAllBytes(file));
                    }
                }
            }
            StringBuilder hex = new StringBuilder();
            for (byte value : digest.digest()) {
                hex.append(String.format("%02x", value));
            }
            return hex.toString();
        } catch (IOException | NoSuchAlgorithmException exception) {
            return "";
        }
    }

    /**
     * 执行一条 git 命令并返回输出。
     *
     * @param args 参数
     * @return 输出，失败时为空串
     */
    private static String gitOutput(String... args) {
        try {
            List<String> command = new ArrayList<>();
            command.add("git");
            command.addAll(List.of(args));
            Process process = new ProcessBuilder(command).directory(repoRoot().toFile())
                    .redirectErrorStream(true).start();
            String output;
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                output = reader.readLine();
            }
            process.waitFor(5L, TimeUnit.SECONDS);
            return output == null ? "" : output.trim();
        } catch (IOException | InterruptedException exception) {
            if (exception instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return "";
        }
    }

    /**
     * 定位仓库根目录。
     *
     * @return 根目录
     */
    private static Path repoRoot() {
        Path cursor = Path.of(System.getProperty("basedir", System.getProperty("user.dir")))
                .toAbsolutePath().normalize();
        while (cursor != null) {
            if (Files.isRegularFile(cursor.resolve("pom.xml"))
                    && Files.isDirectory(cursor.resolve("holdfast-core"))) {
                return cursor;
            }
            cursor = cursor.getParent();
        }
        return Path.of(System.getProperty("user.dir")).toAbsolutePath().normalize();
    }

    /**
     * 构造失败响应映射。
     *
     * @param category 错误类别
     * @return 响应映射
     */
    private static Map<String, Object> error(String category) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("ok", Boolean.FALSE);
        map.put("error", category);
        return map;
    }

    /**
     * 一个实例进程与其故障代理。
     *
     * @author liushuo
     * @date 2026/12/27
     */
    private final class InstanceHandle {

        /** 实例标识。 */
        private final String id;

        /** 故障代理。 */
        private final FaultProxy proxy;

        /** 进程日志文件。 */
        private final Path logFile;

        /** 实例进程。 */
        private volatile Process process;

        /** 控制端口。 */
        private volatile int port;

        /** 是否存活。 */
        private volatile boolean alive;

        /** 是否处于存储故障态。 */
        private volatile boolean down;

        /**
         * 构造实例句柄。
         *
         * @param id    实例标识
         * @param proxy 故障代理
         */
        private InstanceHandle(String id, FaultProxy proxy) {
            this.id = id;
            this.proxy = proxy;
            this.logFile = config.logDir().resolve("instance-" + id + ".log");
        }

        /**
         * 启动实例进程并等待健康检查通过。
         *
         * @throws IOException 启动或端口文件失败
         */
        private void start() throws IOException {
            Path portFile = Files.createTempFile("soak-" + id + "-", ".port");
            Files.writeString(portFile, "", StandardCharsets.UTF_8);
            List<String> command = new ArrayList<>();
            command.add(javaExecutable());
            command.add("-Xmx256m");
            command.add("-Dfile.encoding=UTF-8");
            command.add("-cp");
            command.add(classpath());
            command.add(SoakInstanceMain.class.getName());
            command.add("instance=" + id);
            command.add("url=" + proxyJdbcUrl(proxy.port()));
            command.add("user=" + config.mysqlUser());
            command.add("password=" + config.mysqlPassword());
            command.add("prefix=" + config.prefix());
            command.add("portFile=" + portFile.toAbsolutePath());
            command.add("leaseMs=" + config.leaseMillis());
            command.add("heartbeatMs=" + config.heartbeatMillis());
            command.add("scanMs=" + config.scanMillis());
            command.add("approvalTimeoutMs=" + config.approvalTimeoutMillis());
            command.add("temporaryTtlMs=" + config.temporaryTtlMillis());
            command.add("expiryScanMs=" + config.expiryScanMillis());
            command.add("maxConcurrentRuns=" + config.maxConcurrentRuns());
            command.add("slowMs=" + config.slowMillis());
            ProcessBuilder builder = new ProcessBuilder(command);
            builder.redirectErrorStream(true);
            builder.redirectOutput(ProcessBuilder.Redirect.appendTo(logFile.toFile()));
            Process started = builder.start();
            this.process = started;
            try {
                int boundPort = awaitPort(started, portFile);
                this.port = boundPort;
                this.alive = true;
                awaitHealth(started);
            } catch (IOException | RuntimeException exception) {
                this.alive = false;
                started.destroyForcibly();
                try {
                    started.waitFor(5L, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
                throw exception;
            }
        }

        /**
         * 等实例把端口写进文件。
         *
         * @param started  进程
         * @param portFile 端口文件
         * @return 端口
         * @throws IOException 读取失败
         */
        private int awaitPort(Process started, Path portFile) throws IOException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(300L);
            while (System.nanoTime() < deadline) {
                if (!started.isAlive()) {
                    throw new IOException("实例 " + id + " 提前退出，退出码 " + started.exitValue());
                }
                String text = Files.readString(portFile, StandardCharsets.UTF_8).trim();
                if (!text.isEmpty()) {
                    try {
                        return Integer.parseInt(text);
                    } catch (NumberFormatException ignored) {
                        // 端口文件尚未写完，下一轮再读。
                    }
                }
                sleepMillis(50L);
            }
            throw new IOException("实例 " + id + " 未在时限内写出端口");
        }

        /**
         * 等健康检查通过。
         *
         * @param started 进程
         * @throws IOException 健康检查失败
         */
        private void awaitHealth(Process started) throws IOException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(300L);
            while (System.nanoTime() < deadline) {
                if (!started.isAlive()) {
                    alive = false;
                    throw new IOException("实例 " + id + " 健康检查前退出，退出码 " + started.exitValue());
                }
                Map<String, Object> response = call(this, "/health", null, Duration.ofSeconds(3L));
                if (ok(response)) {
                    return;
                }
                sleepMillis(100L);
            }
            alive = false;
            throw new IOException("实例 " + id + " 健康检查超时");
        }

        /**
         * 强杀进程。
         */
        private void kill() {
            Process current = process;
            alive = false;
            if (current == null) {
                return;
            }
            current.destroyForcibly();
            try {
                current.waitFor(10L, TimeUnit.SECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }

        /**
         * 请求优雅停机，超时后强杀。
         */
        private void stopGracefully() {
            if (alive) {
                call(this, "/shutdown", mapOf(), Duration.ofSeconds(3L));
            }
            Process current = process;
            alive = false;
            if (current == null) {
                return;
            }
            try {
                if (!current.waitFor(5L, TimeUnit.SECONDS)) {
                    current.destroyForcibly();
                    current.waitFor(5L, TimeUnit.SECONDS);
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                current.destroyForcibly();
            }
        }

        /**
         * 关闭代理并确保进程结束。
         */
        private void close() {
            alive = false;
            Process current = process;
            if (current != null && current.isAlive()) {
                current.destroyForcibly();
            }
            proxy.close();
        }
    }

    /**
     * 一次已受理运行的驱动侧信息。
     *
     * @author liushuo
     * @date 2026/12/27
     */
    private static final class RunInfo {

        /** 运行标识。 */
        private String runId;

        /** 会话标识。 */
        private String sessionId;

        /** 提交序号。 */
        private long seq;

        /** 输入类别。 */
        private SoakScenario.Kind kind;

        /** 作用域。 */
        private String scope;

        /** 调用者。 */
        private String caller;

        /** 输入文本。 */
        private String input;

        /** 请求标识，可空。 */
        private String requestId;

        /** 受理实例。 */
        private String instance;
    }

    /**
     * 一个延迟动作：运行中取消或重复受理。
     *
     * @author liushuo
     * @date 2026/12/27
     */
    private static final class PendingAction {

        /** 动作类型。 */
        private String type;

        /** 运行标识。 */
        private String runId;

        /** 运行信息，重复受理时使用。 */
        private RunInfo run;

        /** 受理实例。 */
        private String submitterInstance;

        /** 到期纳秒时刻。 */
        private long dueNanos;

        /** 已重试次数。 */
        private int attempts;

        /**
         * 造一个取消动作。
         *
         * @param runId    运行标识
         * @param instance 受理实例
         * @param dueNanos 到期时刻
         * @return 动作
         */
        private static PendingAction cancel(String runId, String instance, long dueNanos) {
            PendingAction action = new PendingAction();
            action.type = "cancel";
            action.runId = runId;
            action.submitterInstance = instance;
            action.dueNanos = dueNanos;
            return action;
        }

        /**
         * 造一个重复受理动作。
         *
         * @param run      运行信息
         * @param instance 受理实例
         * @param dueNanos 到期时刻
         * @return 动作
         */
        private static PendingAction duplicate(RunInfo run, String instance, long dueNanos) {
            PendingAction action = new PendingAction();
            action.type = "duplicate";
            action.run = run;
            action.runId = run.runId;
            action.submitterInstance = instance;
            action.dueNanos = dueNanos;
            return action;
        }
    }

    /**
     * 一个计划中的故障动作。
     *
     * @author liushuo
     * @date 2026/12/27
     */
    private static final class FaultAction {

        /** 动作类型：kill 或 storage。 */
        private String type;

        /** 相对启动的纳秒偏移。 */
        private long offsetNanos;

        /** 目标实例标识。 */
        private List<String> targets;

        /** 存储故障持续纳秒数。 */
        private long durationNanos;

        /** 事件序号。 */
        private int index;

        /**
         * 造一个杀进程动作。
         *
         * @param total      总时长纳秒
         * @param fraction   比例
         * @param target     目标实例
         * @param index      事件序号
         * @return 动作
         */
        private static FaultAction kill(long total, double fraction, String target, int index) {
            FaultAction action = new FaultAction();
            action.type = "kill";
            action.offsetNanos = (long) (total * fraction);
            action.targets = List.of(target);
            action.durationNanos = 0L;
            action.index = index;
            return action;
        }

        /**
         * 造一个存储故障动作。
         *
         * @param total         总时长纳秒
         * @param fraction      比例
         * @param targets       目标实例
         * @param durationMillis 持续毫秒数
         * @param index         事件序号
         * @return 动作
         */
        private static FaultAction storage(long total, double fraction, List<String> targets,
                long durationMillis, int index) {
            FaultAction action = new FaultAction();
            action.type = "storage";
            action.offsetNanos = (long) (total * fraction);
            action.targets = new ArrayList<>(targets);
            action.durationNanos = TimeUnit.MILLISECONDS.toNanos(durationMillis);
            action.index = index;
            return action;
        }
    }

    /**
     * 一个正在生效的存储故障。
     *
     * @author liushuo
     * @date 2026/12/27
     */
    private static final class StorageDown {

        /** 事件记录。 */
        private final Map<String, Object> event;

        /** 对应动作。 */
        private final FaultAction action;

        /** 恢复纳秒时刻。 */
        private final long restoreAtNanos;

        /** 故障开始前的错误快照。 */
        private final Map<String, Object> beforeErrors;

        /** 故障开始前各目标实例自报的错误快照。 */
        private final Map<String, Map<String, Object>> beforeInstanceErrors;

        /**
         * 构造存储故障状态。
         *
         * @param event                事件
         * @param action               动作
         * @param restoreAtNanos       恢复时刻
         * @param beforeErrors         开始前驱动错误快照
         * @param beforeInstanceErrors 开始前实例自报错误快照
         */
        private StorageDown(Map<String, Object> event, FaultAction action, long restoreAtNanos,
                Map<String, Object> beforeErrors, Map<String, Map<String, Object>> beforeInstanceErrors) {
            this.event = event;
            this.action = action;
            this.restoreAtNanos = restoreAtNanos;
            this.beforeErrors = beforeErrors;
            this.beforeInstanceErrors = beforeInstanceErrors;
        }
    }

    /**
     * 一个待执行的回放任务。
     *
     * @author liushuo
     * @date 2026/12/27
     */
    private static final class ReplayTask {

        /** 原运行标识。 */
        private String runId;

        /** 原运行作用域。 */
        private String scope;

        /** 已重试次数。 */
        private int attempts;
    }

    /**
     * 一个实例的资源峰值累计。
     *
     * @author liushuo
     * @date 2026/12/27
     */
    private static final class InstancePeak {

        /** 上次采样纳秒时刻。 */
        private long lastSampleNanos;

        /** 上次采样 CPU 纳秒数。 */
        private long lastCpuNanos;

        /** 累计 CPU 纳秒数。 */
        private long cpuTimeNanos;

        /** CPU 使用率峰值百分比。 */
        private double cpuPercentPeak;

        /** 堆使用峰值字节数。 */
        private long heapUsedPeak;

        /** 堆已提交峰值字节数。 */
        private long heapCommittedPeak;

        /** 工作集峰值字节数。 */
        private long workingSetPeak;

        /** 线程数峰值。 */
        private long threadPeak;

        /** JVM 记录的线程峰值。 */
        private long peakThreadCount;

        /** 进程标识。 */
        private long pid;

        /** 最近一次指标快照。 */
        private Map<String, Object> lastSnapshot = new LinkedHashMap<>();
    }

    /**
     * 当前进程的 Java 可执行文件。
     *
     * @return 路径
     */
    private static String javaExecutable() {
        String name = System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win") ? "java.exe"
                : "java";
        return Path.of(System.getProperty("java.home"), "bin", name).toString();
    }

    /**
     * 当前测试进程的类路径，传给子进程。
     *
     * @return 类路径
     */
    private static String classpath() {
        return System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
    }
}
