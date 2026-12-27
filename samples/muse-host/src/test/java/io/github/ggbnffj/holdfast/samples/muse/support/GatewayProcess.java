package io.github.ggbnffj.holdfast.samples.muse.support;

import io.github.ggbnffj.holdfast.samples.musegateway.MuseGatewayMain;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * 在独立进程里启动真实 Spring Cloud Gateway：干净类路径、随机端口、端口经临时文件回传。
 *
 * 测试接缝说明：网关进程的类路径去掉 Spring MVC，避免网关拒绝与 Servlet 栈同进程；
 * 配置名由启动入口改成 muse-gateway，不会读到宿主的 application.yml。
 *
 * @author liushuo
 * @date 2026/12/07
 */
public final class GatewayProcess implements AutoCloseable {

    /** 端口文件等待间隔。 */
    private static final long PORT_POLL_MILLIS = 25L;

    /** 网关进程就绪上限，给慢磁盘或高负载环境留出类加载与启动时间。 */
    private static final Duration START_TIMEOUT = Duration.ofSeconds(120L);

    /** 类路径过滤：网关进程里不能出现 Spring MVC。 */
    private static final String SPRING_MVC = "spring-webmvc";

    /** 网关空闲超时，必须大于内核首字与空闲超时。 */
    private static final Duration RESPONSE_TIMEOUT = Duration.ofSeconds(30L);

    /** 网关进程。 */
    private final Process process;

    /** 端口文件。 */
    private final Path portFile;

    /** 网关端口。 */
    private final int port;

    /**
     * 用进程、端口文件与端口构造。
     *
     * @param process  进程
     * @param portFile 端口文件
     * @param port     端口
     */
    private GatewayProcess(Process process, Path portFile, int port) {
        this.process = process;
        this.portFile = portFile;
        this.port = port;
    }

    /**
     * 启动网关，转发到给定宿主端口。
     *
     * @param hostPort 宿主端口
     * @return 网关进程
     * @throws Exception 启动失败
     */
    public static GatewayProcess start(int hostPort) throws Exception {
        Path portFile = Files.createTempFile("muse-gateway-", ".port");
        List<String> command = new ArrayList<>();
        command.add(javaExecutable());
        command.add("-cp");
        command.add(gatewayClasspath());
        command.add("-Dmuse.gateway.backend=http://127.0.0.1:" + hostPort);
        command.add("-Dmuse.gateway.port-file=" + portFile.toAbsolutePath());
        command.add("-Dspring.cloud.gateway.httpclient.response-timeout=" + RESPONSE_TIMEOUT.toSeconds() + "s");
        command.add(MuseGatewayMain.class.getName());
        ProcessBuilder builder = new ProcessBuilder(command);
        builder.redirectErrorStream(true);
        Process process = builder.start();
        try {
            int port = awaitPort(process, portFile);
            return new GatewayProcess(process, portFile, port);
        } catch (Exception exception) {
            process.destroyForcibly();
            try {
                Files.deleteIfExists(portFile);
            } catch (IOException ignored) {
                // 清理失败不覆盖原始异常。
            }
            throw exception;
        }
    }

    /**
     * 网关端口。
     *
     * @return 端口
     */
    public int port() {
        return port;
    }

    /**
     * 等网关把端口写进文件。
     *
     * @param process  进程
     * @param portFile 端口文件
     * @return 端口
     * @throws Exception 进程提前结束或超时
     */
    private static int awaitPort(Process process, Path portFile) throws Exception {
        StringBuilder log = new StringBuilder();
        Thread pump = new Thread(() -> {
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    synchronized (log) {
                        if (log.length() < 8192) {
                            log.append(line).append('\n');
                        }
                    }
                }
            } catch (IOException ignored) {
                // 进程关闭时读取结束。
            }
        }, "muse-gateway-output");
        pump.setDaemon(true);
        pump.start();
        long deadline = System.nanoTime() + START_TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            if (!process.isAlive()) {
                throw new IllegalStateException("网关进程提前结束，退出码 " + process.exitValue() + "：\n" + snapshot(log));
            }
            try {
                String text = Files.readString(portFile, StandardCharsets.UTF_8).trim();
                if (!text.isEmpty()) {
                    return Integer.parseInt(text);
                }
            } catch (IOException | NumberFormatException ignored) {
                // 端口文件可能正被写入，下一轮再读。
            }
            Thread.sleep(PORT_POLL_MILLIS);
        }
        throw new IllegalStateException("网关进程未在时限内就绪：\n" + snapshot(log));
    }

    /**
     * 取一份进程日志快照。
     *
     * @param log 日志
     * @return 文本
     */
    private static String snapshot(StringBuilder log) {
        synchronized (log) {
            return log.toString();
        }
    }

    /**
     * 网关子进程的类路径：复用测试类路径，去掉 Spring MVC。
     *
     * @return 类路径
     */
    private static String gatewayClasspath() {
        String separator = System.getProperty("path.separator");
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        return Arrays.stream(classpath.split(Pattern.quote(separator)))
                .filter(entry -> !entry.toLowerCase(Locale.ROOT).contains(SPRING_MVC))
                .collect(Collectors.joining(separator));
    }

    /**
     * 当前 JDK 的 java 可执行文件。
     *
     * @return 路径
     */
    private static String javaExecutable() {
        String name = System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win")
                ? "java.exe" : "java";
        return Path.of(System.getProperty("java.home"), "bin", name).toString();
    }

    /**
     * 关闭网关进程并清理端口文件。
     */
    @Override
    public void close() {
        process.destroy();
        try {
            if (!process.waitFor(5L, TimeUnit.SECONDS)) {
                process.destroyForcibly();
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            process.destroyForcibly();
        }
        try {
            Files.deleteIfExists(portFile);
        } catch (IOException ignored) {
            // 临时文件清理失败不影响结论。
        }
    }
}
