package io.github.ggbnffj.holdfast.store.jdbc.soak;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 本机故障代理：把实例到隔离数据库的 TCP 连接转发到真实端口，可按需切断并拒绝新连接。
 *
 * 职责说明：
 * 只监听本机回环地址并转发到给定的数据库端口，不改动数据库本身，也不接触其他主机或库。
 * 进入故障态时关闭全部在途连接，并把新接入的连接立即关闭；恢复后新连接正常转发。
 *
 * 约束说明：
 * 每个代理只服务一个实例；关闭代理后线程池退出，不遗留监听端口。
 *
 * @author liushuo
 * @date 2026/12/27
 */
final class FaultProxy implements AutoCloseable {

    /** 缓冲区大小。 */
    private static final int BUFFER_SIZE = 8192;

    /** 转发线程池上限。 */
    private static final int MAX_PUMP_THREADS = 256;

    /** 线程空闲存活秒数。 */
    private static final long THREAD_KEEP_ALIVE_SECONDS = 30L;

    /** 建连超时毫秒数。 */
    private static final int CONNECT_TIMEOUT_MILLIS = 2000;

    /** 代理名。 */
    private final String name;

    /** 真实目标地址。 */
    private final InetSocketAddress target;

    /** 监听套接字。 */
    private final ServerSocket server;

    /** 转发线程池。 */
    private final ThreadPoolExecutor pumps;

    /** 接收连接的线程池。 */
    private final ThreadPoolExecutor acceptor;

    /** 在途套接字集合。 */
    private final Set<Socket> active = ConcurrentHashMap.newKeySet();

    /** 是否处于故障态。 */
    private final AtomicBoolean down = new AtomicBoolean();

    /** 是否已关闭。 */
    private final AtomicBoolean closed = new AtomicBoolean();

    /** 接受连接数。 */
    private final AtomicLong accepted = new AtomicLong();

    /** 故障态拒绝连接数。 */
    private final AtomicLong rejected = new AtomicLong();

    /** 被切断的在途套接字数。 */
    private final AtomicLong cutSockets = new AtomicLong();

    /** 故障注入次数。 */
    private final AtomicLong downEvents = new AtomicLong();

    /**
     * 启动代理。
     *
     * @param name       代理名
     * @param targetHost 目标主机
     * @param targetPort 目标端口
     * @throws IOException 绑定或启动失败
     */
    FaultProxy(String name, String targetHost, int targetPort) throws IOException {
        this.name = name;
        this.target = new InetSocketAddress(targetHost, targetPort);
        this.server = new ServerSocket(0, 64, java.net.InetAddress.getByName("127.0.0.1"));
        AtomicInteger pumpCounter = new AtomicInteger();
        this.pumps = new ThreadPoolExecutor(0, MAX_PUMP_THREADS, THREAD_KEEP_ALIVE_SECONDS, TimeUnit.SECONDS,
                new SynchronousQueue<>(), runnable -> {
                    Thread thread = new Thread(runnable, "soak-proxy-" + name + "-" + pumpCounter.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                });
        this.acceptor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(),
                runnable -> {
                    Thread thread = new Thread(runnable, "soak-proxy-" + name + "-accept");
                    thread.setDaemon(true);
                    return thread;
                });
        acceptor.execute(this::acceptLoop);
    }

    /**
     * 监听端口。
     *
     * @return 端口
     */
    int port() {
        return server.getLocalPort();
    }

    /**
     * 进入故障态：切断在途连接并拒绝新连接。
     */
    void down() {
        if (down.compareAndSet(false, true)) {
            downEvents.incrementAndGet();
            List<Socket> copy = new ArrayList<>(active);
            for (Socket socket : copy) {
                closeQuietly(socket);
                cutSockets.incrementAndGet();
            }
        }
    }

    /**
     * 退出故障态，恢复正常转发。
     */
    void up() {
        down.set(false);
    }

    /**
     * 是否处于故障态。
     *
     * @return 故障态时为 true
     */
    boolean isDown() {
        return down.get();
    }

    /**
     * 接受连接并转发，直到代理关闭。故障态下接受后立即关闭。
     */
    private void acceptLoop() {
        while (!closed.get()) {
            Socket client;
            try {
                client = server.accept();
            } catch (SocketException exception) {
                if (closed.get()) {
                    return;
                }
                continue;
            } catch (IOException exception) {
                continue;
            }
            if (down.get()) {
                rejected.incrementAndGet();
                closeQuietly(client);
                continue;
            }
            Socket upstream = new Socket();
            try {
                upstream.connect(target, CONNECT_TIMEOUT_MILLIS);
            } catch (IOException exception) {
                closeQuietly(client);
                closeQuietly(upstream);
                continue;
            }
            accepted.incrementAndGet();
            active.add(client);
            active.add(upstream);
            try {
                pumps.execute(() -> pump(client, upstream));
                pumps.execute(() -> pump(upstream, client));
            } catch (RuntimeException exception) {
                active.remove(client);
                active.remove(upstream);
                closeQuietly(client);
                closeQuietly(upstream);
            }
        }
    }

    /**
     * 单向转发字节，任一端结束或出错时关闭两端。
     *
     * @param source 来源套接字
     * @param sink   目标套接字
     */
    private void pump(Socket source, Socket sink) {
        byte[] buffer = new byte[BUFFER_SIZE];
        try (InputStream input = source.getInputStream(); OutputStream output = sink.getOutputStream()) {
            int read;
            while ((read = input.read(buffer)) >= 0) {
                if (read > 0) {
                    output.write(buffer, 0, read);
                    output.flush();
                }
            }
        } catch (IOException ignored) {
            // 连接被切断或对端关闭，按结束处理。
        } finally {
            active.remove(source);
            active.remove(sink);
            closeQuietly(source);
            closeQuietly(sink);
        }
    }

    /**
     * 代理计数快照。
     *
     * @return 计数
     */
    java.util.Map<String, Object> stats() {
        java.util.Map<String, Object> map = new java.util.LinkedHashMap<>();
        map.put("accepted", accepted.get());
        map.put("rejectedWhileDown", rejected.get());
        map.put("cutSockets", cutSockets.get());
        map.put("downEvents", downEvents.get());
        return map;
    }

    /**
     * 关闭代理并释放监听端口与线程。
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        down.set(true);
        try {
            server.close();
        } catch (IOException ignored) {
            // 关闭监听失败不覆盖后续清理。
        }
        for (Socket socket : new ArrayList<>(active)) {
            closeQuietly(socket);
        }
        active.clear();
        acceptor.shutdownNow();
        pumps.shutdownNow();
    }

    /**
     * 安静关闭套接字。
     *
     * @param socket 套接字
     */
    private static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException ignored) {
            // 关闭失败不影响结论。
        }
    }
}
