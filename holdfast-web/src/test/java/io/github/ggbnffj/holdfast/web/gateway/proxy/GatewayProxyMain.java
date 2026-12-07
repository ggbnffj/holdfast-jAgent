package io.github.ggbnffj.holdfast.web.gateway.proxy;

import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * 在独立进程里启动真实网关的入口：把实际端口写进测试给的临时文件后保持运行，由测试进程负责关闭。
 *
 * 测试接缝说明：单独起进程是为了把网关的反向代理与后端 Servlet 栈隔开，各自用干净的类路径，
 * 避免 Spring Cloud Gateway 在同时存在 Spring MVC 时拒绝启动。后端地址与超时都经系统属性传入。
 *
 * @author liushuo
 * @date 2026/12/07
 */
public final class GatewayProxyMain {

    /** 端口文件位置对应的系统属性。 */
    private static final String PORT_FILE_PROPERTY = "holdfast.e2e.port-file";

    /**
     * 工具类，不允许实例化。
     */
    private GatewayProxyMain() {
    }

    /**
     * 启动网关并等待进程被关闭。
     *
     * @param args 未使用
     * @throws IOException 端口文件写入失败
     */
    public static void main(String[] args) throws IOException {
        ConfigurableApplicationContext context = new SpringApplicationBuilder(GatewayE2eProxy.class)
                .web(WebApplicationType.REACTIVE)
                .properties("server.port=0", "spring.main.banner-mode=off", "logging.level.root=warn")
                .run();
        try {
            int port = ((WebServerApplicationContext) context).getWebServer().getPort();
            Path portFile = Path.of(System.getProperty(PORT_FILE_PROPERTY));
            Files.writeString(portFile, Integer.toString(port), StandardCharsets.UTF_8);
            Thread.currentThread().join();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        } finally {
            context.close();
        }
    }
}
