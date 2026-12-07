package io.github.ggbnffj.holdfast.samples.musegateway;

import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * 在独立进程里启动真实网关的入口：把实际端口写进测试给的临时文件后保持运行。
 *
 * 测试接缝说明：独立进程让网关用干净的响应式类路径启动，宿主继续用 Servlet 栈；
 * 配置名改成 muse-gateway，避免读到宿主的 application.yml。
 *
 * @author liushuo
 * @date 2026/12/07
 */
public final class MuseGatewayMain {

    /** 端口文件位置对应的系统属性。 */
    private static final String PORT_FILE_PROPERTY = "muse.gateway.port-file";

    /**
     * 工具类，不允许实例化。
     */
    private MuseGatewayMain() {
    }

    /**
     * 启动网关并等待进程被关闭。
     *
     * @param args 未使用
     * @throws IOException 端口文件写入失败
     */
    public static void main(String[] args) throws IOException {
        ConfigurableApplicationContext context = new SpringApplicationBuilder(MuseGatewayApplication.class)
                .web(WebApplicationType.REACTIVE)
                .properties(
                        "spring.config.name=muse-gateway",
                        "spring.autoconfigure.exclude=io.github.ggbnffj.holdfast.springboot.HoldfastAutoConfiguration,"
                                + "com.alibaba.druid.spring.boot3.autoconfigure.DruidDataSourceAutoConfigure,"
                                + "com.baomidou.mybatisplus.autoconfigure.MybatisPlusAutoConfiguration,"
                                + "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration",
                        "spring.cloud.nacos.config.enabled=false",
                        "server.port=0",
                        "spring.main.banner-mode=off",
                        "logging.level.root=warn")
                .run();
        try {
            int port = ((WebServerApplicationContext) context).getWebServer().getPort();
            Files.writeString(Path.of(System.getProperty(PORT_FILE_PROPERTY)), Integer.toString(port),
                    StandardCharsets.UTF_8);
            Thread.currentThread().join();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        } finally {
            context.close();
        }
    }
}
