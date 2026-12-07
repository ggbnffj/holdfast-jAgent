package io.github.ggbnffj.holdfast.samples.muse;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * MUSE 技术栈的样板宿主：Druid 数据源、MyBatis-Plus、Sa-Token 与 holdfast 共存。
 *
 * 测试接缝说明：应用本身是普通测试宿主，配置由 Nacos 下发。宿主自己的表用 muse_note，
 * 与 holdfast 的 muse_session 等表在同一个库里共存。
 *
 * @author liushuo
 * @date 2026/12/07
 */
@SpringBootApplication
@MapperScan("io.github.ggbnffj.holdfast.samples.muse.persistence")
public class MuseHostApplication {

    /**
     * 启动样板宿主。
     *
     * @param args 启动参数
     */
    public static void main(String[] args) {
        SpringApplication.run(MuseHostApplication.class, args);
    }
}
