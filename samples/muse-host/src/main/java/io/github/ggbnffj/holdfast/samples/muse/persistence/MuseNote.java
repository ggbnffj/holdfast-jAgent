package io.github.ggbnffj.holdfast.samples.muse.persistence;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;

import java.time.LocalDateTime;

/**
 * 宿主自己的表实体，用来证明 MyBatis-Plus 与 holdfast 共用同一个 Druid 数据源。
 *
 * @author liushuo
 * @date 2026/12/07
 */
@TableName("muse_note")
public class MuseNote {

    /** 自增主键。 */
    @TableId(type = IdType.AUTO)
    private Long id;

    /** 内容。 */
    private String content;

    /** 创建时间。 */
    private LocalDateTime createdAt;

    /**
     * 无参构造，供 MyBatis-Plus 反射使用。
     */
    public MuseNote() {
    }

    /**
     * 用内容与创建时间构造。
     *
     * @param content   内容
     * @param createdAt 创建时间
     */
    public MuseNote(String content, LocalDateTime createdAt) {
        this.content = content;
        this.createdAt = createdAt;
    }

    /**
     * 主键。
     *
     * @return 主键
     */
    public Long getId() {
        return id;
    }

    /**
     * 设置主键。
     *
     * @param id 主键
     */
    public void setId(Long id) {
        this.id = id;
    }

    /**
     * 内容。
     *
     * @return 内容
     */
    public String getContent() {
        return content;
    }

    /**
     * 设置内容。
     *
     * @param content 内容
     */
    public void setContent(String content) {
        this.content = content;
    }

    /**
     * 创建时间。
     *
     * @return 创建时间
     */
    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    /**
     * 设置创建时间。
     *
     * @param createdAt 创建时间
     */
    public void setCreatedAt(LocalDateTime createdAt) {
        this.createdAt = createdAt;
    }
}
