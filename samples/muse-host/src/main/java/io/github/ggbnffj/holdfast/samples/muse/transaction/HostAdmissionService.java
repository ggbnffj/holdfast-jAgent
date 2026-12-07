package io.github.ggbnffj.holdfast.samples.muse.transaction;

import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.samples.muse.persistence.MuseNote;
import io.github.ggbnffj.holdfast.samples.muse.persistence.MuseNoteMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 宿主事务演示：在同一个宿主事务里受理一次运行并写自己的表，随后回滚。
 *
 * 测试接缝说明：受理必须在内核自己的连接与事务里提交，宿主事务回滚不能把运行带走；
 * 受理返回后立刻用一条独立连接确认运行行已经可见。
 *
 * @author liushuo
 * @date 2026/12/07
 */
@Service
public class HostAdmissionService {

    /** 宿主表访问。 */
    private final MuseNoteMapper notes;

    /** 宿主数据源，用来开一条独立连接观察内核的提交。 */
    private final DataSource dataSource;

    /**
     * 用宿主表访问与数据源构造。
     *
     * @param notes      宿主表访问
     * @param dataSource 宿主数据源
     */
    public HostAdmissionService(MuseNoteMapper notes, DataSource dataSource) {
        this.notes = notes;
        this.dataSource = dataSource;
    }

    /**
     * 受理一次运行并写宿主表，随后抛出异常让宿主事务回滚。
     *
     * @param session   会话
     * @param message   消息
     * @param handleRef 用来把运行句柄带出事务的引用
     * @param visible   受理返回后运行行是否已对独立连接可见
     */
    @Transactional
    public void admitThenRollback(AgentSession session, Message message, AtomicReference<RunHandle> handleRef,
            AtomicBoolean visible) {
        RunHandle handle = session.send(message);
        handleRef.set(handle);
        visible.set(runVisible(handle.runId().value()));
        notes.insert(new MuseNote("宿主事务内的写入", LocalDateTime.now()));
        throw new IllegalStateException("模拟宿主事务回滚");
    }

    /**
     * 用独立连接查运行行是否已经提交。
     *
     * @param runId 运行标识
     * @return 已经可见时为 true
     */
    private boolean runVisible(String runId) {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT COUNT(*) FROM muse_run WHERE id = ?")) {
            statement.setLong(1, Long.parseLong(runId));
            try (ResultSet result = statement.executeQuery()) {
                return result.next() && result.getLong(1) == 1L;
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("查询运行行失败", exception);
        }
    }
}
