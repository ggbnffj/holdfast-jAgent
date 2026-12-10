package io.github.ggbnffj.holdfast.samples.muse.tools;

import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.samples.muse.persistence.MuseNote;
import io.github.ggbnffj.holdfast.samples.muse.persistence.MuseNoteMapper;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;

/**
 * MUSE 样板的真实写工具：读取宿主备注与写入宿主备注。
 *
 * 测试接缝说明：读工具是只读的，写工具声明为写风险并默认需要人工确认；
 * 审批入口、审批人校验与审计都在宿主侧，内核只负责挂起、放行与留痕。
 *
 * @author liushuo
 * @date 2026/12/09
 */
@Component
public class MuseWriteTools {

    /** 宿主备注表访问。 */
    private final MuseNoteMapper notes;

    /**
     * 用宿主备注表访问构造。
     *
     * @param notes 宿主备注表访问
     */
    public MuseWriteTools(MuseNoteMapper notes) {
        this.notes = notes;
    }

    /**
     * 按编号读取一条宿主备注。
     *
     * @param id 备注编号
     * @return 备注内容，没有时返回说明
     */
    @AgentTool(name = "readNote", description = "按编号读取一条宿主备注")
    public String readNote(@ToolParam(name = "id", value = "备注编号") long id) {
        MuseNote note = notes.selectById(id);
        return note == null ? "没有这条备注" : note.getContent();
    }

    /**
     * 写入一条宿主备注。默认需要人工确认，批准之后才执行。
     *
     * @param content 备注内容
     * @return 写入结果
     */
    @AgentTool(name = "writeNote", description = "写入一条宿主备注，需要人工确认",
            riskLevel = RiskLevel.WRITE)
    public String writeNote(@ToolParam(name = "content", value = "备注内容") String content) {
        MuseNote note = new MuseNote(content, LocalDateTime.now());
        notes.insert(note);
        return "已写入备注：" + note.getId();
    }
}
