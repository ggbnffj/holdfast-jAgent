package io.github.ggbnffj.holdfast.model.openai.internal;

import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * 事件流解析器：把任意切分的字节片还原成一个个数据事件。
 *
 * 职责说明：
 * 按行累积字节，遇到换行就处理一行；空行派出一个事件，一个事件可以由多行 data 组成。
 * 注释行与其他字段忽略。响应被切成任意字节片、甚至多字节字符被切开，都不影响还原，因为换行字节
 * 不会出现在多字节字符内部，行完整之后才做 UTF-8 解码。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。行与事件的长度有上限，超过时以响应无法解析终止。
 *
 * @author liushuo
 * @date 2026/12/06
 */
final class SseEventParser {

    /** 单行字节数的上限。 */
    private static final int MAX_LINE_BYTES = 1024 * 1024;

    /** 单个事件字符数的上限。 */
    private static final int MAX_EVENT_CHARS = 4 * 1024 * 1024;

    /** 换行字节。 */
    private static final byte LINE_BREAK = '\n';

    /** 回车字符。 */
    private static final char CARRIAGE_RETURN = '\r';

    /** 冒号字符。 */
    private static final char COLON = ':';

    /** 空格字符。 */
    private static final String SPACE = " ";

    /** 数据字段名。 */
    private static final String DATA_FIELD = "data";

    /** 行或事件过长的说明。 */
    private static final String TOO_LONG = "流式事件超过长度上限";

    /** 当前行的字节。 */
    private final ByteArrayOutputStream line = new ByteArrayOutputStream(256);

    /** 当前事件的数据正文。 */
    private final StringBuilder data = new StringBuilder();

    /** 当前事件是否已经有数据行。 */
    private boolean hasData;

    /**
     * 喂入一批字节片，返回其中已经完整的事件。
     *
     * @param buffers 字节片
     * @return 完整的数据事件
     */
    List<String> accept(List<ByteBuffer> buffers) {
        List<String> events = new ArrayList<>(2);
        for (ByteBuffer buffer : buffers) {
            ByteBuffer current = buffer;
            while (current.hasRemaining()) {
                byte value = current.get();
                if (value == LINE_BREAK) {
                    processLine(decodeLine(), events);
                } else {
                    appendByte(value);
                }
            }
        }
        return events;
    }

    /**
     * 流结束时处理没有换行结尾的残行与尚未派出的事件。
     *
     * @return 完整的数据事件
     */
    List<String> finish() {
        List<String> events = new ArrayList<>(1);
        if (line.size() > 0) {
            processLine(decodeLine(), events);
        }
        dispatch(events);
        return events;
    }

    /**
     * 追加一个字节。
     *
     * @param value 字节
     */
    private void appendByte(byte value) {
        if (line.size() >= MAX_LINE_BYTES) {
            throw new ModelException(ModelErrorCategory.UNPARSEABLE_RESPONSE, TOO_LONG);
        }
        line.write(value);
    }

    /**
     * 取走当前行并解码。
     *
     * @return 解码后的行文本
     */
    private String decodeLine() {
        byte[] bytes = line.toByteArray();
        line.reset();
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /**
     * 处理一行：空行派发事件，注释行忽略，数据行累积。
     *
     * @param text   行文本
     * @param events 派发结果
     */
    private void processLine(String text, List<String> events) {
        String lineText = text;
        if (!lineText.isEmpty() && lineText.charAt(lineText.length() - 1) == CARRIAGE_RETURN) {
            lineText = lineText.substring(0, lineText.length() - 1);
        }
        if (lineText.isEmpty()) {
            dispatch(events);
            return;
        }
        if (lineText.charAt(0) == COLON) {
            return;
        }
        int colon = lineText.indexOf(COLON);
        if (colon < 0) {
            return;
        }
        String field = lineText.substring(0, colon);
        String value = lineText.substring(colon + 1);
        if (value.startsWith(SPACE)) {
            value = value.substring(1);
        }
        if (!DATA_FIELD.equals(field)) {
            return;
        }
        if (hasData) {
            data.append('\n');
        }
        if (data.length() + value.length() > MAX_EVENT_CHARS) {
            throw new ModelException(ModelErrorCategory.UNPARSEABLE_RESPONSE, TOO_LONG);
        }
        data.append(value);
        hasData = true;
    }

    /**
     * 如果有数据行，派发一个事件。
     *
     * @param events 派发结果
     */
    private void dispatch(List<String> events) {
        if (!hasData) {
            return;
        }
        events.add(data.toString());
        data.setLength(0);
        hasData = false;
    }
}
