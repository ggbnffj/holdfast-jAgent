package io.github.ggbnffj.holdfast.testing;

/**
 * 二期写下的配置快照样例：与 compatibility/fixtures/v9/seed.sql 里配置快照行的 JSON 完全一致。
 *
 * 职责说明：
 * 二期的快照没有 formatVersion 与 channelConfigs 字段。这里是测试用 SimpleJsonCodec 写下的表示，哈希是字符串；
 * 升级后的编解码器与内核必须能把它读成旧格式快照：保留原哈希，缺失的新字段标为未知，不拿当前配置冒充。
 * 生产用的 Jackson 编解码器把哈希编码成带 value 字段的对象，二期行由 JacksonJsonCodecTest 按同样的字段集合核对。
 *
 * 约束说明：
 * 属于测试支撑，随内核测试包提供给各适配器制品的测试，不在公开面上。
 *
 * @author liushuo
 * @date 2026/12/27
 */
public final class PhaseTwoConfigSnapshotJson {

    /** 样例的配置快照哈希。 */
    public static final String HASH = "c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f";

    /** 样例的智能体键。 */
    public static final String AGENT_KEY = "assistant";

    /** 样例的模型渠道。 */
    public static final String MODEL_CHANNEL = "default";

    /** 二期写下的快照 JSON。 */
    public static final String JSON = "{\"hash\":\"" + HASH + "\",\"agentKey\":\"" + AGENT_KEY + "\","
            + "\"systemPrompt\":\"你是业务助理。\",\"modelChannel\":\"" + MODEL_CHANNEL + "\","
            + "\"tools\":[\"lookupOrder\",\"writeNote\"],\"mode\":\"REACT\",\"maxTurns\":8,\"maxToolCalls\":20,"
            + "\"maxTokens\":40000,\"maxWallClock\":\"PT5M\",\"defaultBusyPolicy\":\"FOLLOW_UP\","
            + "\"noProgressTurns\":3,\"parallelism\":4,"
            + "\"toolSchemaHashes\":{\"lookupOrder\":\"schema-lookup-1\",\"writeNote\":\"schema-write-1\"},"
            + "\"skillHashes\":{},\"chainedPlan\":\"\",\"dagPlan\":\"\"}";

    /**
     * 工具类，不允许实例化。
     */
    private PhaseTwoConfigSnapshotJson() {
    }
}
