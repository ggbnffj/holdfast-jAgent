package io.github.ggbnffj.holdfast.internal.skill;

import io.github.ggbnffj.holdfast.skill.SkillPolicy;
import io.github.ggbnffj.holdfast.skill.SkillSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.net.JarURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.stream.Stream;

/**
 * 技能目录：启动时扫描宿主置备的来源，解析技能名称、描述与正文。
 *
 * 职责说明：
 * 每个技能是一个目录加一份 SKILL.md。文件顶部用三个连字符包住元数据头，名称与描述必填，可列出参考资料；
 * 参考资料正文在扫描时并入技能正文。格式错误、缺描述或同名冲突都不加载并告警；同一来源重名取先发现的，
 * 不同来源重名让启动失败。技能不定义工具，声明工具字段按格式错误处理。
 *
 * 约束说明：
 * 只在启动时扫描，不支持运行时安装。属于内核内部；对外只暴露策略与来源。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public final class SkillCatalog {

    /** 日志记录器。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(SkillCatalog.class);

    /** 技能描述文件名。 */
    private static final String DESCRIPTOR = "SKILL.md";

    /** 元数据头的分隔线。 */
    private static final String FRONT_MATTER = "---";

    /** 键与值之间的分隔符。 */
    private static final char KEY_VALUE = ':';

    /** 参考资料之间的分隔符。 */
    private static final String REFERENCE_SEPARATOR = ",";

    /** 参考资料在正文里的标记前缀。 */
    private static final String REFERENCE_PREFIX = "\n【参考资料：";

    /** 参考资料在正文里的标记后缀。 */
    private static final String REFERENCE_SUFFIX = "】\n";

    /** 技能声明工具字段时报告的原因。 */
    private static final String TOOLS_UNSUPPORTED = "技能不能定义工具：";

    /** 缺少名称或描述时报告的原因。 */
    private static final String META_REQUIRED = "技能的名称与描述必填：";

    /** 来源不存在时报告的原因。 */
    private static final String SOURCE_MISSING = "技能来源不存在：";

    /** 不同来源重名时报告的原因。 */
    private static final String CROSS_SOURCE_DUPLICATE = "不同技能来源定义了同名技能：";

    /** 来源读取失败时报告的原因。 */
    private static final String SOURCE_FAILED = "读取技能来源失败：";

    /** 摘要算法。 */
    private static final String ALGORITHM = "SHA-256";

    /** 名称到技能的映射，按名称排序。 */
    private final Map<String, Skill> skills;

    /** 扫描到的技能数。 */
    private final int scanned;

    /** 加载失败的技能数。 */
    private final int failed;

    /** 同一来源内重名被跳过的数量。 */
    private final int conflicts;

    /**
     * 用扫描结果构造。
     *
     * @param skills   名称到技能
     * @param scanned  扫描数
     * @param failed   失败数
     * @param conflicts 同源重名数
     */
    private SkillCatalog(Map<String, Skill> skills, int scanned, int failed, int conflicts) {
        this.skills = Map.copyOf(new TreeMap<>(skills));
        this.scanned = scanned;
        this.failed = failed;
        this.conflicts = conflicts;
    }

    /**
     * 扫描全部来源。没有来源时返回空目录。
     *
     * @param sources 技能来源
     * @return 技能目录
     * @throws IllegalStateException 来源不存在，或不同来源出现同名技能
     */
    public static SkillCatalog scan(List<SkillSource> sources) {
        Objects.requireNonNull(sources, "技能来源不能为空");
        Map<String, Skill> collected = new LinkedHashMap<>();
        List<String> origins = new ArrayList<>(sources.size());
        int scanned = 0;
        int failed = 0;
        int conflicts = 0;
        for (SkillSource source : sources) {
            String origin = source.location();
            Map<String, Skill> fromSource = new LinkedHashMap<>();
            for (Skill skill : skillsOf(source, origin)) {
                scanned++;
                if (skill == null) {
                    failed++;
                    continue;
                }
                Skill existing = fromSource.putIfAbsent(skill.name(), skill);
                if (existing != null) {
                    conflicts++;
                    LOGGER.warn("技能来源 {} 内同名技能 {} 取先发现的一份", origin, skill.name());
                }
            }
            for (Skill skill : fromSource.values()) {
                Skill existing = collected.putIfAbsent(skill.name(), skill);
                if (existing != null) {
                    throw new IllegalStateException(CROSS_SOURCE_DUPLICATE + skill.name()
                            + "（来源 " + origins + " 与 " + origin + "）");
                }
            }
            origins.add(origin);
        }
        if (!sources.isEmpty()) {
            LOGGER.info("技能扫描完成 sources={} scanned={} failed={} conflicts={}", sources.size(), scanned, failed,
                    conflicts);
        }
        return new SkillCatalog(collected, scanned, failed, conflicts);
    }

    /**
     * 按名称取技能。
     *
     * @param name 技能名
     * @return 技能，没有时为空
     */
    public Optional<Skill> find(String name) {
        return Optional.ofNullable(skills.get(name));
    }

    /**
     * 全部技能，按名称排序。
     *
     * @return 技能
     */
    public List<Skill> all() {
        return List.copyOf(skills.values());
    }

    /**
     * 按策略取向模型暴露名称与描述的技能。
     *
     * @param policy 技能策略
     * @return 技能，按名称排序
     */
    public List<Skill> advertised(SkillPolicy policy) {
        Objects.requireNonNull(policy, "技能策略不能为空");
        List<Skill> advertised = new ArrayList<>(policy.advertised().size());
        for (String name : new java.util.TreeSet<>(policy.advertised())) {
            Skill skill = skills.get(name);
            if (skill != null) {
                advertised.add(skill);
            }
        }
        return advertised;
    }

    /**
     * 按策略取必载技能，按名称排序。
     *
     * @param policy 技能策略
     * @return 必载技能
     */
    public List<Skill> required(SkillPolicy policy) {
        List<Skill> required = new ArrayList<>(policy.required().size());
        for (String name : new java.util.TreeSet<>(policy.required())) {
            Skill skill = skills.get(name);
            if (skill != null) {
                required.add(skill);
            }
        }
        return required;
    }

    /**
     * 按策略算技能描述与正文的哈希，只包含策略引用到的技能。
     *
     * @param policy 技能策略
     * @return 技能名到哈希的映射，按名称排序
     */
    public Map<String, String> hashes(SkillPolicy policy) {
        Map<String, String> hashes = new TreeMap<>();
        for (Skill skill : advertised(policy)) {
            hashes.put(skill.name(), skill.hash());
        }
        for (String name : policy.explicitOnly()) {
            Skill skill = skills.get(name);
            if (skill != null) {
                hashes.put(skill.name(), skill.hash());
            }
        }
        return Map.copyOf(hashes);
    }

    /**
     * 扫描数。
     *
     * @return 扫描到的技能目录数
     */
    public int scanned() {
        return scanned;
    }

    /**
     * 加载失败数。
     *
     * @return 格式错误或缺描述的技能数
     */
    public int failed() {
        return failed;
    }

    /**
     * 同一来源内重名被跳过的数量。
     *
     * @return 冲突数
     */
    public int conflicts() {
        return conflicts;
    }

    /**
     * 目录是否为空。
     *
     * @return 没有任何技能时为 true
     */
    public boolean isEmpty() {
        return skills.isEmpty();
    }

    /**
     * 取一组名称的有序集合。
     *
     * @param names 名称
     * @return 有序集合
     */
    private static java.util.Set<String> names(java.util.Collection<String> names) {
        return new java.util.TreeSet<>(names);
    }
    /**
     * 扫描一个来源下的全部技能；解析失败的技能以 null 占位，供计数。
     *
     * @param source 来源
     * @param origin 来源标识
     * @return 技能与失败占位
     */
    private static List<Skill> skillsOf(SkillSource source, String origin) {
        if (source.classpath()) {
            return classpathSkills(origin);
        }
        Path root = Path.of(origin);
        if (!Files.isDirectory(root)) {
            throw new IllegalStateException(SOURCE_MISSING + origin);
        }
        List<Skill> skills = new ArrayList<>();
        try (Stream<Path> children = Files.list(root)) {
            for (Path child : children.filter(Files::isDirectory).sorted().toList()) {
                skills.add(parse(child, origin));
            }
        } catch (IOException exception) {
            throw new IllegalStateException(SOURCE_FAILED + origin, exception);
        }
        return skills;
    }

    /**
     * 扫描 classpath 来源。exploded 目录与 jar 都支持。
     *
     * @param prefix classpath 前缀
     * @return 技能与失败占位
     */
    private static List<Skill> classpathSkills(String prefix) {
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        if (loader == null) {
            loader = SkillCatalog.class.getClassLoader();
        }
        List<Skill> skills = new ArrayList<>();
        boolean found = false;
        try {
            Enumeration<URL> urls = loader.getResources(prefix);
            while (urls.hasMoreElements()) {
                found = true;
                URL url = urls.nextElement();
                if ("file".equals(url.getProtocol())) {
                    Path directory = Path.of(url.toURI());
                    try (Stream<Path> children = Files.list(directory)) {
                        for (Path child : children.filter(Files::isDirectory).sorted().toList()) {
                            skills.add(parse(child, prefix + "/" + child.getFileName()));
                        }
                    }
                } else if ("jar".equals(url.getProtocol())) {
                    skills.addAll(jarSkills(url, prefix));
                }
            }
        } catch (Exception exception) {
            throw new IllegalStateException(SOURCE_FAILED + prefix, exception);
        }
        if (!found) {
            throw new IllegalStateException(SOURCE_MISSING + "classpath:" + prefix);
        }
        return skills;
    }

    /**
     * 从 jar 里的目录扫描技能。
     *
     * @param url    jar 目录 URL
     * @param prefix classpath 前缀
     * @return 技能与失败占位
     * @throws IOException 读取失败
     */
    private static List<Skill> jarSkills(URL url, String prefix) throws IOException {
        JarURLConnection connection = (JarURLConnection) url.openConnection();
        String root = prefix.endsWith("/") ? prefix : prefix + "/";
        Map<String, String> descriptors = new TreeMap<>();
        try (JarFile jar = connection.getJarFile()) {
            Enumeration<JarEntry> entries = jar.entries();
            while (entries.hasMoreElements()) {
                JarEntry entry = entries.nextElement();
                String name = entry.getName();
                if (!name.startsWith(root) || !name.endsWith("/" + DESCRIPTOR)) {
                    continue;
                }
                String relative = name.substring(root.length(), name.length() - DESCRIPTOR.length());
                int slash = relative.lastIndexOf('/');
                if (slash <= 0) {
                    continue;
                }
                String directory = relative.substring(0, slash);
                try (InputStream input = jar.getInputStream(entry)) {
                    descriptors.put(directory, new String(input.readAllBytes(), StandardCharsets.UTF_8));
                }
            }
            List<Skill> skills = new ArrayList<>(descriptors.size());
            for (Map.Entry<String, String> descriptor : descriptors.entrySet()) {
                skills.add(parseText(descriptor.getValue(), prefix + "/" + descriptor.getKey()));
            }
            return skills;
        }
    }

    /**
     * 解析一个技能目录。
     *
     * @param directory 技能目录
     * @param origin    来源标识
     * @return 技能，失败时为空
     */
    private static Skill parse(Path directory, String origin) {
        Path descriptor = directory.resolve(DESCRIPTOR);
        if (!Files.isRegularFile(descriptor)) {
            LOGGER.warn("技能目录 {} 缺少 {}，不加载", directory, DESCRIPTOR);
            return null;
        }
        try {
            String text = Files.readString(descriptor, StandardCharsets.UTF_8);
            return parseText(text, origin + "/" + directory.getFileName(), directory);
        } catch (IOException exception) {
            LOGGER.warn("技能描述文件读取失败，不加载：{}", descriptor, exception);
            return null;
        }
    }

    /**
     * 解析技能描述文本。
     *
     * @param text    描述文本
     * @param origin  来源标识
     * @return 技能，失败时为空
     */
    private static Skill parseText(String text, String origin) {
        return parseText(text, origin, null);
    }

    /**
     * 解析技能描述文本，并拼接参考资料。
     *
     * @param text      描述文本
     * @param origin    来源标识
     * @param directory 技能目录，只读实跑里可为空
     * @return 技能，失败时为空
     */
    private static Skill parseText(String text, String origin, Path directory) {
        String normalized = text.replace("\r\n", "\n").replace('\r', '\n');
        if (!normalized.startsWith(FRONT_MATTER + "\n")) {
            LOGGER.warn("技能 {} 缺少元数据头，不加载", origin);
            return null;
        }
        int end = normalized.indexOf("\n" + FRONT_MATTER, FRONT_MATTER.length());
        if (end < 0) {
            LOGGER.warn("技能 {} 的元数据头没有结束标记，不加载", origin);
            return null;
        }
        String header = normalized.substring(FRONT_MATTER.length() + 1, end);
        String body = normalized.substring(end + FRONT_MATTER.length() + 1).strip();
        Map<String, String> meta = new LinkedHashMap<>();
        for (String line : header.split("\n")) {
            int colon = line.indexOf(KEY_VALUE);
            if (colon <= 0) {
                continue;
            }
            String key = line.substring(0, colon).strip();
            String value = line.substring(colon + 1).strip();
            if ("tools".equals(key)) {
                LOGGER.warn(TOOLS_UNSUPPORTED + origin);
                return null;
            }
            meta.put(key, value);
        }
        String name = meta.get("name");
        String description = meta.get("description");
        if (name == null || name.isBlank() || description == null || description.isBlank()) {
            LOGGER.warn(META_REQUIRED + origin);
            return null;
        }
        String references = meta.getOrDefault("references", "");
        String withReferences = appendReferences(body, references, directory, origin);
        if (withReferences == null) {
            return null;
        }
        return new Skill(name, description, withReferences,
                references.isBlank() ? List.of() : List.of(references.split(REFERENCE_SEPARATOR)),
                digest(name, description, withReferences));
    }

    /**
     * 把参考资料正文并入技能正文。
     *
     * @param body       技能正文
     * @param references 参考资料相对路径，逗号分隔
     * @param directory  技能目录
     * @param origin     来源标识
     * @return 并入后的正文，参考资料缺失时为空
     */
    private static String appendReferences(String body, String references, Path directory, String origin) {
        if (references.isBlank()) {
            return body;
        }
        if (directory == null) {
            LOGGER.warn("技能 {} 的参考资料无法从 classpath 读取，不加载", origin);
            return null;
        }
        StringBuilder merged = new StringBuilder(body);
        for (String raw : references.split(REFERENCE_SEPARATOR)) {
            String name = raw.strip();
            if (name.isEmpty()) {
                continue;
            }
            Path reference = directory.resolve(name).normalize();
            if (!reference.startsWith(directory.normalize()) || !Files.isRegularFile(reference)) {
                LOGGER.warn("技能 {} 的参考资料不存在或越出目录，不加载：{}", origin, name);
                return null;
            }
            try {
                merged.append(REFERENCE_PREFIX).append(name).append(REFERENCE_SUFFIX)
                        .append(Files.readString(reference, StandardCharsets.UTF_8));
            } catch (IOException exception) {
                LOGGER.warn("技能 {} 的参考资料读取失败，不加载：{}", origin, name, exception);
                return null;
            }
        }
        return merged.toString();
    }

    /**
     * 算技能的哈希：名称、描述与正文带长度前缀后做 SHA-256。
     *
     * @param name        名称
     * @param description 描述
     * @param body        正文
     * @return 十六进制哈希
     */
    private static String digest(String name, String description, String body) {
        try {
            MessageDigest digest = MessageDigest.getInstance(ALGORITHM);
            append(digest, name);
            append(digest, description);
            append(digest, body);
            StringBuilder hex = new StringBuilder(digest.getDigestLength() * 2);
            for (byte value : digest.digest()) {
                hex.append(Character.forDigit((value >>> 4) & 0xF, 16))
                        .append(Character.forDigit(value & 0xF, 16));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("运行环境不支持 " + ALGORITHM, exception);
        }
    }

    /**
     * 把字段带长度前缀喂给摘要。
     *
     * @param digest 摘要
     * @param field  字段
     */
    private static void append(MessageDigest digest, String field) {
        byte[] length = Integer.toString(field.length()).getBytes(StandardCharsets.UTF_8);
        digest.update(length);
        digest.update((byte) ':');
        digest.update(field.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * 一个技能：名称、描述、正文、参考资料与哈希。
     *
     * @param name        名称
     * @param description 描述
     * @param body        正文，已并入参考资料
     * @param references  参考资料相对路径
     * @param hash        描述与正文的哈希
     */
    public record Skill(String name, String description, String body, List<String> references, String hash) {

        /**
         * 冻结参考资料。
         */
        public Skill {
            references = references == null ? List.of() : List.copyOf(references);
        }
    }
}
