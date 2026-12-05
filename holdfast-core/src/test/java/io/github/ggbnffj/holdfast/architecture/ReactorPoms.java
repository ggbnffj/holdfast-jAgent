package io.github.ggbnffj.holdfast.architecture;

import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import org.xml.sax.SAXException;

import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * 反应堆 POM 的只读模型：解析 POM，并沿父子关系做必要的继承。
 *
 * 职责说明：
 * 架构边界测试要判断制品之间怎么依赖，只需要 POM 里的坐标、打包方式、模块列表与依赖声明。
 * 这里读取这些字段，解析属性占位符，并把父 POM 的属性、依赖与依赖管理合并进来。
 *
 * 约束说明：
 * 不是 Maven 的替代品，只实现边界测试用得到的那一部分：不解析构建插件，不解析配置文件，也不解析仓库设置。
 * 遇到无法解析的占位符时原样保留，由具体的规则判断是否算违规。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class ReactorPoms {

    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([^}]+)}");
    private static final String JAR = "jar";
    private static final String COMPILE_SCOPE = "compile";
    private static final String POM_PACKAGING = "pom";
    private static final String MANAGED_CONTAINER = "dependencyManagement";
    private static final int MAX_RESOLVE_DEPTH = 8;
    private static final int PROPERTY_CAPACITY = 32;

    /**
     * 一条依赖声明。type、classifier、scope 缺省时已经补成 Maven 的默认值。
     *
     * @param groupId    组标识
     * @param artifactId 制品标识
     * @param version    版本，没有声明时为空串
     * @param type       类型，默认 jar
     * @param classifier 分类器，没有时为空串
     * @param scope      范围，默认 compile
     */
    record Dependency(String groupId, String artifactId, String version, String type, String classifier, String scope) {

        String coordinates() {
            return groupId + ":" + artifactId;
        }

        String managementKey() {
            return groupId + ":" + artifactId + ":" + type + ":" + classifier;
        }

        /**
         * 完整坐标，依次为组、制品、版本、类型、分类器与范围，供断言信息与排查输出使用。
         *
         * @return 完整坐标
         */
        @Override
        public String toString() {
            String classifierText = classifier.isEmpty() ? "" : ":" + classifier;
            return groupId + ":" + artifactId + ":" + version + ":" + type + classifierText + ":" + scope;
        }
    }

    /**
     * 一个 POM 解析后的模型。
     *
     * @param groupId              组标识
     * @param artifactId           制品标识
     * @param version              版本
     * @param packaging            打包方式
     * @param file                 POM 文件
     * @param parent               父 POM 的模型，没有父 POM 时为 null
     * @param dependencies         本 POM 直接声明的依赖
     * @param managedDependencies  本 POM 直接声明的依赖管理
     * @param modules              本 POM 聚合的模块
     * @param properties           合并父 POM 之后的属性
     */
    record Pom(String groupId, String artifactId, String version, String packaging, Path file, Pom parent,
            List<Dependency> dependencies, List<Dependency> managedDependencies, List<String> modules,
            Map<String, String> properties) {

        String coordinates() {
            return groupId + ":" + artifactId + ":" + version;
        }

        boolean isPomPackaging() {
            return POM_PACKAGING.equals(packaging);
        }
    }

    private ReactorPoms() {
    }

    /**
     * 读取一个 POM，并沿 parent 元素递归读取它的祖先。
     *
     * @param file POM 文件
     * @return 解析后的模型
     * @throws IllegalStateException 文件不存在，或者内容不是合法的 XML
     */
    static Pom read(Path file) {
        if (!Files.isRegularFile(file)) {
            throw new IllegalStateException("找不到 POM 文件：" + file);
        }
        Element root = parse(file).getDocumentElement();
        Pom parent = null;
        Element parentElement = child(root, "parent");
        if (parentElement != null) {
            String relativePath = text(parentElement, "relativePath", "../pom.xml");
            parent = read(file.getParent().resolve(relativePath).normalize());
        }
        Map<String, String> properties = new HashMap<>(PROPERTY_CAPACITY);
        if (parent != null) {
            properties.putAll(parent.properties());
        }
        Element propertiesElement = child(root, "properties");
        if (propertiesElement != null) {
            for (Element property : children(propertiesElement)) {
                properties.put(property.getTagName(), resolve(property.getTextContent().strip(), properties));
            }
        }
        String groupId = resolve(text(root, "groupId", parent == null ? "" : parent.groupId()), properties);
        String artifactId = resolve(text(root, "artifactId", ""), properties);
        String version = resolve(text(root, "version", parent == null ? "" : parent.version()), properties);
        properties.put("project.groupId", groupId);
        properties.put("project.artifactId", artifactId);
        properties.put("project.version", version);
        groupId = resolve(groupId, properties);
        artifactId = resolve(artifactId, properties);
        version = resolve(version, properties);
        return new Pom(groupId, artifactId, version, text(root, "packaging", JAR), file.toAbsolutePath().normalize(),
                parent, dependencies(root, "dependencies", properties),
                dependencies(root, "dependencyManagement", properties), modules(root), Map.copyOf(properties));
    }

    /**
     * 合并祖先之后的依赖声明，祖先的在前。
     *
     * @param pom 起点 POM
     * @return 生效的全部直接依赖
     */
    static List<Dependency> effectiveDependencies(Pom pom) {
        List<Dependency> result = new ArrayList<>(16);
        if (pom.parent() != null) {
            result.addAll(effectiveDependencies(pom.parent()));
        }
        result.addAll(pom.dependencies());
        return result;
    }

    /**
     * 合并祖先之后的依赖管理，子 POM 的声明覆盖祖先的同键声明。
     *
     * @param pom 起点 POM
     * @return 生效的全部依赖管理
     */
    static List<Dependency> effectiveManagedDependencies(Pom pom) {
        Deque<Pom> chain = new ArrayDeque<>();
        for (Pom current = pom; current != null; current = current.parent()) {
            chain.addFirst(current);
        }
        Map<String, Dependency> merged = new LinkedHashMap<>(32);
        for (Pom current : chain) {
            for (Dependency dependency : current.managedDependencies()) {
                merged.put(dependency.managementKey(), dependency);
            }
        }
        return List.copyOf(merged.values());
    }

    private static List<Dependency> dependencies(Element root, String container, Map<String, String> properties) {
        Element containerElement = child(root, container);
        if (containerElement == null) {
            return List.of();
        }
        // 依赖管理多包一层 dependencies
        Element list = MANAGED_CONTAINER.equals(container) ? child(containerElement, "dependencies") : containerElement;
        if (list == null) {
            return List.of();
        }
        return children(list, "dependency").stream()
                .map(element -> dependency(element, properties))
                .collect(Collectors.toList());
    }

    private static Dependency dependency(Element element, Map<String, String> properties) {
        return new Dependency(
                resolve(text(element, "groupId", ""), properties),
                resolve(text(element, "artifactId", ""), properties),
                resolve(text(element, "version", ""), properties),
                resolve(text(element, "type", JAR), properties),
                resolve(text(element, "classifier", ""), properties),
                resolve(text(element, "scope", COMPILE_SCOPE), properties));
    }

    private static List<String> modules(Element root) {
        Element modulesElement = child(root, "modules");
        if (modulesElement == null) {
            return List.of();
        }
        return children(modulesElement, "module").stream()
                .map(module -> module.getTextContent().strip())
                .collect(Collectors.toList());
    }

    private static String resolve(String value, Map<String, String> properties) {
        String current = value;
        for (int depth = 0; depth < MAX_RESOLVE_DEPTH; depth++) {
            Matcher matcher = PLACEHOLDER.matcher(current);
            if (!matcher.find()) {
                return current;
            }
            StringBuilder resolved = new StringBuilder(current.length());
            do {
                String replacement = properties.getOrDefault(matcher.group(1), matcher.group());
                matcher.appendReplacement(resolved, Matcher.quoteReplacement(replacement));
            } while (matcher.find());
            matcher.appendTail(resolved);
            current = resolved.toString();
        }
        return current;
    }

    private static Document parse(Path file) {
        try {
            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            factory.setExpandEntityReferences(false);
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            return factory.newDocumentBuilder().parse(file.toFile());
        } catch (ParserConfigurationException | SAXException | IOException exception) {
            throw new IllegalStateException("解析 POM 失败：" + file, exception);
        }
    }

    private static Element child(Element parent, String tagName) {
        NodeList nodes = parent.getChildNodes();
        for (int index = 0; index < nodes.getLength(); index++) {
            Node node = nodes.item(index);
            if (node instanceof Element element && element.getTagName().equals(tagName)) {
                return element;
            }
        }
        return null;
    }

    private static List<Element> children(Element parent) {
        List<Element> result = new ArrayList<>(16);
        NodeList nodes = parent.getChildNodes();
        for (int index = 0; index < nodes.getLength(); index++) {
            Node node = nodes.item(index);
            if (node instanceof Element element) {
                result.add(element);
            }
        }
        return result;
    }

    private static List<Element> children(Element parent, String tagName) {
        return children(parent).stream()
                .filter(element -> element.getTagName().equals(tagName))
                .collect(Collectors.toList());
    }

    private static String text(Element parent, String tagName, String fallback) {
        Element element = child(parent, tagName);
        return element == null ? fallback : element.getTextContent().strip();
    }
}
