# 项目开发约定

- 项目使用 Java 21、Maven 和 Akka Typed；保留现有撮合、持久化与接口语义。
- 手写 Java 源码统一由 Spotless Maven Plugin 3.12.0 调用 Palantir Java Format 2.103.0，使用 PALANTIR 风格（4 空格缩进、120 字符行宽）。不要再用 Google Java Format 或 IDEA 默认 Java Formatter 批量重排。
- 使用 UTF-8、LF 换行、文件末尾换行；禁止通配符 import。
- `if`、`else`、`for`、增强 `for`、`while`、`do-while` 必须有大括号；正常的 `else if` 和单表达式 Lambda 允许保留。
- 使用系统 Maven 依次执行 `mvn spotless:apply`、`mvn spotless:check`、`mvn checkstyle:check` 与 `mvn -B -ntp verify`；离线环境使用自身 Maven settings 并加 `-o -s <settings.xml>`。
- 只处理 `src/main/java`、`src/test/java` 和 `scripts` 中的手写 Java 文件；不格式化 `target` 中的生成代码。不要清理或覆盖已有 `data/events`。
