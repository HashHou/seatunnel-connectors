# SeaTunnel 连接器集合

本仓库集中维护 Apache SeaTunnel 的扩展连接器。每个连接器在 `connectors/` 下拥有独立的源码、测试、构建文件和使用文档，可以单独构建和部署。

## 连接器目录

| 连接器 | 类型 | 目标引擎 | 支持的场景 | 使用文档 |
| --- | --- | --- | --- | --- |
| [DM-CDC](https://github.com/HashHou/seatunnel-connectors/tree/develop/connectors/connector-cdc-dm) | Source | SeaTunnel Zeta 3.1.0 | 达梦数据库全量快照、LogMiner 增量采集和断点恢复 | [构建与部署](https://github.com/HashHou/seatunnel-connectors/blob/develop/connectors/connector-cdc-dm/README.md#构建与测试) · [配置示例](https://github.com/HashHou/seatunnel-connectors/blob/develop/connectors/connector-cdc-dm/README.md#运行示例) |

当前源码位于 [develop 分支](https://github.com/HashHou/seatunnel-connectors/tree/develop)。`main` 用于稳定版本，目前尚未发布正式版。

## 快速开始

以达梦 CDC 连接器为例，准备 JDK 11 和 Maven 3.9 后，在仓库根目录通过 `-f` 指定模块的 POM。单元测试无需连接数据库。

```bash
git clone --branch develop https://github.com/HashHou/seatunnel-connectors.git
cd seatunnel-connectors
mvn -B -ntp -f connectors/connector-cdc-dm/pom.xml verify
```

构建产物位于 `connectors/connector-cdc-dm/target/`。部署前请阅读[插件注册说明](https://github.com/HashHou/seatunnel-connectors/blob/develop/connectors/connector-cdc-dm/README.md#注册-dm-cdc-插件)，确认驱动、插件映射和数据库参数。

## 新增连接器

1. 从 `develop` 创建功能分支，在 `connectors/` 下新建与 Maven `artifactId` 同名的模块，例如 `connector-cdc-<数据库名>`。目录名采用小写字母、数字和连字符，版本号放在 `pom.xml` 中。
2. 按 Maven 标准布局组织 `src/main/java`、`src/main/resources` 和 `src/test/java`。部署用的插件映射片段放在模块的 `deploy/` 目录中。
3. 在模块 README 中写明适配版本、依赖、构建命令、脱敏配置示例和限制。验证构建后，在上方目录添加入口。
