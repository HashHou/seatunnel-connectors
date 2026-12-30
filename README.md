# TideKit · 潮汐

TideKit 是一个基于 Apache SeaTunnel 的轻量级数据中台项目。当前提供 **达梦数据库（DM）CDC 源连接器**，可以先读取存量数据，再通过 LogMiner 从归档日志中持续采集已提交的变更。

[生产源码](connectors/connector-cdc-dm/src/main/java/org/apache/seatunnel/connectors/cdc/dm/) · [单元测试](connectors/connector-cdc-dm/src/test/java/org/apache/seatunnel/connectors/cdc/dm/) · [构建与测试](#构建与测试) · [部署连接器](#部署连接器) · [运行示例](#运行示例) · [常见问题](#常见问题)

## 开发进度

| 模块 | 进度 | 功能 |
| --- | --- | --- |
| [DM CDC](connectors/connector-cdc-dm/) | 已有源码和单元测试 | 全量快照、增量采集、事务缓冲与检查点恢复 |
| DolphinScheduler 集成 | 规划中 | 提交 SeaTunnel 作业并跟踪运行状态 |
| 吞吐率监控 | 规划中 | 按读取、写入和提交阶段统计每秒行数与字节数 |

`main` 是稳定分支，`develop` 是日常开发分支。当前连接器位于 `develop`，尚未合并到 `main`。

## 目录结构

```text
connectors/
└── connector-cdc-dm/
    ├── pom.xml
    ├── deploy/
    │   └── plugin-mapping-dm-cdc.properties
    └── src/
        ├── main/
        │   ├── java/          # 连接器实现
        │   └── resources/     # SeaTunnel 工厂的 SPI 注册文件
        └── test/
            └── java/          # 单元测试
```

连接器模块目录与 Maven 的 `artifactId` 同名，采用小写字母、数字和连字符。版本号在 `pom.xml` 中维护。生产代码和测试代码遵循 [Maven 标准目录布局](https://maven.apache.org/guides/introduction/introduction-to-the-standard-directory-layout.html)，测试类不会打入连接器 JAR。

## 构建与测试

使用 JDK 11 和 Maven 3.9。连接器是独立的 Maven 模块，目标引擎为 SeaTunnel Zeta 3.1.0。普通单元测试无需连接达梦实例。

```bash
git clone --branch develop https://github.com/HashHou/tidekit.git
cd tidekit/connectors/connector-cdc-dm
mvn -B -ntp verify
```

构建成功后，连接器位于 `target/connector-cdc-dm-3.1.0-SNAPSHOT.jar`。依赖版本见 [pom.xml](connectors/connector-cdc-dm/pom.xml)。

## 部署连接器

在运行 SeaTunnel 的节点上完成以下配置。集群部署时，请确保各节点使用相同版本的连接器、驱动和插件映射。

| 文件 | 目标位置 |
| --- | --- |
| `connector-cdc-dm-3.1.0-SNAPSHOT.jar` | `$SEATUNNEL_HOME/connectors/` |
| `DmJdbcDriver18-8.1.3.140.jar` | `$SEATUNNEL_HOME/lib/` |

达梦 JDBC 驱动需单独准备。

### 注册 DM-CDC 插件

[deploy/plugin-mapping-dm-cdc.properties](connectors/connector-cdc-dm/deploy/plugin-mapping-dm-cdc.properties) 只包含一条插件映射。SeaTunnel 用它将作业里的 `DM-CDC` 关联到 `connector-cdc-dm` 连接器。**不要用这个片段覆盖引擎的完整映射文件。**

1. 打开实际运行节点的 `$SEATUNNEL_HOME/connectors/plugin-mapping.properties`，查找 `seatunnel.source.DM-CDC`。
2. 如果没有这个键，将下方配置单独追加到文件末尾。如果已有相同映射，跳过此步。如果值不同，确认当前连接器版本后修改原条目，同一个键只保留一条有效配置。

   ```properties
   seatunnel.source.DM-CDC = connector-cdc-dm
   ```

3. 在 Linux 上执行以下命令核对结果。应只输出一行，且右侧的值为 `connector-cdc-dm`。

   ```bash
   grep -nE '^[[:space:]]*seatunnel[.]source[.]DM-CDC[[:space:]]*=' \
     "$SEATUNNEL_HOME/connectors/plugin-mapping.properties"
   ```

### 达梦端准备

- 请 DBA 核对归档和逻辑日志参数。连接器要求 `ARCH_INI=1`、`RLOG_APPEND_LOGIC=2`，若实例提供 `RLOG_LLOG_COMPRESS`，其值应为 `0`。
- 采集账号需要能读取目标表和元数据、查询归档及事务视图，并调用 `DBMS_LOGMNR`。默认严格快照模式需要能探测活动事务。
- 首次验证建议选用带主键的小型测试表。当前连接器会拒绝包含 `BLOB`、`CLOB`、`NCLOB`、`IMAGE`、`BFILE` 或 `TEXT` 列的表。

## 运行示例

下面的任务将测试表 `APP.ORDERS` 的快照和后续变更输出到控制台。先确认已安装 Console 连接器，再将示例保存为 `$SEATUNNEL_HOME/config/dm-cdc.local.conf`，按测试环境替换连接信息和表名。

> 请勿把真实凭据提交到仓库。Console 会打印数据行，只用于脱敏测试数据。

```hocon
env {
  job.mode = "STREAMING"
  parallelism = 1
  checkpoint.interval = 30000
}

source {
  DM-CDC {
    url = "jdbc:dm://dm-host:5236"
    username = "YOUR_CDC_USER"
    password = "YOUR_CDC_PASSWORD"
    table-names = ["APP.ORDERS"]
    startup.mode = "INITIAL"
    logminer.transaction-mode = "BUFFERED"
    snapshot.consistency.strict = true
    logminer.switch-logfile = false
    ddl.policy = "FAIL"
  }
}

sink {
  Console {}
}
```

在 Linux 上使用 SeaTunnel 本地模式启动：

```bash
cd "$SEATUNNEL_HOME"
./bin/seatunnel.sh --config ./config/dm-cdc.local.conf -m local
```

先检查已有数据是否输出，再在测试表中插入、更新或删除一行并提交事务。等相应日志归档后，检查控制台是否收到变更。流式作业会持续运行，验证完成后可手动停止。

### 选择启动位置

| `startup.mode` | 读取起点 | 额外参数 |
| --- | --- | --- |
| `INITIAL`（默认） | 先读全量快照，再接续增量 | 无 |
| `LATEST` | 跳过快照，从启动时获取的日志位点开始 | 无 |
| `SCN` | 从指定日志位点开始 | `startup.scn`，正整数 |
| `TIMESTAMP` | 从指定时间对应的归档日志起点开始，可能读到更早的记录 | `startup.timestamp`，Unix 时间戳，单位为毫秒 |

### 下游如何处理变更

- 普通更新输出一条 `UPDATE_AFTER`。主键变化时，先输出旧行的 `DELETE`，再输出新行的 `INSERT`。
- 默认的 `BUFFERED` 模式按事务缓存变更，收到提交记录后再发送。长事务会占用内存，超过缓冲上限时作业会失败。
- 快照与增量衔接、检查点恢复时可能重复读取。正式写入下游时，建议按主键幂等写入并验证删除语义。

## 常见问题

| 现象 | 优先检查 |
| --- | --- |
| 找不到 `DM-CDC` | 核对连接器 JAR 和实际启动目录，再按[注册步骤](#注册-dm-cdc-插件)检查映射。 |
| 找不到 `dm.jdbc.driver.DmDriver` | 检查运行节点的 `lib/` 是否包含达梦 JDBC 驱动。 |
| 快照结束后没有增量 | 确认事务已提交、日志已经归档，并检查采集账号的 LogMiner 权限。默认不会主动切换日志。 |
| 严格快照启动失败 | 检查 `V$TRX` 查询权限，以及归档日志能否覆盖最早的活动事务。 |
| 日志查询列数超限 | 将 `table-names` 中的表拆到多个作业。默认查询列数上限为 1000。 |

更多选项见 [DmCdcSourceOptions.java](connectors/connector-cdc-dm/src/main/java/org/apache/seatunnel/connectors/cdc/dm/config/DmCdcSourceOptions.java)。引擎安装和启动方式可查阅 SeaTunnel 官方的[部署指南](https://seatunnel.apache.org/docs/getting-started/locally/deployment/)和[本地快速入门](https://seatunnel.apache.org/docs/getting-started/locally/quick-start-seatunnel-engine/)。
