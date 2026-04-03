# ThingsBoard Edge - Code Wiki

## 目录

1. [项目概述](#1-项目概述)
2. [项目架构](#2-项目架构)
3. [核心模块详解](#3-核心模块详解)
4. [关键类与接口说明](#4-关键类与接口说明)
5. [依赖关系](#5-依赖关系)
6. [项目运行方式](#6-项目运行方式)
7. [配置说明](#7-配置说明)
8. [扩展开发指南](#8-扩展开发指南)

---

## 1. 项目概述

### 1.1 项目简介

**ThingsBoard Edge** 是 ThingsBoard 开源物联网平台的边缘计算版本，专为边缘计算场景设计。它允许用户在数据源附近处理和分析数据，提高性能并降低延迟，同时与 ThingsBoard Cloud 无缝同步。

### 1.2 核心特性

| 特性 | 描述 |
|------|------|
| **本地部署与存储** | 在与云端无连接时本地存储和处理设备数据，连接恢复后同步到云端 |
| **流量过滤** | 在边缘端过滤数据，仅将部分数据推送到云端 |
| **本地告警** | 无需云端连接即可实时响应现场关键情况 |
| **实时仪表板** | 监控本地事件和时序数据，支持 SCADA 风格的 HMI |
| **批量更新** | 一键更新数千个 Edge 配置 |

### 1.3 技术栈

| 层级 | 技术 |
|------|------|
| **后端** | Java 25, Spring Boot 3.5.12, gRPC, Netty |
| **前端** | Angular 20, TypeScript 5.9, Tailwind CSS |
| **数据库** | PostgreSQL (主), Cassandra (可选), TimescaleDB (时序) |
| **消息队列** | Kafka, 内置内存队列 |
| **缓存** | Redis/Valkey |
| **构建工具** | Maven, Gradle (打包) |
| **容器化** | Docker, Docker Compose |

### 1.4 版本信息

- **当前版本**: 4.4.0EDGE-SNAPSHOT
- **许可证**: Apache 2.0
- **组织**: The ThingsBoard Authors

---

## 2. 项目架构

### 2.1 整体架构图

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         ThingsBoard Edge                                 │
├─────────────────────────────────────────────────────────────────────────┤
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │                      UI Layer (Angular)                          │    │
│  │  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐           │    │
│  │  │ Dashboard│ │  Device  │ │   Rule   │ │   Alarm  │           │    │
│  │  │   Pages  │ │  Management│ │  Chain  │ │  Widget  │           │    │
│  │  └──────────┘ └──────────┘ └──────────┘ └──────────┘           │    │
│  └─────────────────────────────────────────────────────────────────┘    │
│                              │ REST API / WebSocket                      │
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │                    Application Layer                             │    │
│  │  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐           │    │
│  │  │Controller│ │  Service │ │   RPC    │ │  Install │           │    │
│  │  │   Layer  │ │   Layer  │ │  Handler │ │  Service │           │    │
│  │  └──────────┘ └──────────┘ └──────────┘ └──────────┘           │    │
│  └─────────────────────────────────────────────────────────────────┘    │
│                              │                                           │
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │                     Core Services                                │    │
│  │  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐           │    │
│  │  │   Rule   │ │  Actor   │ │   Edge   │ │ Calculated│           │    │
│  │  │  Engine  │ │  System  │ │   RPC    │ │   Field   │           │    │
│  │  └──────────┘ └──────────┘ └──────────┘ └──────────┘           │    │
│  └─────────────────────────────────────────────────────────────────┘    │
│                              │                                           │
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │                    Transport Layer                               │    │
│  │  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐           │    │
│  │  │   MQTT   │ │   HTTP   │ │   CoAP   │ │   SNMP   │           │    │
│  │  │ Transport│ │ Transport│ │ Transport│ │ Transport│           │    │
│  │  └──────────┘ └──────────┘ └──────────┘ └──────────┘           │    │
│  └─────────────────────────────────────────────────────────────────┘    │
│                              │                                           │
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │                    Data Access Layer                             │    │
│  │  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐           │    │
│  │  │    DAO   │ │   Cache  │ │   Queue  │ │  Storage │           │    │
│  │  │  Layer   │ │  Layer   │ │  Layer   │ │  Layer   │           │    │
│  │  └──────────┘ └──────────┘ └──────────┘ └──────────┘           │    │
│  └─────────────────────────────────────────────────────────────────┘    │
│                              │                                           │
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │                    External Systems                              │    │
│  │  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐           │    │
│  │  │PostgreSQL│ │  Kafka   │ │  Redis   │ │ThingsBoard│           │    │
│  │  │  (DB)    │ │ (Queue)  │ │ (Cache)  │ │  Cloud    │           │    │
│  │  └──────────┘ └──────────┘ └──────────┘ └──────────┘           │    │
│  └─────────────────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────────────┘
```

### 2.2 模块依赖关系图

```
                    ┌──────────────┐
                    │  application │  (主应用入口)
                    └──────┬───────┘
                           │
        ┌──────────────────┼──────────────────┐
        │                  │                  │
        ▼                  ▼                  ▼
┌───────────────┐  ┌───────────────┐  ┌───────────────┐
│   ui-ngx      │  │  rule-engine  │  │      dao      │
│  (前端UI)     │  │  (规则引擎)   │  │  (数据访问)   │
└───────────────┘  └───────┬───────┘  └───────┬───────┘
                           │                  │
                           ▼                  ▼
                   ┌───────────────────────────────┐
                   │            common             │
                   │  (公共模块集合)               │
                   ├───────────────────────────────┤
                   │ data | actor | queue | cache  │
                   │ proto | message | dao-api     │
                   │ edge-api | transport | stats  │
                   │ script | edqs | discovery-api │
                   └───────────────────────────────┘
```

### 2.3 目录结构

```
thingsboard/
├── application/          # 主应用模块
│   ├── src/main/java/    # Java源代码
│   ├── src/main/resources/ # 配置文件和资源
│   └── pom.xml
├── common/               # 公共模块集合
│   ├── actor/           # Actor系统实现
│   ├── cache/           # 缓存抽象层
│   ├── cluster-api/     # 集群API
│   ├── coap-server/     # CoAP服务器
│   ├── dao-api/         # DAO接口定义
│   ├── data/            # 数据模型定义
│   ├── discovery-api/   # 服务发现API
│   ├── edge-api/        # Edge RPC API
│   ├── edqs/            # 边缘数据查询服务
│   ├── message/         # 消息定义
│   ├── proto/           # Protocol Buffers定义
│   ├── queue/           # 消息队列抽象
│   ├── script/          # 脚本执行引擎
│   ├── stats/           # 统计服务
│   ├── transport/       # 传输协议实现
│   │   ├── mqtt/        # MQTT传输
│   │   ├── http/        # HTTP传输
│   │   ├── coap/        # CoAP传输
│   │   ├── lwm2m/       # LwM2M传输
│   │   └── snmp/        # SNMP传输
│   ├── util/            # 工具类
│   └── version-control/ # 版本控制
├── dao/                  # 数据访问层实现
├── docker/               # Docker配置(服务端)
├── docker-edge/          # Docker配置(Edge端)
├── msa/                  # 微服务架构配置
│   ├── tb-edge/         # Edge微服务
│   └── tb-edge-node/    # Edge节点
├── netty-mqtt/           # Netty MQTT客户端
├── packaging/            # 打包配置
│   ├── java/            # Java打包
│   └── js/              # JS执行器打包
├── rest-client/          # REST客户端
├── rule-engine/          # 规则引擎
│   ├── rule-engine-api/ # 规则引擎API
│   └── rule-engine-components/ # 规则组件
├── tools/                # 工具脚本
├── ui-ngx/               # Angular前端
│   ├── src/app/         # 应用代码
│   │   ├── core/        # 核心模块
│   │   ├── modules/     # 功能模块
│   │   └── shared/      # 共享模块
│   └── package.json
├── pom.xml               # Maven父POM
└── build.sh              # 构建脚本
```

---

## 3. 核心模块详解

### 3.1 Application 模块

**路径**: `application/`

**职责**: 应用程序入口点，整合所有模块，提供REST API和WebSocket服务。

**核心类**:

| 类名 | 描述 |
|------|------|
| `TbEdgeApplication` | Spring Boot应用入口类 |
| `TbEdgeInstallApplication` | 安装/升级应用入口 |
| `ThingsboardInstallService` | 数据库安装和迁移服务 |

**主要Controller**:

| Controller | 职责 |
|------------|------|
| `DeviceController` | 设备管理API |
| `AssetController` | 资产管理API |
| `AlarmController` | 告警管理API |
| `RuleChainController` | 规则链管理API |
| `DashboardController` | 仪表板管理API |
| `TelemetryController` | 遥测数据API |
| `RpcV1Controller` / `RpcV2Controller` | RPC调用API |
| `EdgeController` | Edge管理API |
| `AuthController` | 认证授权API |
| `UserController` | 用户管理API |

### 3.2 Common 模块集合

#### 3.2.1 common/data - 数据模型

**职责**: 定义系统中所有实体数据模型。

**核心实体**:

```
org.thingsboard.server.common.data/
├── Device.java              # 设备实体
├── DeviceProfile.java       # 设备配置文件
├── Asset.java               # 资产实体
├── AssetProfile.java        # 资产配置文件
├── Alarm.java               # 告警实体
├── Tenant.java              # 租户实体
├── Customer.java            # 客户实体
├── User.java                # 用户实体
├── Dashboard.java           # 仪表板实体
├── RuleChain.java           # 规则链实体
├── Edge.java                # Edge实体
├── EntityView.java          # 实体视图
├── TbResource.java          # 资源实体
├── OtaPackage.java          # OTA升级包
├── ai/                      # AI模型相关
│   ├── AiModel.java
│   └── model/chat/         # 聊天模型配置
├── alarm/                   # 告警相关
│   ├── Alarm.java
│   └── rule/               # 告警规则
├── cf/                      # 计算字段
│   └── CalculatedField.java
├── device/                  # 设备相关
│   ├── credentials/        # 设备凭证
│   ├── data/               # 设备数据
│   └── profile/            # 设备配置
└── edge/                    # Edge相关
    ├── Edge.java
    └── EdgeEvent.java
```

#### 3.2.2 common/actor - Actor系统

**职责**: 实现基于Actor模型的并发处理系统，用于处理设备消息、规则链执行等。

**核心接口和类**:

| 类/接口 | 描述 |
|---------|------|
| `TbActorSystem` | Actor系统核心接口，管理Actor生命周期 |
| `TbActor` | Actor接口，定义消息处理行为 |
| `TbActorRef` | Actor引用，用于发送消息 |
| `TbActorId` | Actor标识符 |
| `TbActorCreator` | Actor创建器接口 |
| `DefaultTbActorSystem` | Actor系统默认实现 |
| `AbstractTbActor` | Actor抽象基类 |

**Actor系统特性**:
- 支持多Dispatcher（调度器）
- 支持高优先级消息
- 支持Actor层级结构
- 支持广播消息到子Actor

#### 3.2.3 common/queue - 消息队列

**职责**: 提供消息队列抽象层，支持Kafka和内存队列。

**核心组件**:

| 组件 | 描述 |
|------|------|
| `TbQueueConsumerTemplate` | 队列消费者模板 |
| `TbQueueProducerTemplate` | 队列生产者模板 |
| `TbKafkaConsumerTemplate` | Kafka消费者实现 |
| `TbKafkaProducerTemplate` | Kafka生产者实现 |
| `PartitionService` | 分区服务 |
| `DiscoveryService` | 服务发现 |

**消息类型**:
- 遥测消息
- 属性消息
- RPC消息
- 规则引擎消息

#### 3.2.4 common/transport - 传输协议

**职责**: 实现多种IoT协议的传输层。

**支持的协议**:

| 协议 | 模块 | 描述 |
|------|------|------|
| MQTT | `transport/mqtt` | 支持MQTT 3.1/3.1.1/5.0 |
| HTTP | `transport/http` | RESTful API传输 |
| CoAP | `transport/coap` | 约束应用协议 |
| LwM2M | `transport/lwm2m` | 轻量级M2M协议 |
| SNMP | `transport/snmp` | 简单网络管理协议 |

**核心接口**:

```java
public interface TransportService {
    // 设备认证
    void process(ValidateDeviceTokenRequestMsg msg, TransportServiceCallback callback);
    
    // 遥测上报
    void process(SessionInfoProto sessionInfo, PostTelemetryMsg msg, TransportServiceCallback callback);
    
    // 属性上报
    void process(SessionInfoProto sessionInfo, PostAttributeMsg msg, TransportServiceCallback callback);
    
    // RPC处理
    void process(SessionInfoProto sessionInfo, ToDeviceRpcResponseMsg msg, TransportServiceCallback callback);
    
    // 会话管理
    SessionMetaData registerAsyncSession(SessionInfoProto sessionInfo, SessionMsgListener listener);
    void deregisterSession(SessionInfoProto sessionInfo);
}
```

#### 3.2.5 common/edge-api - Edge RPC API

**职责**: 定义Edge与Cloud之间的RPC通信接口。

**核心接口**:

```java
public interface EdgeRpcClient {
    // 连接到Cloud
    void connect(String integrationKey, String integrationSecret,
                 Consumer<UplinkResponseMsg> onUplinkResponse,
                 Consumer<EdgeConfiguration> onEdgeUpdate,
                 Consumer<DownlinkMsg> onDownlink,
                 Consumer<Exception> onError);
    
    // 断开连接
    void disconnect(boolean onError);
    
    // 发送上行消息
    void sendUplinkMsg(UplinkMsg uplinkMsg);
    
    // 发送同步请求
    void sendSyncRequestMsg(boolean fullSyncRequired);
}
```

**消息流向**:
- **Uplink**: Edge → Cloud (设备数据、事件上报)
- **Downlink**: Cloud → Edge (配置更新、RPC命令)

### 3.3 DAO 模块

**路径**: `dao/`

**职责**: 数据访问层实现，支持PostgreSQL和Cassandra。

**数据库Schema**:

| 文件 | 描述 |
|------|------|
| `schema-entities.sql` | 实体表结构 |
| `schema-entities-idx.sql` | 索引定义 |
| `schema-functions.sql` | 数据库函数 |
| `schema-ts-psql.sql` | 时序表结构 |
| `schema-timescale.sql` | TimescaleDB配置 |

**核心DAO接口** (定义在 `common/dao-api`):

| 接口 | 描述 |
|------|------|
| `DeviceDao` | 设备数据访问 |
| `AssetDao` | 资产数据访问 |
| `AlarmDao` | 告警数据访问 |
| `TenantDao` | 租户数据访问 |
| `UserDao` | 用户数据访问 |
| `EventDao` | 事件数据访问 |

### 3.4 Rule Engine 模块

**路径**: `rule-engine/`

**职责**: 规则引擎实现，处理数据流和业务逻辑。

**子模块**:

| 子模块 | 描述 |
|--------|------|
| `rule-engine-api` | 规则引擎API定义 |
| `rule-engine-components` | 规则节点组件实现 |

**规则节点类型**:
- **Filter**: 消息过滤
- **Enrichment**: 消息增强
- **Transformation**: 消息转换
- **Action**: 动作执行
- **External**: 外部系统集成

### 3.5 UI-NGX 模块

**路径**: `ui-ngx/`

**职责**: Angular前端应用，提供Web UI。

**目录结构**:

```
ui-ngx/src/app/
├── core/                  # 核心模块
│   ├── api/              # API服务
│   │   ├── entity-data.service.ts
│   │   ├── alarm-data.service.ts
│   │   └── widget-subscription.ts
│   ├── auth/             # 认证模块
│   ├── http/             # HTTP服务
│   │   ├── device.service.ts
│   │   ├── asset.service.ts
│   │   ├── alarm.service.ts
│   │   └── ...
│   ├── services/         # 通用服务
│   └── ws/               # WebSocket服务
├── modules/              # 功能模块
│   ├── home/             # 主页模块
│   ├── login/            # 登录模块
│   └── dashboard/        # 仪表板模块
└── shared/               # 共享模块
    ├── components/       # 共享组件
    ├── models/           # 数据模型
    └── services/         # 共享服务
```

**主要技术栈**:
- Angular 20.3.18
- Angular Material 20.2.14
- NgRx (状态管理)
- ECharts (图表)
- Leaflet (地图)
- Tailwind CSS

---

## 4. 关键类与接口说明

### 4.1 应用入口类

#### TbEdgeApplication

**文件**: [application/src/main/java/org/thingsboard/server/TbEdgeApplication.java](file:///workspace/application/src/main/java/org/thingsboard/server/TbEdgeApplication.java)

```java
@SpringBootConfiguration
@EnableAsync
@EnableScheduling
@ComponentScan({"org.thingsboard.server", "org.thingsboard.script", "org.thingsboard.edge"})
public class TbEdgeApplication {
    public static void main(String[] args) {
        SpringApplication.run(TbEdgeApplication.class, updateArguments(args));
    }
}
```

**关键点**:
- 使用Spring Boot自动配置
- 启用异步处理和调度
- 扫描三个包: `org.thingsboard.server`, `org.thingsboard.script`, `org.thingsboard.edge`

### 4.2 Actor系统核心类

#### TbActorSystem

**文件**: [common/actor/src/main/java/org/thingsboard/server/actors/TbActorSystem.java](file:///workspace/common/actor/src/main/java/org/thingsboard/server/actors/TbActorSystem.java)

```java
public interface TbActorSystem {
    ScheduledExecutorService getScheduler();
    void createDispatcher(String dispatcherId, ExecutorService executor);
    TbActorRef createRootActor(String dispatcherId, TbActorCreator creator);
    TbActorRef createChildActor(String dispatcherId, TbActorCreator creator, TbActorId parent);
    void tell(TbActorId target, TbActorMsg actorMsg);
    void broadcastToChildren(TbActorId parent, TbActorMsg msg);
}
```

**使用场景**:
- 设备Actor管理
- 规则链Actor执行
- 租户Actor隔离

### 4.3 传输服务接口

#### TransportService

**文件**: [common/transport/transport-api/src/main/java/org/thingsboard/server/common/transport/TransportService.java](file:///workspace/common/transport/transport-api/src/main/java/org/thingsboard/server/common/transport/TransportService.java)

**核心方法**:

| 方法 | 描述 |
|------|------|
| `process(ValidateDeviceTokenRequestMsg)` | 验证设备Token |
| `process(PostTelemetryMsg)` | 处理遥测数据 |
| `process(PostAttributeMsg)` | 处理属性数据 |
| `registerAsyncSession()` | 注册异步会话 |
| `deregisterSession()` | 注销会话 |

### 4.4 Edge RPC客户端

#### EdgeRpcClient

**文件**: [common/edge-api/src/main/java/org/thingsboard/edge/rpc/EdgeRpcClient.java](file:///workspace/common/edge-api/src/main/java/org/thingsboard/edge/rpc/EdgeRpcClient.java)

```java
public interface EdgeRpcClient {
    void connect(String integrationKey, String integrationSecret,
                 Consumer<UplinkResponseMsg> onUplinkResponse,
                 Consumer<EdgeConfiguration> onEdgeUpdate,
                 Consumer<DownlinkMsg> onDownlink,
                 Consumer<Exception> onError);
    void sendUplinkMsg(UplinkMsg uplinkMsg);
    void sendSyncRequestMsg(boolean fullSyncRequired);
}
```

**实现类**: `EdgeGrpcClient` - 基于gRPC的实现

### 4.5 数据模型类

#### Device

**路径**: `common/data/src/main/java/org/thingsboard/server/common/data/Device.java`

**关键字段**:

| 字段 | 类型 | 描述 |
|------|------|------|
| `tenantId` | TenantId | 租户ID |
| `customerId` | CustomerId | 客户ID |
| `name` | String | 设备名称 |
| `type` | String | 设备类型 |
| `label` | String | 设备标签 |
| `deviceProfileId` | DeviceProfileId | 设备配置ID |

#### Alarm

**路径**: `common/data/src/main/java/org/thingsboard/server/common/data/alarm/Alarm.java`

**关键字段**:

| 字段 | 类型 | 描述 |
|------|------|------|
| `tenantId` | TenantId | 租户ID |
| `originator` | EntityId | 告警源 |
| `type` | String | 告警类型 |
| `severity` | AlarmSeverity | 告警级别 |
| `status` | AlarmStatus | 告警状态 |
| `startTs` | long | 开始时间戳 |
| `endTs` | long | 结束时间戳 |

---

## 5. 依赖关系

### 5.1 Maven模块依赖

```
application
├── common/actor
├── common/util
├── common/cluster-api
├── common/version-control
├── common/edge-api
├── common/edqs
├── common/discovery-api
├── rule-engine/rule-engine-api
├── rule-engine/rule-engine-components
├── common/transport/transport-api
├── common/transport/mqtt
├── common/transport/http
├── common/transport/coap
├── common/transport/lwm2m
├── common/transport/snmp
├── dao
├── common/queue
├── common/script/script-api
├── common/stats
└── ui-ngx (runtime)
```

### 5.2 外部依赖

| 依赖 | 版本 | 用途 |
|------|------|------|
| Spring Boot | 3.5.12 | 应用框架 |
| Netty | 4.1.132.Final | 网络框架 |
| gRPC | 1.76.0 | RPC通信 |
| Kafka Client | 3.9.1 | 消息队列 |
| PostgreSQL JDBC | - | 数据库驱动 |
| Cassandra Driver | 4.17.0 | Cassandra驱动 |
| Jackson | 2.21.1 | JSON处理 |
| Lombok | 1.18.44 | 代码简化 |
| Protobuf | 3.25.5 | 序列化 |

### 5.3 前端依赖

| 依赖 | 版本 | 用途 |
|------|------|------|
| Angular | 20.3.18 | 前端框架 |
| Angular Material | 20.2.14 | UI组件库 |
| NgRx Store | 20.1.0 | 状态管理 |
| ECharts | 5.5.2-TB | 图表库 |
| Leaflet | 1.9.4 | 地图库 |
| TypeScript | 5.9.3 | 编程语言 |
| Tailwind CSS | 3.4.19 | CSS框架 |

---

## 6. 项目运行方式

### 6.1 开发环境运行

#### 后端运行

```bash
# 1. 克隆项目
git clone https://github.com/thingsboard/thingsboard-edge.git
cd thingsboard-edge

# 2. 编译项目 (跳过测试)
mvn clean install -DskipTests

# 3. 运行应用 (需要先配置数据库)
cd application
mvn spring-boot:run
```

#### 前端运行

```bash
# 1. 进入前端目录
cd ui-ngx

# 2. 安装依赖
yarn install

# 3. 启动开发服务器
yarn start
# 或
npm run start
```

### 6.2 Docker部署

#### 使用Docker Compose

```bash
# Edge部署
cd docker-edge

# 配置环境变量
export CLOUD_ROUTING_KEY=your-routing-key
export CLOUD_ROUTING_SECRET=your-secret
export CLOUD_RPC_HOST=thingsboard-cloud-host
export CLOUD_RPC_PORT=7070

# 启动服务
docker-compose up -d
```

#### Docker Compose服务

| 服务 | 端口 | 描述 |
|------|------|------|
| tb-edge | 8080, 1883 | Edge主服务 |
| zookeeper | 2181 | 协调服务 |
| kafka | 9092 | 消息队列 |
| postgres | 5432 | 数据库 |

### 6.3 生产环境部署

#### 构建生产包

```bash
# 构建所有模块
./build.sh

# 或指定模块
./build.sh application

# 构建Docker镜像
mvn clean install -DskipTests -Ddockerfile.skip=false
```

#### 安装脚本

```bash
# Linux安装
sudo ./packaging/java/scripts/install/install.sh

# Windows安装
.\packaging\java\scripts\windows\install.bat
```

### 6.4 数据库初始化

```bash
# 运行安装应用
java -jar application/target/tb-edge-*-boot.jar --spring.config.name=tb-edge

# 或使用安装类
java -cp application/target/tb-edge-*-boot.jar \
  org.thingsboard.server.TbEdgeInstallApplication
```

---

## 7. 配置说明

### 7.1 主配置文件

**文件**: `application/src/main/resources/tb-edge.yml`

### 7.2 核心配置项

#### 服务器配置

```yaml
server:
  address: "${HTTP_BIND_ADDRESS:0.0.0.0}"
  port: "${HTTP_BIND_PORT:8080}"
  ssl:
    enabled: "${SSL_ENABLED:false}"
```

#### Cloud连接配置

```yaml
cloud:
  routingKey: "${CLOUD_ROUTING_KEY:}"
  secret: "${CLOUD_ROUTING_SECRET:}"
  reconnect_timeout: "${CLOUD_RECONNECT_TIMEOUT:3000}"
  rpc:
    host: "${CLOUD_RPC_HOST:localhost}"
    port: "${CLOUD_RPC_PORT:7070}"
    timeout: "${CLOUD_RPC_TIMEOUT:5}"
    keep_alive_time_sec: "${CLOUD_RPC_KEEP_ALIVE_TIME_SEC:10}"
    ssl:
      enabled: "${CLOUD_RPC_SSL_ENABLED:false}"
```

#### 数据库配置

```yaml
spring:
  data:
    postgres:
      url: "${SPRING_DATASOURCE_URL:jdbc:postgresql://localhost:5432/thingsboard}"
      username: "${SPRING_DATASOURCE_USERNAME:postgres}"
      password: "${SPRING_DATASOURCE_PASSWORD:postgres}"
```

#### 消息队列配置

```yaml
queue:
  type: "${QUEUE_TYPE:kafka}"  # kafka 或 in-memory
  kafka:
    bootstrap.servers: "${KAFKA_SERVERS:localhost:9092}"
```

#### 缓存配置

```yaml
cache:
  type: "${CACHE_TYPE:redis}"
  redis:
    host: "${REDIS_HOST:localhost}"
    port: "${REDIS_PORT:6379}"
```

### 7.3 环境变量

| 变量 | 默认值 | 描述 |
|------|--------|------|
| `HTTP_BIND_ADDRESS` | 0.0.0.0 | HTTP绑定地址 |
| `HTTP_BIND_PORT` | 8080 | HTTP端口 |
| `CLOUD_ROUTING_KEY` | - | Edge路由Key |
| `CLOUD_ROUTING_SECRET` | - | Edge密钥 |
| `CLOUD_RPC_HOST` | localhost | Cloud主机 |
| `CLOUD_RPC_PORT` | 7070 | Cloud RPC端口 |
| `SPRING_DATASOURCE_URL` | - | 数据库URL |
| `KAFKA_SERVERS` | localhost:9092 | Kafka地址 |
| `REDIS_HOST` | localhost | Redis主机 |

---

## 8. 扩展开发指南

### 8.1 添加新的传输协议

1. 在 `common/transport/` 下创建新模块
2. 实现 `TransportService` 接口
3. 定义协议特定的消息处理器
4. 在 `application` 模块中注册传输服务

### 8.2 添加新的规则节点

1. 在 `rule-engine/rule-engine-components` 中创建节点类
2. 继承 `AbstractRuleNode` 或实现 `RuleNode` 接口
3. 定义节点配置和描述
4. 注册到组件库

### 8.3 添加新的数据实体

1. 在 `common/data` 中定义实体类
2. 在 `common/dao-api` 中定义DAO接口
3. 在 `dao` 模块中实现DAO
4. 创建相应的Controller和Service

### 8.4 前端扩展

1. 在 `ui-ngx/src/app/modules` 添加功能模块
2. 在 `ui-ngx/src/app/shared/components` 添加共享组件
3. 在 `ui-ngx/src/app/core/http` 添加API服务

---

## 附录

### A. 常用命令

```bash
# 完整构建
mvn clean install

# 跳过测试构建
mvn clean install -DskipTests

# 跳过打包构建
mvn clean install -DskipTests -Dpkg.skip=true

# 运行特定测试
mvn test -Dtest=TestClassName

# 生成IDE项目文件
mvn idea:idea  # IntelliJ IDEA
mvn eclipse:eclipse  # Eclipse
```

### B. 日志配置

日志配置文件: `application/src/main/resources/logback.xml`

日志级别可通过 `tb-edge.yml` 调整:

```yaml
logging:
  level:
    root: INFO
    org.thingsboard: DEBUG
    org.springframework: WARN
```

### C. API文档

启动应用后访问:
- Swagger UI: `http://localhost:8080/swagger-ui.html`
- OpenAPI JSON: `http://localhost:8080/v3/api-docs`

### D. 相关链接

- 官方文档: https://thingsboard.io/docs/edge/
- GitHub: https://github.com/thingsboard/thingsboard-edge
- 社区支持: https://stackoverflow.com/questions/tagged/thingsboard
- 问题反馈: https://github.com/thingsboard/thingsboard/issues

---

*文档生成时间: 2026-04-03*
*项目版本: 4.4.0EDGE-SNAPSHOT*
