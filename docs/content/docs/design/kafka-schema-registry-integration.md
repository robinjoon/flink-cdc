# Flink CDC Kafka Connector - Schema Registry 통합 설계 문서

## 1. 개요

### 1.1 목적
이 문서는 Flink CDC Kafka Pipeline Connector에 Confluent Schema Registry를 통합하여 Avro 스키마 기반의 데이터 직렬화를 지원하는 방향을 제시합니다.

### 1.2 배경
현재 Kafka Connector는 JSON 기반 직렬화(Debezium JSON, Canal JSON)만 지원합니다. 대규모 데이터 파이프라인에서는 다음과 같은 이유로 Avro + Schema Registry 조합이 선호됩니다:

- **메시지 크기 최적화**: JSON 대비 최대 50-80% 메시지 크기 절감
- **스키마 진화(Schema Evolution)**: 호환성 규칙에 따른 안전한 스키마 변경 지원
- **타입 안전성**: 강타입 스키마 정의로 데이터 품질 향상
- **중앙 집중식 스키마 관리**: Schema Registry를 통한 스키마 버전 관리

---

## 2. 현재 아키텍처 분석

### 2.1 모듈 구조
```
flink-cdc-pipeline-connector-kafka/
├── src/main/java/org/apache/flink/cdc/connectors/kafka/
│   ├── sink/
│   │   ├── KafkaDataSinkFactory.java       # DataSink 팩토리 (진입점)
│   │   ├── KafkaDataSink.java              # Kafka Sink 래퍼
│   │   ├── KafkaDataSinkOptions.java       # 설정 옵션 정의
│   │   ├── PipelineKafkaRecordSerializationSchema.java  # 레코드 직렬화
│   │   ├── KafkaMetaDataApplier.java       # 스키마 변경 적용자
│   │   ├── KeySerializationFactory.java    # Key 직렬화 팩토리
│   │   ├── KeyFormat.java                  # Key 포맷 enum (JSON, CSV)
│   │   └── PartitionStrategy.java          # 파티션 전략 enum
│   ├── json/
│   │   ├── ChangeLogJsonFormatFactory.java # Value 직렬화 팩토리
│   │   ├── JsonSerializationType.java      # JSON 포맷 enum
│   │   ├── TableSchemaInfo.java            # 테이블별 스키마 정보 관리
│   │   ├── debezium/
│   │   │   ├── DebeziumJsonSerializationSchema.java      # Debezium JSON 직렬화
│   │   │   ├── DebeziumJsonRowDataSerializationSchema.java
│   │   │   └── DebeziumJsonStruct.java
│   │   └── canal/
│   │       ├── CanalJsonSerializationSchema.java         # Canal JSON 직렬화
│   │       └── CanalJsonStruct.java
│   ├── serialization/
│   │   ├── JsonSerializationSchema.java    # Key용 JSON 직렬화
│   │   └── CsvSerializationSchema.java     # Key용 CSV 직렬화
│   └── utils/
│       ├── KafkaSinkUtils.java
│       └── JsonRowDataSerializationSchemaUtils.java
```

### 2.2 현재 데이터 흐름

```
CDC Event
    │
    ▼
┌─────────────────────────────────────────────────────────┐
│ PipelineKafkaRecordSerializationSchema.serialize()     │
│                                                         │
│  ┌───────────────┐        ┌────────────────────────┐   │
│  │ Key 직렬화    │        │ Value 직렬화           │   │
│  │ (JSON/CSV)    │        │ (Debezium/Canal JSON)  │   │
│  └───────────────┘        └────────────────────────┘   │
│         │                           │                   │
│         ▼                           ▼                   │
│    byte[] key                  byte[] value             │
│                                                         │
└─────────────────────────────────────────────────────────┘
    │
    ▼
ProducerRecord<byte[], byte[]> → Kafka
```

### 2.3 핵심 클래스 분석

#### 2.3.1 KafkaDataSinkFactory (진입점)
**파일**: `sink/KafkaDataSinkFactory.java:54-112`

```java
public DataSink createDataSink(Context context) {
    // Key 포맷 결정 (JSON 또는 CSV)
    KeyFormat keyFormat = context.getFactoryConfiguration().get(KEY_FORMAT);
    // Value 포맷 결정 (DEBEZIUM_JSON 또는 CANAL_JSON)
    JsonSerializationType jsonSerializationType =
            context.getFactoryConfiguration().get(VALUE_FORMAT);

    // Key/Value 직렬화 스키마 생성
    SerializationSchema<Event> keySerialization =
            KeySerializationFactory.createSerializationSchema(...);
    SerializationSchema<Event> valueSerialization =
            ChangeLogJsonFormatFactory.createSerializationSchema(...);

    return new KafkaDataSink(...);
}
```

#### 2.3.2 DebeziumJsonSerializationSchema (Value 직렬화)
**파일**: `json/debezium/DebeziumJsonSerializationSchema.java`

핵심 기능:
1. **스키마 변경 이벤트 처리** (`serialize()` 메서드 라인 148-188)
   - `SchemaChangeEvent` 수신 시 `TableSchemaInfo` 생성/갱신
   - 테이블별 `DebeziumJsonRowDataSerializationSchema` 인스턴스 관리

2. **데이터 변경 이벤트 직렬화** (`serialize()` 메서드 라인 190-226)
   - INSERT/UPDATE/DELETE 이벤트를 Debezium JSON 구조로 변환

3. **CDC 스키마 → Debezium 스키마 변환** (`convertSchemaToDebeziumSchema()` 라인 234-331)
   - Kafka Connect SchemaBuilder 활용
   - CDC DataType → Debezium/Kafka Connect 타입 매핑

#### 2.3.3 TableSchemaInfo (테이블별 스키마 관리)
**파일**: `json/TableSchemaInfo.java`

```java
public class TableSchemaInfo {
    private final TableId tableId;
    private final Schema schema;                                    // CDC 스키마
    private final List<Integer> primaryKeyColumnIndexes;           // PK 컬럼 인덱스
    private final List<RecordData.FieldGetter> fieldGetters;       // 필드 추출기
    private final SerializationSchema<RowData> serializationSchema; // 직렬화 스키마

    // RecordData → RowData 변환
    public RowData getRowDataFromRecordData(RecordData recordData, boolean primaryKeyOnly);
}
```

### 2.4 현재 지원 포맷

| 구분 | 포맷 | 설명 |
|------|------|------|
| Key | JSON | 테이블 ID + PK 값을 JSON 형식으로 직렬화 |
| Key | CSV | 테이블 ID + PK 값을 CSV 형식으로 직렬화 |
| Value | DEBEZIUM_JSON | Debezium 호환 JSON 구조 (before/after/op/source) |
| Value | CANAL_JSON | Canal 호환 JSON 구조 (old/data/type) |

---

## 3. Schema Registry 통합 설계

### 3.1 목표 아키텍처

```
CDC Event
    │
    ▼
┌─────────────────────────────────────────────────────────────────┐
│ PipelineKafkaRecordSerializationSchema.serialize()             │
│                                                                 │
│  ┌───────────────────┐        ┌─────────────────────────────┐  │
│  │ Key 직렬화        │        │ Value 직렬화                │  │
│  │ (JSON/CSV/AVRO)   │        │ (Debezium/Canal JSON/AVRO)  │  │
│  └───────────────────┘        └─────────────────────────────┘  │
│         │                               │                       │
│         │ (AVRO 선택 시)                │ (AVRO 선택 시)        │
│         ▼                               ▼                       │
│  ┌────────────────────────────────────────────────────────┐    │
│  │              Schema Registry Client                     │    │
│  │  • 스키마 등록/조회                                      │    │
│  │  • 스키마 ID 관리                                        │    │
│  │  • 호환성 검증                                           │    │
│  └────────────────────────────────────────────────────────┘    │
│         │                               │                       │
│         ▼                               ▼                       │
│    byte[] key (Avro)              byte[] value (Avro)          │
│    [Magic][SchemaID][Data]        [Magic][SchemaID][Data]      │
└─────────────────────────────────────────────────────────────────┘
    │
    ▼
ProducerRecord<byte[], byte[]> → Kafka
```

### 3.2 신규 컴포넌트

#### 3.2.1 Value 포맷 확장
```java
// 기존: JsonSerializationType.java
public enum JsonSerializationType {
    DEBEZIUM_JSON,
    CANAL_JSON
}

// 변경: ValueSerializationType.java (제안)
public enum ValueSerializationType {
    DEBEZIUM_JSON,
    CANAL_JSON,
    AVRO,              // 새로 추가
    DEBEZIUM_AVRO      // 새로 추가 (Debezium 호환 Avro)
}
```

#### 3.2.2 신규 클래스 구조

```
flink-cdc-pipeline-connector-kafka/
└── src/main/java/org/apache/flink/cdc/connectors/kafka/
    ├── avro/                                    # 신규 패키지
    │   ├── AvroSerializationSchema.java        # 기본 Avro 직렬화
    │   ├── DebeziumAvroSerializationSchema.java # Debezium 호환 Avro 직렬화
    │   ├── AvroSchemaConverter.java            # CDC Schema → Avro Schema 변환
    │   └── TableAvroSchemaInfo.java            # 테이블별 Avro 스키마 정보
    └── registry/                                # 신규 패키지
        ├── SchemaRegistryClient.java           # Schema Registry 클라이언트 래퍼
        ├── SchemaRegistryConfig.java           # Schema Registry 설정
        └── SchemaEvolutionHandler.java         # 스키마 진화 처리기
```

### 3.3 핵심 클래스 설계

#### 3.3.1 AvroSchemaConverter
CDC Schema를 Avro Schema로 변환하는 유틸리티 클래스입니다.

```java
/**
 * CDC Schema를 Avro Schema로 변환
 *
 * 위치: avro/AvroSchemaConverter.java
 */
public class AvroSchemaConverter {

    /**
     * CDC Schema를 Avro Schema로 변환
     *
     * @param tableId 테이블 식별자
     * @param schema CDC 스키마
     * @return Avro Schema
     */
    public static org.apache.avro.Schema convertToAvroSchema(
            TableId tableId,
            Schema schema) {

        SchemaBuilder.FieldAssembler<org.apache.avro.Schema> fields =
            SchemaBuilder.record(sanitizeName(tableId))
                .namespace(tableId.getSchemaName())
                .fields();

        for (Column column : schema.getColumns()) {
            org.apache.avro.Schema fieldSchema =
                convertDataType(column.getType());

            if (column.getType().isNullable()) {
                fieldSchema = SchemaBuilder.unionOf()
                    .nullType()
                    .and()
                    .type(fieldSchema)
                    .endUnion();
            }

            fields = fields.name(column.getName())
                .type(fieldSchema)
                .noDefault();
        }

        return fields.endRecord();
    }

    /**
     * CDC DataType을 Avro Schema로 변환
     */
    private static org.apache.avro.Schema convertDataType(DataType dataType) {
        switch (dataType.getTypeRoot()) {
            case BOOLEAN:
                return Schema.create(Schema.Type.BOOLEAN);
            case TINYINT:
            case SMALLINT:
            case INTEGER:
                return Schema.create(Schema.Type.INT);
            case BIGINT:
                return Schema.create(Schema.Type.LONG);
            case FLOAT:
                return Schema.create(Schema.Type.FLOAT);
            case DOUBLE:
                return Schema.create(Schema.Type.DOUBLE);
            case CHAR:
            case VARCHAR:
                return Schema.create(Schema.Type.STRING);
            case BINARY:
            case VARBINARY:
                return Schema.create(Schema.Type.BYTES);
            case DECIMAL:
                DecimalType decimalType = (DecimalType) dataType;
                return LogicalTypes.decimal(
                    decimalType.getPrecision(),
                    decimalType.getScale()
                ).addToSchema(Schema.create(Schema.Type.BYTES));
            case DATE:
                return LogicalTypes.date()
                    .addToSchema(Schema.create(Schema.Type.INT));
            case TIME_WITHOUT_TIME_ZONE:
                return LogicalTypes.timeMicros()
                    .addToSchema(Schema.create(Schema.Type.LONG));
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_TIME_ZONE:
                return LogicalTypes.timestampMicros()
                    .addToSchema(Schema.create(Schema.Type.LONG));
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return LogicalTypes.timestampMicros()
                    .addToSchema(Schema.create(Schema.Type.LONG));
            default:
                return Schema.create(Schema.Type.STRING);
        }
    }
}
```

#### 3.3.2 AvroSerializationSchema
Avro 기반 직렬화 스키마입니다.

```java
/**
 * Avro 직렬화 스키마
 *
 * 위치: avro/AvroSerializationSchema.java
 */
public class AvroSerializationSchema implements SerializationSchema<Event> {

    private final Map<TableId, TableAvroSchemaInfo> avroSerializers;
    private final String schemaRegistryUrl;
    private final Map<String, String> schemaRegistryConfigs;
    private final ZoneId zoneId;

    // Subject 네이밍 전략
    private final SubjectNameStrategy subjectNameStrategy;

    private transient CachedSchemaRegistryClient schemaRegistryClient;

    @Override
    public void open(InitializationContext context) throws Exception {
        this.schemaRegistryClient = new CachedSchemaRegistryClient(
            schemaRegistryUrl,
            1000,  // cache capacity
            schemaRegistryConfigs
        );
    }

    @Override
    public byte[] serialize(Event event) {
        if (event instanceof SchemaChangeEvent) {
            handleSchemaChange((SchemaChangeEvent) event);
            return null;
        }

        DataChangeEvent dataChangeEvent = (DataChangeEvent) event;
        TableAvroSchemaInfo schemaInfo =
            avroSerializers.get(dataChangeEvent.tableId());

        return schemaInfo.serialize(dataChangeEvent);
    }

    private void handleSchemaChange(SchemaChangeEvent event) {
        Schema cdcSchema;
        if (event instanceof CreateTableEvent) {
            cdcSchema = ((CreateTableEvent) event).getSchema();
        } else {
            cdcSchema = SchemaUtils.applySchemaChangeEvent(
                avroSerializers.get(event.tableId()).getCdcSchema(),
                event
            );
        }

        // CDC Schema → Avro Schema 변환
        org.apache.avro.Schema avroSchema =
            AvroSchemaConverter.convertToAvroSchema(event.tableId(), cdcSchema);

        // Schema Registry에 등록
        String subject = subjectNameStrategy.subjectName(
            inferTopicName(event.tableId()),
            false,  // isKey
            avroSchema
        );

        int schemaId = schemaRegistryClient.register(subject, avroSchema);

        // TableAvroSchemaInfo 생성/갱신
        avroSerializers.put(
            event.tableId(),
            new TableAvroSchemaInfo(
                event.tableId(),
                cdcSchema,
                avroSchema,
                schemaId,
                zoneId
            )
        );
    }
}
```

#### 3.3.3 DebeziumAvroSerializationSchema
Debezium 형식의 Avro Envelope 구조를 지원합니다.

```java
/**
 * Debezium 호환 Avro 직렬화 스키마
 *
 * 위치: avro/DebeziumAvroSerializationSchema.java
 *
 * Debezium Avro Envelope 구조:
 * {
 *   "before": {...},   // nullable record
 *   "after": {...},    // nullable record
 *   "source": {...},   // source info
 *   "op": "c|u|d",     // operation
 *   "ts_ms": 123456    // timestamp
 * }
 */
public class DebeziumAvroSerializationSchema implements SerializationSchema<Event> {

    private final Map<TableId, DebeziumAvroEnvelopeInfo> envelopeInfoMap;
    private transient CachedSchemaRegistryClient schemaRegistryClient;

    @Override
    public byte[] serialize(Event event) {
        if (event instanceof SchemaChangeEvent) {
            handleSchemaChange((SchemaChangeEvent) event);
            return null;
        }

        DataChangeEvent dataChangeEvent = (DataChangeEvent) event;
        DebeziumAvroEnvelopeInfo envelopeInfo =
            envelopeInfoMap.get(dataChangeEvent.tableId());

        // Debezium Envelope 구조로 직렬화
        GenericRecord envelope = new GenericData.Record(
            envelopeInfo.getEnvelopeSchema()
        );

        switch (dataChangeEvent.op()) {
            case INSERT:
                envelope.put("before", null);
                envelope.put("after", convertToAvroRecord(
                    dataChangeEvent.after(),
                    envelopeInfo
                ));
                envelope.put("op", "c");
                break;
            case UPDATE:
            case REPLACE:
                envelope.put("before", convertToAvroRecord(
                    dataChangeEvent.before(),
                    envelopeInfo
                ));
                envelope.put("after", convertToAvroRecord(
                    dataChangeEvent.after(),
                    envelopeInfo
                ));
                envelope.put("op", "u");
                break;
            case DELETE:
                envelope.put("before", convertToAvroRecord(
                    dataChangeEvent.before(),
                    envelopeInfo
                ));
                envelope.put("after", null);
                envelope.put("op", "d");
                break;
        }

        envelope.put("source", createSourceInfo(dataChangeEvent));
        envelope.put("ts_ms", System.currentTimeMillis());

        return envelopeInfo.serialize(envelope);
    }

    /**
     * Debezium Envelope 스키마 생성
     */
    private org.apache.avro.Schema createEnvelopeSchema(
            TableId tableId,
            org.apache.avro.Schema valueSchema) {

        return SchemaBuilder.record("Envelope")
            .namespace("io.debezium.connector." + tableId.getSchemaName())
            .fields()
                .name("before")
                    .type(SchemaBuilder.unionOf().nullType().and().type(valueSchema).endUnion())
                    .withDefault(null)
                .name("after")
                    .type(SchemaBuilder.unionOf().nullType().and().type(valueSchema).endUnion())
                    .withDefault(null)
                .name("source")
                    .type(createSourceSchema())
                    .noDefault()
                .name("op")
                    .type().stringType().noDefault()
                .name("ts_ms")
                    .type().longType().noDefault()
            .endRecord();
    }
}
```

### 3.4 설정 옵션 확장

```java
/**
 * 확장된 Kafka Sink 옵션
 *
 * 위치: sink/KafkaDataSinkOptions.java에 추가
 */
public class KafkaDataSinkOptions {

    // 기존 옵션들...

    // === Schema Registry 관련 신규 옵션 ===

    public static final ConfigOption<String> SCHEMA_REGISTRY_URL =
        key("schema-registry.url")
            .stringType()
            .noDefaultValue()
            .withDescription("Schema Registry URL (e.g., http://localhost:8081)");

    public static final ConfigOption<String> SCHEMA_REGISTRY_SUBJECT_NAME_STRATEGY =
        key("schema-registry.subject-name-strategy")
            .stringType()
            .defaultValue("TopicNameStrategy")
            .withDescription(
                "Subject naming strategy: TopicNameStrategy, RecordNameStrategy, " +
                "TopicRecordNameStrategy"
            );

    public static final ConfigOption<Boolean> SCHEMA_REGISTRY_AUTO_REGISTER =
        key("schema-registry.auto-register-schemas")
            .booleanType()
            .defaultValue(true)
            .withDescription("Automatically register schemas with Schema Registry");

    public static final ConfigOption<String> SCHEMA_REGISTRY_COMPATIBILITY =
        key("schema-registry.compatibility")
            .stringType()
            .defaultValue("BACKWARD")
            .withDescription(
                "Schema compatibility mode: BACKWARD, FORWARD, FULL, NONE"
            );

    public static final ConfigOption<String> AVRO_CODEC =
        key("avro.codec")
            .stringType()
            .defaultValue("null")
            .withDescription("Avro compression codec: null, deflate, snappy, bzip2");

    // Value 포맷 옵션 확장
    public static final ConfigOption<ValueSerializationType> VALUE_FORMAT_EXTENDED =
        key("value.format")
            .enumType(ValueSerializationType.class)
            .defaultValue(ValueSerializationType.DEBEZIUM_JSON)
            .withDescription(
                "Value serialization format: debezium-json, canal-json, avro, debezium-avro"
            );
}
```

### 3.5 YAML 설정 예시

```yaml
# 기본 Avro 포맷
sink:
  type: kafka
  properties.bootstrap.servers: localhost:9092
  topic: cdc-events
  value.format: avro
  schema-registry.url: http://localhost:8081
  schema-registry.auto-register-schemas: true
  schema-registry.compatibility: BACKWARD

# Debezium 호환 Avro 포맷
sink:
  type: kafka
  properties.bootstrap.servers: localhost:9092
  value.format: debezium-avro
  schema-registry.url: http://localhost:8081
  schema-registry.subject-name-strategy: TopicRecordNameStrategy
  avro.codec: snappy
```

---

## 4. 구현 가이드

### 4.1 Phase 1: 기반 구조

#### 4.1.1 의존성 추가 (pom.xml)

```xml
<!-- Avro -->
<dependency>
    <groupId>org.apache.avro</groupId>
    <artifactId>avro</artifactId>
    <version>1.11.3</version>
</dependency>

<!-- Confluent Schema Registry -->
<dependency>
    <groupId>io.confluent</groupId>
    <artifactId>kafka-schema-registry-client</artifactId>
    <version>7.5.0</version>
</dependency>

<dependency>
    <groupId>io.confluent</groupId>
    <artifactId>kafka-avro-serializer</artifactId>
    <version>7.5.0</version>
</dependency>
```

Maven Repository 추가:
```xml
<repositories>
    <repository>
        <id>confluent</id>
        <url>https://packages.confluent.io/maven/</url>
    </repository>
</repositories>
```

#### 4.1.2 파일 생성 순서

1. `ValueSerializationType.java` - 포맷 enum 확장
2. `AvroSchemaConverter.java` - CDC → Avro 스키마 변환
3. `TableAvroSchemaInfo.java` - 테이블별 Avro 스키마 정보
4. `AvroSerializationSchema.java` - 기본 Avro 직렬화
5. `DebeziumAvroSerializationSchema.java` - Debezium 호환 Avro 직렬화
6. `KafkaDataSinkOptions.java` 확장 - Schema Registry 옵션 추가
7. `KafkaDataSinkFactory.java` 수정 - Avro 포맷 생성 로직 추가

### 4.2 Phase 2: 핵심 기능

#### 4.2.1 스키마 변환 로직
`DebeziumJsonSerializationSchema.convertCDCDataTypeToDebeziumDataType()` (라인 250-331) 참조하여 Avro 버전 구현

#### 4.2.2 스키마 진화 처리

```java
/**
 * 스키마 변경 시 호환성 검증 및 새 버전 등록
 */
public class SchemaEvolutionHandler {

    public void handleSchemaChange(
            TableId tableId,
            Schema oldSchema,
            Schema newSchema,
            SchemaRegistryClient client) {

        org.apache.avro.Schema newAvroSchema =
            AvroSchemaConverter.convertToAvroSchema(tableId, newSchema);

        String subject = getSubject(tableId);

        // 호환성 검사
        List<String> incompatibilities =
            client.testCompatibility(subject, newAvroSchema);

        if (!incompatibilities.isEmpty()) {
            throw new SchemaCompatibilityException(
                "Schema evolution not compatible: " + incompatibilities
            );
        }

        // 새 버전 등록
        client.register(subject, newAvroSchema);
    }
}
```

### 4.3 Phase 3: 테스트

#### 4.3.1 단위 테스트
- `AvroSchemaConverterTest` - CDC → Avro 스키마 변환 테스트
- `AvroSerializationSchemaTest` - 직렬화/역직렬화 테스트
- `SchemaEvolutionTest` - 스키마 진화 시나리오 테스트

#### 4.3.2 통합 테스트
```java
/**
 * Schema Registry 통합 테스트
 *
 * Testcontainers 활용
 */
public class KafkaSchemaRegistryIntegrationTest {

    @Container
    private static final KafkaContainer kafka =
        new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.5.0"));

    @Container
    private static final GenericContainer<?> schemaRegistry =
        new GenericContainer<>(DockerImageName.parse("confluentinc/cp-schema-registry:7.5.0"))
            .withExposedPorts(8081)
            .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
            .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS",
                kafka.getBootstrapServers());

    @Test
    void testAvroSerialization() {
        // 테스트 구현
    }

    @Test
    void testSchemaEvolution() {
        // 스키마 진화 테스트
    }
}
```

---

## 5. 타입 매핑 참조표

### 5.1 CDC DataType → Avro Type 매핑

| CDC DataType | Avro Type | Avro Logical Type | 비고 |
|--------------|-----------|-------------------|------|
| BOOLEAN | boolean | - | |
| TINYINT | int | - | |
| SMALLINT | int | - | |
| INTEGER | int | - | |
| BIGINT | long | - | |
| FLOAT | float | - | |
| DOUBLE | double | - | |
| CHAR | string | - | |
| VARCHAR | string | - | |
| BINARY | bytes | - | |
| VARBINARY | bytes | - | |
| DECIMAL | bytes | decimal(precision, scale) | |
| DATE | int | date | epoch day |
| TIME_WITHOUT_TIME_ZONE | long | time-micros | |
| TIMESTAMP_WITHOUT_TIME_ZONE | long | timestamp-micros | |
| TIMESTAMP_WITH_TIME_ZONE | long | timestamp-micros | |
| TIMESTAMP_WITH_LOCAL_TIME_ZONE | long | timestamp-micros | |

### 5.2 기존 Debezium 타입 매핑 참조
현재 코드(`DebeziumJsonSerializationSchema.java:250-331`)의 매핑 참조:

```java
// 현재 JSON 직렬화에서의 타입 매핑 (참조용)
case TINYINT:
case SMALLINT:
    field = SchemaBuilder.int16();
    break;
case INTEGER:
    field = SchemaBuilder.int32();
    break;
case BIGINT:
    field = SchemaBuilder.int64();
    break;
case DECIMAL:
    field = Decimal.builder(decimalScale)
        .parameter("connect.decimal.precision", String.valueOf(decimalPrecision));
    break;
case DATE:
    field = SchemaBuilder.int32().name(Date.SCHEMA_NAME).version(1);
    break;
case TIME_WITHOUT_TIME_ZONE:
    field = SchemaBuilder.int64().name(MicroTime.SCHEMA_NAME).version(1);
    break;
// ...
```

---

## 6. 고려사항 및 제약사항

### 6.1 스키마 호환성

| 호환성 모드 | 허용되는 변경 | 제한사항 |
|------------|--------------|----------|
| BACKWARD | 필드 삭제, 기본값 있는 필드 추가 | 소비자가 먼저 업그레이드 필요 |
| FORWARD | 필드 추가, 기본값 있는 필드 삭제 | 생산자가 먼저 업그레이드 필요 |
| FULL | BACKWARD + FORWARD | 가장 제한적 |
| NONE | 모든 변경 허용 | 호환성 보장 안됨 |

### 6.2 CDC 스키마 변경 지원 매핑

현재 Kafka Connector의 `KafkaMetaDataApplier`는 모든 스키마 변경 이벤트를 지원합니다:
- `ADD_COLUMN` → Avro에서 nullable 필드로 추가 (BACKWARD 호환)
- `DROP_COLUMN` → FORWARD 호환 시에만 가능
- `RENAME_COLUMN` → 새 필드 추가 + 이전 필드 deprecate
- `ALTER_COLUMN_TYPE` → 타입 호환성에 따라 처리

### 6.3 성능 고려사항

1. **Schema Registry 캐싱**: `CachedSchemaRegistryClient` 사용으로 네트워크 호출 최소화
2. **스키마 ID 재사용**: 동일 스키마는 같은 ID 재사용
3. **직렬화 성능**: Avro는 JSON 대비 직렬화/역직렬화 속도 향상

### 6.4 제약사항

1. **Confluent Schema Registry 의존성**: 초기 구현은 Confluent Schema Registry만 지원
2. **라이선스 고려**: Confluent 라이브러리는 Confluent Community License
3. **Avro 스키마 제약**: 복잡한 중첩 타입(Map<K,V>, Array 등)은 추가 변환 로직 필요

---

## 7. 참고자료

### 7.1 현재 코드 위치

| 파일 | 설명 |
|------|------|
| `sink/KafkaDataSinkFactory.java:54-112` | 진입점, 직렬화 스키마 생성 |
| `sink/KafkaDataSinkOptions.java` | 설정 옵션 정의 |
| `json/debezium/DebeziumJsonSerializationSchema.java:148-226` | JSON 직렬화 로직 |
| `json/debezium/DebeziumJsonSerializationSchema.java:234-331` | CDC→Debezium 스키마 변환 |
| `json/TableSchemaInfo.java` | 테이블별 스키마 정보 관리 |

### 7.2 외부 문서
- [Confluent Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html)
- [Apache Avro Specification](https://avro.apache.org/docs/current/spec.html)
- [Debezium Avro Serialization](https://debezium.io/documentation/reference/stable/configuration/avro.html)

---

## 8. 구현 체크리스트

- [ ] `pom.xml`에 Avro 및 Schema Registry 의존성 추가
- [ ] `ValueSerializationType` enum 생성 (AVRO, DEBEZIUM_AVRO 추가)
- [ ] `AvroSchemaConverter` 구현 (CDC → Avro 스키마 변환)
- [ ] `TableAvroSchemaInfo` 구현 (테이블별 Avro 스키마 정보)
- [ ] `AvroSerializationSchema` 구현 (기본 Avro 직렬화)
- [ ] `DebeziumAvroSerializationSchema` 구현 (Debezium 호환 Avro)
- [ ] `KafkaDataSinkOptions`에 Schema Registry 옵션 추가
- [ ] `KafkaDataSinkFactory` 수정 (Avro 포맷 생성 로직)
- [ ] 단위 테스트 작성
- [ ] 통합 테스트 작성 (Testcontainers 활용)
- [ ] 문서 작성 (사용자 가이드)
