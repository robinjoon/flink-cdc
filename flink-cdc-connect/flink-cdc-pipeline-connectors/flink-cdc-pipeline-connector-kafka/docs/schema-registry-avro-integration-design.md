# Flink CDC Kafka Connector - Schema Registry & Avro Integration 설계 문서

## 1. 개요

### 1.1 목적
본 문서는 Flink CDC Kafka 커넥터에 Confluent Schema Registry와 Avro 직렬화를 통합하여 스키마 관리를 강화하는 설계를 기술합니다.

### 1.2 핵심 요구사항
- Schema Registry에 등록된 Avro 스키마를 기준으로 데이터 직렬화
- 소스 데이터가 Schema Registry의 스키마와 호환되지 않을 경우 **파이프라인 즉시 종료**
- 스키마 진화(Schema Evolution) 지원 (Forward/Backward Compatibility)

### 1.3 배경
현재 Kafka 커넥터는 JSON 기반 직렬화(Debezium JSON, Canal JSON)만 지원하며, 외부 스키마 레지스트리 통합이 없습니다. 스키마는 메모리에서 관리되고 Kafka 자체는 스키마를 유지하지 않습니다.

---

## 2. 현재 아키텍처 분석

### 2.1 현재 데이터 흐름
```
CDC Event (Source)
    ↓
KafkaDataSinkFactory.createDataSink()
    ↓
KafkaDataSink
    ├── keySerialization: JSON or CSV
    └── valueSerialization: Debezium JSON or Canal JSON
        ↓
PipelineKafkaRecordSerializationSchema.serialize()
    ├── Key → byte[]
    └── Value → byte[]
        ↓
KafkaSink → Kafka Topic
```

### 2.2 현재 스키마 관리 방식
| 항목 | 현재 상태 |
|------|----------|
| 스키마 저장소 | In-memory (`TableSchemaInfo`) |
| 스키마 변경 처리 | `SchemaChangeEvent`로 동적 업데이트 |
| 직렬화 포맷 | JSON only (Debezium/Canal) |
| 외부 레지스트리 | 없음 |
| 스키마 검증 | 없음 (런타임 에러만 발생) |

### 2.3 주요 관련 클래스
- `KafkaDataSinkFactory.java` - 싱크 생성 팩토리
- `KafkaDataSinkOptions.java` - 설정 옵션 정의
- `ChangeLogJsonFormatFactory.java` - 직렬화 포맷 선택
- `DebeziumJsonSerializationSchema.java` - Debezium JSON 직렬화
- `TableSchemaInfo.java` - 테이블별 스키마 메타데이터

---

## 3. 제안 아키텍처

### 3.1 새로운 데이터 흐름
```
CDC Event (Source)
    ↓
KafkaDataSinkFactory.createDataSink()
    ↓
KafkaDataSink
    ├── keySerialization: JSON / CSV / Avro (NEW)
    └── valueSerialization: Debezium JSON / Canal JSON / Avro (NEW)
        ↓
┌─────────────────────────────────────────────────┐
│        Schema Registry Integration (NEW)         │
│  ┌─────────────────────────────────────────┐   │
│  │   SchemaRegistryClient                   │   │
│  │   - getLatestSchemaMetadata()           │   │
│  │   - register() (optional)               │   │
│  └─────────────────────────────────────────┘   │
│                      ↓                          │
│  ┌─────────────────────────────────────────┐   │
│  │   SchemaCompatibilityValidator (NEW)     │   │
│  │   - validateSourceSchema()              │   │
│  │   - checkFieldCompatibility()           │   │
│  │   - ON FAILURE → throw FatalException   │   │
│  └─────────────────────────────────────────┘   │
└─────────────────────────────────────────────────┘
    ↓
AvroSerializationSchema.serialize()
    ├── Convert CDC Event → GenericRecord
    ├── Validate against Registry Schema
    └── Serialize with Schema ID prefix
        ↓
KafkaSink → Kafka Topic
```

### 3.2 스키마 호환성 검증 전략

#### 3.2.1 검증 시점
| 시점 | 검증 내용 | 실패 시 동작 |
|------|----------|-------------|
| **파이프라인 시작** | Registry 연결, 스키마 존재 여부 | 파이프라인 시작 실패 |
| **CreateTableEvent 수신** | 소스 스키마와 Registry 스키마 호환성 | 파이프라인 종료 |
| **SchemaChangeEvent 수신** | 변경된 스키마와 Registry 스키마 호환성 | 파이프라인 종료 |
| **DataChangeEvent 직렬화** | 실제 데이터 값이 스키마에 부합하는지 | 파이프라인 종료 |

#### 3.2.2 호환성 검증 규칙
```java
public enum SchemaCompatibilityMode {
    STRICT,      // 소스 스키마와 Registry 스키마가 정확히 일치해야 함
    FORWARD,     // 소스가 Registry보다 필드가 적어도 됨 (새 필드는 default 필요)
    BACKWARD,    // 소스가 Registry보다 필드가 많아도 됨 (추가 필드 무시)
    FULL,        // Forward + Backward
    NONE         // 검증 없음 (권장하지 않음)
}
```

#### 3.2.3 필드 레벨 호환성 검사
```
Registry 스키마                    소스 스키마
┌─────────────────────┐          ┌─────────────────────┐
│ id: INT (required)  │  ←────→  │ id: INT             │ ✓ OK
│ name: STRING        │  ←────→  │ name: STRING        │ ✓ OK
│ age: INT (optional) │  ←────→  │ (missing)           │ ✓ OK (has default)
│ email: STRING       │  ←────→  │ email: BIGINT       │ ✗ FAIL (type mismatch)
└─────────────────────┘          └─────────────────────┘
```

### 3.3 파이프라인 종료 메커니즘

#### 3.3.1 예외 계층 구조
```java
// 새로운 예외 클래스들
public class SchemaValidationException extends RuntimeException {
    private final TableId tableId;
    private final String registrySubject;
    private final List<String> validationErrors;
}

public class SchemaIncompatibleException extends SchemaValidationException {
    private final Schema sourceSchema;
    private final Schema registrySchema;
    private final IncompatibilityType incompatibilityType;
}

public enum IncompatibilityType {
    MISSING_REQUIRED_FIELD,
    TYPE_MISMATCH,
    PRECISION_LOSS,
    SCHEMA_NOT_FOUND
}
```

#### 3.3.2 Fail-Fast 동작
```java
// AvroSerializationSchema.java
@Override
public byte[] serialize(Event event) {
    if (event instanceof CreateTableEvent) {
        validateSchemaCompatibility((CreateTableEvent) event);
    } else if (event instanceof DataChangeEvent) {
        return serializeDataChange((DataChangeEvent) event);
    }
    return null;
}

private void validateSchemaCompatibility(CreateTableEvent event) {
    Schema registrySchema = schemaRegistryClient.getLatestSchema(getSubject(event));
    Schema sourceSchema = convertToAvroSchema(event.getSchema());

    List<String> errors = schemaValidator.validate(sourceSchema, registrySchema);
    if (!errors.isEmpty()) {
        // 파이프라인을 즉시 종료시키는 예외 발생
        throw new SchemaIncompatibleException(
            event.tableId(),
            getSubject(event),
            sourceSchema,
            registrySchema,
            errors
        );
    }
}
```

---

## 4. 상세 설계

### 4.1 새로운 클래스 구조

```
src/main/java/org/apache/flink/cdc/connectors/kafka/
├── sink/
│   ├── KafkaDataSinkOptions.java        (수정: Avro 옵션 추가)
│   └── KafkaDataSinkFactory.java        (수정: Avro 직렬화 생성)
├── avro/                                 (신규 패키지)
│   ├── AvroSerializationSchema.java      (Avro 직렬화 메인)
│   ├── AvroKeySerializationSchema.java   (Avro 키 직렬화)
│   ├── CdcRecordAvroConverter.java       (CDC→Avro 변환)
│   └── SchemaTypeConverter.java          (CDC Type→Avro Type)
├── registry/                             (신규 패키지)
│   ├── SchemaRegistryClient.java         (Registry 클라이언트 래퍼)
│   ├── SchemaRegistryConfig.java         (Registry 설정)
│   ├── SchemaCompatibilityValidator.java (호환성 검증)
│   ├── SubjectNameStrategy.java          (Subject 네이밍)
│   └── exception/
│       ├── SchemaValidationException.java
│       └── SchemaIncompatibleException.java
└── json/                                 (기존 유지)
```

### 4.2 설정 옵션

#### 4.2.1 새로운 Configuration Options
```java
// KafkaDataSinkOptions.java에 추가

// 값 직렬화 포맷 (기존 확장)
public static final ConfigOption<String> VALUE_FORMAT =
    ConfigOptions.key("value.format")
        .stringType()
        .defaultValue("debezium-json")
        .withDescription("Value serialization format: debezium-json, canal-json, avro");

// Schema Registry URL
public static final ConfigOption<String> SCHEMA_REGISTRY_URL =
    ConfigOptions.key("schema-registry.url")
        .stringType()
        .noDefaultValue()
        .withDescription("Confluent Schema Registry URL");

// Schema Registry 인증
public static final ConfigOption<String> SCHEMA_REGISTRY_AUTH =
    ConfigOptions.key("schema-registry.auth")
        .stringType()
        .noDefaultValue()
        .withDescription("Schema Registry authentication (user:password)");

// Subject 네이밍 전략
public static final ConfigOption<String> SUBJECT_NAME_STRATEGY =
    ConfigOptions.key("avro.subject-name-strategy")
        .stringType()
        .defaultValue("topic-name")
        .withDescription("Subject naming: topic-name, record-name, topic-record-name");

// 스키마 호환성 모드
public static final ConfigOption<String> SCHEMA_COMPATIBILITY_MODE =
    ConfigOptions.key("avro.schema-compatibility-mode")
        .stringType()
        .defaultValue("strict")
        .withDescription("Compatibility mode: strict, forward, backward, full");

// 스키마 검증 실패 시 동작
public static final ConfigOption<String> ON_SCHEMA_INCOMPATIBLE =
    ConfigOptions.key("avro.on-schema-incompatible")
        .stringType()
        .defaultValue("fail")
        .withDescription("Action on incompatibility: fail (terminate pipeline)");

// 스키마 자동 등록 (권장하지 않음)
public static final ConfigOption<Boolean> AUTO_REGISTER_SCHEMA =
    ConfigOptions.key("avro.auto-register-schema")
        .booleanType()
        .defaultValue(false)
        .withDescription("Auto-register schemas to registry (not recommended)");
```

#### 4.2.2 YAML 설정 예시
```yaml
sink:
  type: kafka
  name: Kafka Sink with Schema Registry
  properties:
    bootstrap.servers: localhost:9092
  value.format: avro

  # Schema Registry 설정
  schema-registry.url: http://localhost:8081
  schema-registry.auth: username:password  # optional

  # Avro 설정
  avro.subject-name-strategy: topic-name
  avro.schema-compatibility-mode: strict
  avro.on-schema-incompatible: fail
  avro.auto-register-schema: false
```

### 4.3 CDC 타입 → Avro 타입 매핑

```java
// SchemaTypeConverter.java
public class SchemaTypeConverter {

    public static Schema toAvroSchema(DataType cdcType) {
        switch (cdcType.getTypeRoot()) {
            // Primitive Types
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

            // Logical Types
            case DECIMAL:
                DecimalType decimal = (DecimalType) cdcType;
                return LogicalTypes.decimal(decimal.getPrecision(), decimal.getScale())
                    .addToSchema(Schema.create(Schema.Type.BYTES));
            case DATE:
                return LogicalTypes.date()
                    .addToSchema(Schema.create(Schema.Type.INT));
            case TIME_WITHOUT_TIME_ZONE:
                return LogicalTypes.timeMicros()
                    .addToSchema(Schema.create(Schema.Type.LONG));
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return LogicalTypes.timestampMicros()
                    .addToSchema(Schema.create(Schema.Type.LONG));

            // Complex Types
            case ARRAY:
                ArrayType arrayType = (ArrayType) cdcType;
                return Schema.createArray(toAvroSchema(arrayType.getElementType()));
            case MAP:
                MapType mapType = (MapType) cdcType;
                return Schema.createMap(toAvroSchema(mapType.getValueType()));
            case ROW:
                return convertRowType((RowType) cdcType);

            default:
                throw new UnsupportedTypeException("Unsupported CDC type: " + cdcType);
        }
    }
}
```

### 4.4 스키마 호환성 검증 로직

```java
// SchemaCompatibilityValidator.java
public class SchemaCompatibilityValidator {

    private final SchemaCompatibilityMode mode;

    public List<ValidationError> validate(
            Schema sourceSchema,
            Schema registrySchema,
            TableId tableId) {

        List<ValidationError> errors = new ArrayList<>();

        // 1. 필수 필드 존재 여부 검사
        for (Schema.Field registryField : registrySchema.getFields()) {
            Schema.Field sourceField = sourceSchema.getField(registryField.name());

            if (sourceField == null) {
                if (!hasDefaultValue(registryField) && mode == SchemaCompatibilityMode.STRICT) {
                    errors.add(new ValidationError(
                        ValidationErrorType.MISSING_REQUIRED_FIELD,
                        String.format("Field '%s' is required in registry schema but missing in source",
                            registryField.name())
                    ));
                }
                continue;
            }

            // 2. 타입 호환성 검사
            if (!isTypeCompatible(sourceField.schema(), registryField.schema())) {
                errors.add(new ValidationError(
                    ValidationErrorType.TYPE_MISMATCH,
                    String.format("Field '%s' type mismatch: source=%s, registry=%s",
                        registryField.name(),
                        sourceField.schema().getType(),
                        registryField.schema().getType())
                ));
            }

            // 3. Precision 검사 (Decimal 등)
            if (!isPrecisionCompatible(sourceField.schema(), registryField.schema())) {
                errors.add(new ValidationError(
                    ValidationErrorType.PRECISION_LOSS,
                    String.format("Field '%s' may lose precision: source=%s, registry=%s",
                        registryField.name(),
                        getPrecisionInfo(sourceField.schema()),
                        getPrecisionInfo(registryField.schema()))
                ));
            }
        }

        // 4. STRICT 모드: 소스에만 있는 추가 필드 검사
        if (mode == SchemaCompatibilityMode.STRICT) {
            for (Schema.Field sourceField : sourceSchema.getFields()) {
                if (registrySchema.getField(sourceField.name()) == null) {
                    errors.add(new ValidationError(
                        ValidationErrorType.EXTRA_FIELD_NOT_ALLOWED,
                        String.format("Field '%s' exists in source but not in registry schema",
                            sourceField.name())
                    ));
                }
            }
        }

        return errors;
    }

    private boolean isTypeCompatible(Schema sourceType, Schema registryType) {
        // Nullable 처리
        Schema sourceActual = unwrapNullable(sourceType);
        Schema registryActual = unwrapNullable(registryType);

        if (sourceActual.getType() != registryActual.getType()) {
            // 타입 프로모션 허용 여부 (INT → LONG 등)
            return isPromotionAllowed(sourceActual, registryActual);
        }
        return true;
    }
}
```

### 4.5 Avro 직렬화 구현

```java
// AvroSerializationSchema.java
public class AvroSerializationSchema implements SerializationSchema<Event> {

    private final SchemaRegistryClient registryClient;
    private final SchemaCompatibilityValidator validator;
    private final SubjectNameStrategy subjectStrategy;
    private final Map<TableId, CachedSchema> schemaCache;

    @Override
    public void open(InitializationContext context) {
        // Registry 연결 확인
        if (!registryClient.isConnected()) {
            throw new IllegalStateException(
                "Cannot connect to Schema Registry: " + registryClient.getUrl());
        }
    }

    @Override
    public byte[] serialize(Event event) {
        if (event instanceof CreateTableEvent) {
            handleCreateTable((CreateTableEvent) event);
            return null; // 스키마 이벤트는 Kafka로 전송하지 않음
        } else if (event instanceof SchemaChangeEvent) {
            handleSchemaChange((SchemaChangeEvent) event);
            return null;
        } else if (event instanceof DataChangeEvent) {
            return serializeDataChange((DataChangeEvent) event);
        }
        return null;
    }

    private void handleCreateTable(CreateTableEvent event) {
        TableId tableId = event.tableId();
        String subject = subjectStrategy.getSubject(tableId);

        // Registry에서 스키마 가져오기
        SchemaMetadata metadata;
        try {
            metadata = registryClient.getLatestSchemaMetadata(subject);
        } catch (SchemaNotFoundException e) {
            throw new SchemaIncompatibleException(
                tableId,
                subject,
                IncompatibilityType.SCHEMA_NOT_FOUND,
                "Schema not found in registry for subject: " + subject
            );
        }

        Schema registrySchema = new Schema.Parser().parse(metadata.getSchema());
        Schema sourceSchema = convertToAvroSchema(event.getSchema(), tableId);

        // 호환성 검증 (실패 시 예외 발생 → 파이프라인 종료)
        List<ValidationError> errors = validator.validate(sourceSchema, registrySchema, tableId);
        if (!errors.isEmpty()) {
            throw new SchemaIncompatibleException(
                tableId,
                subject,
                sourceSchema,
                registrySchema,
                errors
            );
        }

        // 캐시 저장
        schemaCache.put(tableId, new CachedSchema(
            registrySchema,
            metadata.getId(),
            event.getSchema()
        ));
    }

    private byte[] serializeDataChange(DataChangeEvent event) {
        TableId tableId = event.tableId();
        CachedSchema cached = schemaCache.get(tableId);

        if (cached == null) {
            throw new IllegalStateException(
                "No schema cached for table: " + tableId +
                ". CreateTableEvent must be received first.");
        }

        try {
            GenericRecord record = convertToGenericRecord(event, cached);
            return encodeWithSchemaId(record, cached.schemaId);
        } catch (AvroTypeException e) {
            // 데이터가 스키마에 맞지 않는 경우 (런타임)
            throw new SchemaIncompatibleException(
                tableId,
                subjectStrategy.getSubject(tableId),
                IncompatibilityType.DATA_TYPE_MISMATCH,
                "Data does not match schema: " + e.getMessage()
            );
        }
    }

    private byte[] encodeWithSchemaId(GenericRecord record, int schemaId) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(0); // Magic byte
        out.write(ByteBuffer.allocate(4).putInt(schemaId).array()); // Schema ID

        DatumWriter<GenericRecord> writer = new GenericDatumWriter<>(record.getSchema());
        Encoder encoder = EncoderFactory.get().binaryEncoder(out, null);
        writer.write(record, encoder);
        encoder.flush();

        return out.toByteArray();
    }
}
```

---

## 5. 에러 처리 및 파이프라인 종료

### 5.1 예외 처리 흐름
```
SchemaIncompatibleException 발생
    ↓
AvroSerializationSchema.serialize() 예외 전파
    ↓
PipelineKafkaRecordSerializationSchema.serialize() 예외 전파
    ↓
KafkaSink 내부 처리
    ↓
Flink Task 실패
    ↓
JobManager가 Job 상태를 FAILED로 변경
    ↓
파이프라인 종료
```

### 5.2 에러 메시지 형식
```
================================================================================
SCHEMA VALIDATION FAILED - PIPELINE TERMINATED
================================================================================
Table: mydb.users
Subject: mydb.users-value
Registry URL: http://localhost:8081

Validation Errors:
  1. [MISSING_REQUIRED_FIELD] Field 'email' is required in registry schema but missing in source
  2. [TYPE_MISMATCH] Field 'age' type mismatch: source=STRING, registry=INT
  3. [PRECISION_LOSS] Field 'balance' may lose precision: source=DECIMAL(20,4), registry=DECIMAL(10,2)

Source Schema:
  {
    "type": "record",
    "name": "users",
    "fields": [
      {"name": "id", "type": "int"},
      {"name": "name", "type": "string"},
      {"name": "age", "type": "string"},
      {"name": "balance", "type": {"type": "bytes", "logicalType": "decimal", "precision": 20, "scale": 4}}
    ]
  }

Registry Schema:
  {
    "type": "record",
    "name": "users",
    "fields": [
      {"name": "id", "type": "int"},
      {"name": "name", "type": "string"},
      {"name": "email", "type": "string"},
      {"name": "age", "type": "int"},
      {"name": "balance", "type": {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}}
    ]
  }

Resolution:
  - Update the source schema to match the registry schema, OR
  - Update the registry schema to accommodate the source data
================================================================================
```

### 5.3 Checkpoint 및 Recovery
스키마 불일치로 인한 파이프라인 종료는 **복구 불가능한 에러**로 취급됩니다:
- Checkpoint에서 복구해도 동일한 에러 발생
- 사용자가 스키마를 수정한 후 파이프라인을 새로 시작해야 함

---

## 6. 의존성 추가

### 6.1 Maven Dependencies
```xml
<!-- pom.xml에 추가 -->
<dependencies>
    <!-- Avro -->
    <dependency>
        <groupId>org.apache.avro</groupId>
        <artifactId>avro</artifactId>
        <version>1.11.3</version>
    </dependency>

    <!-- Confluent Schema Registry Client -->
    <dependency>
        <groupId>io.confluent</groupId>
        <artifactId>kafka-schema-registry-client</artifactId>
        <version>7.5.0</version>
    </dependency>

    <!-- Confluent Avro Serializer -->
    <dependency>
        <groupId>io.confluent</groupId>
        <artifactId>kafka-avro-serializer</artifactId>
        <version>7.5.0</version>
    </dependency>
</dependencies>

<!-- Confluent Repository -->
<repositories>
    <repository>
        <id>confluent</id>
        <url>https://packages.confluent.io/maven/</url>
    </repository>
</repositories>
```

---

## 7. 구현 단계

### Phase 1: 기반 구조 (Core Infrastructure)
1. `registry` 패키지 생성 및 Schema Registry 클라이언트 래퍼 구현
2. `SchemaRegistryConfig` 설정 클래스 구현
3. 새로운 설정 옵션을 `KafkaDataSinkOptions`에 추가
4. 예외 클래스 계층 구조 구현

### Phase 2: 스키마 변환 (Schema Conversion)
1. `avro` 패키지 생성
2. `SchemaTypeConverter` - CDC 타입 → Avro 타입 변환
3. `CdcRecordAvroConverter` - CDC 이벤트 → GenericRecord 변환
4. 단위 테스트 작성

### Phase 3: 직렬화 구현 (Serialization)
1. `AvroSerializationSchema` 구현
2. `AvroKeySerializationSchema` 구현
3. `KafkaDataSinkFactory` 수정 - Avro 포맷 선택 로직 추가
4. 통합 테스트 작성

### Phase 4: 검증 로직 (Validation)
1. `SchemaCompatibilityValidator` 구현
2. 각 검증 시점에 검증 로직 삽입
3. 에러 메시지 포맷팅
4. End-to-end 테스트 작성

### Phase 5: 문서화 및 릴리스
1. 사용자 문서 작성
2. YAML 설정 예제 추가
3. 마이그레이션 가이드 작성

---

## 8. 테스트 계획

### 8.1 단위 테스트
- `SchemaTypeConverterTest` - 모든 CDC 타입 → Avro 변환
- `SchemaCompatibilityValidatorTest` - 각 호환성 모드별 검증 시나리오
- `CdcRecordAvroConverterTest` - 이벤트 변환 정확성

### 8.2 통합 테스트
```java
@Test
void testPipelineFailsOnSchemaIncompatibility() {
    // Given: Registry에 스키마 등록 (name: STRING 필드 필수)
    registerSchema("users-value", USERS_SCHEMA_V1);

    // When: 소스에서 name 필드 없이 데이터 전송
    CreateTableEvent event = new CreateTableEvent(
        TableId.parse("db.users"),
        Schema.newBuilder()
            .column("id", DataTypes.INT())
            // name 필드 누락
            .build()
    );

    // Then: 파이프라인 종료 예외 발생
    assertThrows(SchemaIncompatibleException.class, () -> {
        serializer.serialize(event);
    });
}

@Test
void testSuccessfulSerializationWithCompatibleSchema() {
    // Given: 호환되는 스키마
    registerSchema("users-value", USERS_SCHEMA_V1);

    // When: 호환되는 이벤트 전송
    DataChangeEvent event = createCompatibleInsertEvent();

    // Then: 정상적으로 Avro 바이트 배열 반환
    byte[] result = serializer.serialize(event);
    assertNotNull(result);
    assertTrue(result.length > 5); // Magic byte + Schema ID + data
}
```

---

## 9. 향후 확장 고려사항

### 9.1 스키마 자동 등록 (Optional)
- `avro.auto-register-schema: true` 설정 시 소스 스키마를 Registry에 자동 등록
- 프로덕션 환경에서는 권장하지 않음 (수동 스키마 관리 권장)

### 9.2 스키마 진화 지원
- Registry의 호환성 설정 (BACKWARD, FORWARD, FULL, NONE) 연동
- 스키마 버전 업그레이드 시 마이그레이션 지원

### 9.3 Key에 대한 스키마 레지스트리 지원
- 현재 설계는 Value에 초점
- Key에도 동일한 스키마 레지스트리 통합 가능

### 9.4 다중 Registry 지원
- 테이블별로 다른 Registry 사용 가능하도록 확장

---

## 10. 참고 자료

- [Confluent Schema Registry Documentation](https://docs.confluent.io/platform/current/schema-registry/index.html)
- [Apache Avro Specification](https://avro.apache.org/docs/current/spec.html)
- [Flink CDC Pipeline Connectors](https://github.com/apache/flink-cdc)
- [Kafka Connect Avro Converter](https://docs.confluent.io/platform/current/schema-registry/connect.html)
