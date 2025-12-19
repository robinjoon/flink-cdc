# Debezium Avro Format 설계 문서

## 1. 개요

### 1.1 배경
현재 Avro 직렬화 구현은 단순히 레코드의 현재 상태(after)만 직렬화합니다. 하지만 CDC 파이프라인에서는 변경 이전 상태(before), 변경 이후 상태(after), 작업 유형(op) 등의 메타데이터가 필요한 경우가 많습니다.

### 1.2 목적
Debezium JSON 포맷과 동일한 envelope 구조를 가지면서 Avro 직렬화를 사용하는 새로운 포맷 `debezium-avro`를 구현합니다.

### 1.3 요구사항
- Debezium JSON과 동일한 필드 구조 (before, after, op, source)
- Schema Registry 연동
- 기존 Avro 직렬화 코드 재사용
- 기존 Debezium JSON 직렬화 로직 재사용

---

## 2. 현재 구조 분석

### 2.1 Debezium JSON 메시지 구조
```json
{
  "before": { "id": 1, "name": "old_value" },
  "after": { "id": 1, "name": "new_value" },
  "op": "u",
  "source": {
    "db": "mydb",
    "table": "users"
  }
}
```

### 2.2 현재 Avro 메시지 구조 (단순 레코드)
```json
{
  "id": 1,
  "name": "new_value"
}
```

### 2.3 목표: Debezium Avro 메시지 구조
```json
{
  "before": { "id": 1, "name": "old_value" },
  "after": { "id": 1, "name": "new_value" },
  "op": "u",
  "source": {
    "db": "mydb",
    "table": "users"
  }
}
```

---

## 3. Avro 스키마 설계

### 3.1 Envelope 스키마 구조
```avsc
{
  "type": "record",
  "name": "Envelope",
  "namespace": "{schema}.{table}",
  "fields": [
    {
      "name": "before",
      "type": ["null", "{RecordSchema}"],
      "default": null
    },
    {
      "name": "after",
      "type": ["null", "{RecordSchema}"],
      "default": null
    },
    {
      "name": "op",
      "type": "string"
    },
    {
      "name": "source",
      "type": {
        "type": "record",
        "name": "Source",
        "fields": [
          { "name": "db", "type": ["null", "string"], "default": null },
          { "name": "table", "type": ["null", "string"], "default": null }
        ]
      }
    }
  ]
}
```

### 3.2 전체 스키마 예시
```avsc
{
  "type": "record",
  "name": "Envelope",
  "namespace": "s_commerce.t_dictionary",
  "fields": [
    {
      "name": "before",
      "type": [
        "null",
        {
          "type": "record",
          "name": "Value",
          "fields": [
            { "name": "id", "type": "long" },
            { "name": "name", "type": ["null", "string"], "default": null },
            { "name": "value", "type": ["null", "string"], "default": null }
          ]
        }
      ],
      "default": null
    },
    {
      "name": "after",
      "type": ["null", "Value"],
      "default": null
    },
    {
      "name": "op",
      "type": "string"
    },
    {
      "name": "source",
      "type": {
        "type": "record",
        "name": "Source",
        "fields": [
          { "name": "db", "type": ["null", "string"], "default": null },
          { "name": "table", "type": ["null", "string"], "default": null }
        ]
      }
    }
  ]
}
```

---

## 4. 구현 설계

### 4.1 새로운 클래스 구조
```
src/main/java/org/apache/flink/cdc/connectors/kafka/
├── avro/
│   ├── AvroSerializationSchema.java          (기존 - 단순 레코드용)
│   ├── DebeziumAvroSerializationSchema.java  (신규 - Envelope 구조)
│   ├── DebeziumAvroEnvelopeSchema.java       (신규 - Envelope 스키마 생성)
│   ├── CdcRecordAvroConverter.java           (기존 - 재사용)
│   ├── SchemaTypeConverter.java              (기존 - 재사용)
│   └── TopicResolver.java                    (기존 - 재사용)
├── sink/
│   ├── ValueFormat.java                      (수정 - DEBEZIUM_AVRO 추가)
│   └── KafkaDataSinkFactory.java             (수정 - 포맷 선택 로직)
```

### 4.2 ValueFormat enum 확장
```java
public enum ValueFormat {
    DEBEZIUM_JSON("debezium-json"),
    CANAL_JSON("canal-json"),
    AVRO("avro"),
    DEBEZIUM_AVRO("debezium-avro");  // 신규 추가

    // ...
}
```

### 4.3 DebeziumAvroSerializationSchema 핵심 구현
```java
public class DebeziumAvroSerializationSchema implements SerializationSchema<Event> {

    private static final String OP_INSERT = "c";
    private static final String OP_UPDATE = "u";
    private static final String OP_DELETE = "d";

    private final SchemaRegistryClient registryClient;
    private final SchemaCompatibilityValidator validator;
    private final Function<TableId, String> topicResolver;

    // 테이블별 캐시: envelope 스키마, converter
    private final Map<TableId, CachedEnvelopeSchema> schemaCache = new HashMap<>();

    @Override
    public byte[] serialize(Event event) {
        if (event instanceof CreateTableEvent) {
            handleCreateTable((CreateTableEvent) event);
            return null;
        } else if (event instanceof SchemaChangeEvent) {
            handleSchemaChange((SchemaChangeEvent) event);
            return null;
        } else if (event instanceof DataChangeEvent) {
            return serializeDataChange((DataChangeEvent) event);
        }
        return null;
    }

    private byte[] serializeDataChange(DataChangeEvent event) {
        CachedEnvelopeSchema cached = schemaCache.get(event.tableId());

        GenericRecord envelope = new GenericData.Record(cached.envelopeSchema);

        // before 필드 설정
        if (event.before() != null) {
            envelope.put("before", cached.converter.convert(event.before()));
        } else {
            envelope.put("before", null);
        }

        // after 필드 설정
        if (event.after() != null) {
            envelope.put("after", cached.converter.convert(event.after()));
        } else {
            envelope.put("after", null);
        }

        // op 필드 설정
        envelope.put("op", getOpString(event.op()));

        // source 필드 설정
        GenericRecord source = new GenericData.Record(cached.sourceSchema);
        source.put("db", event.tableId().getSchemaName());
        source.put("table", event.tableId().getTableName());
        envelope.put("source", source);

        return encodeWithSchemaId(envelope, cached.schemaId);
    }

    private String getOpString(OperationType op) {
        switch (op) {
            case INSERT: return OP_INSERT;
            case UPDATE:
            case REPLACE: return OP_UPDATE;
            case DELETE: return OP_DELETE;
            default: throw new IllegalArgumentException("Unknown op: " + op);
        }
    }
}
```

### 4.4 DebeziumAvroEnvelopeSchema - Envelope 스키마 생성
```java
public class DebeziumAvroEnvelopeSchema {

    /**
     * CDC 스키마로부터 Debezium Envelope Avro 스키마 생성
     */
    public static Schema createEnvelopeSchema(
            org.apache.flink.cdc.common.schema.Schema cdcSchema,
            TableId tableId) {

        // 1. 레코드 스키마 생성 (기존 SchemaTypeConverter 재사용)
        Schema valueSchema = SchemaTypeConverter.toAvroSchema(cdcSchema, tableId);

        // 2. Source 스키마 생성
        Schema sourceSchema = createSourceSchema();

        // 3. Envelope 스키마 생성
        String namespace = tableId.getSchemaName() + "." + tableId.getTableName();

        List<Schema.Field> envelopeFields = Arrays.asList(
            new Schema.Field("before",
                Schema.createUnion(Schema.create(Schema.Type.NULL), valueSchema),
                null, Schema.Field.NULL_DEFAULT_VALUE),
            new Schema.Field("after",
                Schema.createUnion(Schema.create(Schema.Type.NULL), valueSchema),
                null, Schema.Field.NULL_DEFAULT_VALUE),
            new Schema.Field("op", Schema.create(Schema.Type.STRING)),
            new Schema.Field("source", sourceSchema)
        );

        return Schema.createRecord("Envelope", null, namespace, false, envelopeFields);
    }

    private static Schema createSourceSchema() {
        List<Schema.Field> sourceFields = Arrays.asList(
            new Schema.Field("db",
                Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.STRING)),
                null, Schema.Field.NULL_DEFAULT_VALUE),
            new Schema.Field("table",
                Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.STRING)),
                null, Schema.Field.NULL_DEFAULT_VALUE)
        );
        return Schema.createRecord("Source", null, null, false, sourceFields);
    }
}
```

---

## 5. 설정 옵션

### 5.1 YAML 설정 예시
```yaml
sink:
  type: kafka
  properties.bootstrap.servers: localhost:9092

  # Debezium Avro 포맷 사용
  value.format: debezium-avro

  # Schema Registry 설정
  schema-registry.url: http://localhost:8081

  # Avro 옵션
  avro.subject-name-strategy: topic-name
  avro.schema-compatibility-mode: backward
  avro.auto-register-schema: true

  # 토픽 매핑
  sink.tableId-to-topic.mapping: >-
    s_commerce.t_dictionary:cdc.dictionary.v1
```

### 5.2 포맷별 비교
| 옵션 | debezium-json | avro | debezium-avro |
|------|---------------|------|---------------|
| Schema Registry | 불필요 | 필수 | 필수 |
| before/after 포함 | O | X | O |
| op 필드 | O | X | O |
| source 필드 | O | X | O |
| 메시지 크기 | 큼 (JSON) | 작음 (Binary) | 작음 (Binary) |
| 스키마 진화 | 제한적 | 지원 | 지원 |

---

## 6. 구현 단계

### Phase 1: 스키마 생성
1. `DebeziumAvroEnvelopeSchema` 클래스 구현
2. Envelope 스키마 생성 로직 구현
3. 단위 테스트 작성

### Phase 2: 직렬화 구현
1. `DebeziumAvroSerializationSchema` 클래스 구현
2. before/after 변환 로직 구현
3. Source 필드 생성 로직 구현
4. 단위 테스트 작성

### Phase 3: 통합
1. `ValueFormat` enum에 `DEBEZIUM_AVRO` 추가
2. `KafkaDataSinkFactory`에 포맷 선택 로직 추가
3. 통합 테스트 작성

---

## 7. 코드 재사용 전략

### 7.1 기존 코드 활용
| 기능 | 재사용 클래스 | 용도 |
|------|--------------|------|
| CDC → Avro 타입 변환 | `SchemaTypeConverter` | before/after 레코드 스키마 생성 |
| RecordData → GenericRecord | `CdcRecordAvroConverter` | before/after 데이터 변환 |
| Schema Registry 연동 | `SchemaRegistryClient` | 스키마 등록/조회 |
| 호환성 검증 | `SchemaCompatibilityValidator` | 스키마 검증 |
| 토픽 결정 | `TopicResolver` | Subject 이름 결정 |

### 7.2 Debezium JSON 참고 사항
| 항목 | 참고 클래스 | 적용 방식 |
|------|-----------|----------|
| Envelope 구조 | `DebeziumJsonStruct` | 필드 이름, 위치 참고 |
| op 값 | `DebeziumJsonSerializationSchema` | c/u/d 문자열 동일 사용 |
| Source 필드 | `DebeziumJsonSerializationSchema` | db, table 필드 구조 동일 |

---

## 8. 테스트 계획

### 8.1 단위 테스트
```java
@Test
void testEnvelopeSchemaGeneration() {
    // Given: CDC 스키마
    Schema cdcSchema = Schema.newBuilder()
        .column("id", DataTypes.BIGINT())
        .column("name", DataTypes.STRING())
        .build();

    // When: Envelope 스키마 생성
    org.apache.avro.Schema envelope =
        DebeziumAvroEnvelopeSchema.createEnvelopeSchema(cdcSchema, tableId);

    // Then: before, after, op, source 필드 존재
    assertNotNull(envelope.getField("before"));
    assertNotNull(envelope.getField("after"));
    assertNotNull(envelope.getField("op"));
    assertNotNull(envelope.getField("source"));
}

@Test
void testUpdateEventSerialization() {
    // Given: UPDATE 이벤트 (before, after 모두 있음)
    DataChangeEvent event = DataChangeEvent.updateEvent(
        tableId,
        beforeRecord,   // id=1, name="old"
        afterRecord     // id=1, name="new"
    );

    // When: 직렬화
    byte[] result = serializer.serialize(event);

    // Then: Avro 디코딩 후 before, after, op 확인
    GenericRecord decoded = decode(result);
    assertEquals("old", ((GenericRecord) decoded.get("before")).get("name"));
    assertEquals("new", ((GenericRecord) decoded.get("after")).get("name"));
    assertEquals("u", decoded.get("op"));
}
```

### 8.2 통합 테스트
- PostgreSQL CDC → Kafka (debezium-avro) 파이프라인 테스트
- INSERT/UPDATE/DELETE 각 이벤트 타입별 메시지 검증
- Schema Registry 스키마 등록 확인
- Kafka Consumer로 메시지 디코딩 검증

---

## 9. 향후 확장 고려사항

### 9.1 추가 메타데이터 필드
Debezium 표준 source 필드에는 더 많은 메타데이터가 있습니다:
```json
{
  "source": {
    "version": "1.9.0",
    "connector": "postgresql",
    "name": "my-connector",
    "ts_ms": 1234567890,
    "db": "mydb",
    "schema": "public",
    "table": "users",
    "txId": 12345,
    "lsn": 67890
  }
}
```

향후 요구사항에 따라 확장 가능한 구조로 설계합니다.

### 9.2 ts_ms (타임스탬프) 필드
변경 시점 타임스탬프 추가를 고려할 수 있습니다:
```avsc
{
  "name": "ts_ms",
  "type": ["null", "long"],
  "default": null
}
```

---

## 10. 참고 자료

- [Debezium Documentation - Event Structure](https://debezium.io/documentation/reference/stable/connectors/postgresql.html#postgresql-events)
- [Confluent Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html)
- [Apache Avro Specification](https://avro.apache.org/docs/current/spec.html)
- 기존 구현: `DebeziumJsonSerializationSchema.java`
- 기존 구현: `AvroSerializationSchema.java`
