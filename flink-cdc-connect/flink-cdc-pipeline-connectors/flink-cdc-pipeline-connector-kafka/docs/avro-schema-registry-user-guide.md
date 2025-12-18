# Kafka Sink with Avro & Schema Registry - User Guide

## Overview

Flink CDC Kafka 커넥터는 Confluent Schema Registry와 통합된 Avro 직렬화를 지원합니다. 이 기능을 사용하면:

- Schema Registry에 등록된 스키마를 기준으로 데이터 직렬화
- 소스 스키마와 Registry 스키마 간 호환성 자동 검증
- 스키마 불일치 시 파이프라인 즉시 종료 (데이터 무결성 보장)

---

## Quick Start

### 1. Prerequisites

- Confluent Schema Registry 실행 중
- 대상 테이블의 Avro 스키마가 Registry에 등록되어 있어야 함

### 2. YAML Configuration

```yaml
source:
  type: mysql
  hostname: localhost
  port: 3306
  username: root
  password: password
  tables: mydb.users

sink:
  type: kafka
  properties:
    bootstrap.servers: localhost:9092

  # Avro 직렬화 사용
  value.format: avro

  # Schema Registry 설정 (필수)
  schema-registry.url: http://localhost:8081

  # 옵션
  avro.schema-compatibility-mode: strict
  avro.auto-register-schema: false
```

---

## Configuration Options

### Schema Registry Options

| Option | Required | Default | Description |
|--------|----------|---------|-------------|
| `schema-registry.url` | Yes (for Avro) | - | Schema Registry URL |
| `schema-registry.auth` | No | - | 인증 정보 (`username:password`) |

### Avro Options

| Option | Required | Default | Description |
|--------|----------|---------|-------------|
| `value.format` | No | `debezium-json` | `avro` 설정 시 Avro 사용 |
| `avro.subject-name-strategy` | No | `topic-name` | Subject 네이밍 전략 |
| `avro.schema-compatibility-mode` | No | `strict` | 스키마 호환성 검증 모드 |
| `avro.auto-register-schema` | No | `false` | 스키마 자동 등록 여부 |

---

## Subject Name Strategy

Registry에서 스키마를 찾을 때 사용하는 Subject 이름 규칙입니다.

| Strategy | Subject Format | Example |
|----------|---------------|---------|
| `topic-name` | `{topic}-value` | `mydb.users-value` |
| `record-name` | `{namespace}.{schema}.{table}-value` | `mydb.public.users-value` |
| `topic-record-name` | `{topic}-{table}-value` | `cdc-topic-mydb.users-value` |

---

## Schema Compatibility Modes

| Mode | Description | Use Case |
|------|-------------|----------|
| `strict` | 소스와 Registry 스키마가 정확히 일치해야 함 | 운영 환경 권장 |
| `forward` | 소스 필드가 적어도 됨 (새 필드는 default 필요) | 스키마 확장 시 |
| `backward` | 소스 필드가 많아도 됨 (추가 필드 무시) | 스키마 축소 시 |
| `full` | Forward + Backward | 유연한 스키마 진화 |
| `none` | 검증 안함 | 테스트 환경만 |

---

## Schema Registration

### Option 1: 수동 등록 (권장)

```bash
# Avro 스키마 파일 생성
cat > users-schema.avsc << 'EOF'
{
  "type": "record",
  "name": "users",
  "namespace": "mydb",
  "fields": [
    {"name": "id", "type": "int"},
    {"name": "name", "type": ["null", "string"], "default": null},
    {"name": "email", "type": ["null", "string"], "default": null},
    {"name": "created_at", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null}
  ]
}
EOF

# Schema Registry에 등록
curl -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"schema": "{\"type\":\"record\",\"name\":\"users\",\"namespace\":\"mydb\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"name\",\"type\":[\"null\",\"string\"],\"default\":null},{\"name\":\"email\",\"type\":[\"null\",\"string\"],\"default\":null},{\"name\":\"created_at\",\"type\":[\"null\",{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"}],\"default\":null}]}"}' \
  http://localhost:8081/subjects/mydb.users-value/versions
```

### Option 2: 자동 등록

```yaml
sink:
  type: kafka
  value.format: avro
  schema-registry.url: http://localhost:8081
  avro.auto-register-schema: true  # 소스 스키마를 Registry에 자동 등록
```

> **Warning**: 운영 환경에서는 자동 등록을 권장하지 않습니다. 스키마 관리는 별도 프로세스로 진행하세요.

---

## Type Mapping

### CDC Type → Avro Type

| CDC Type | Avro Type | Logical Type |
|----------|-----------|--------------|
| BOOLEAN | boolean | - |
| TINYINT, SMALLINT, INTEGER | int | - |
| BIGINT | long | - |
| FLOAT | float | - |
| DOUBLE | double | - |
| CHAR, VARCHAR | string | - |
| BINARY, VARBINARY | bytes | - |
| DECIMAL(p,s) | bytes | decimal |
| DATE | int | date |
| TIME | int/long | time-millis/micros |
| TIMESTAMP | long | timestamp-millis/micros |
| ARRAY | array | - |
| MAP | map | - |
| ROW | record | - |

---

## Error Handling

### 스키마 불일치 시 동작

스키마가 호환되지 않으면 파이프라인이 **즉시 종료**됩니다.

```
================================================================================
SCHEMA VALIDATION FAILED - PIPELINE TERMINATED
================================================================================
Table: mydb.users
Subject: mydb.users-value
Registry URL: http://localhost:8081
Incompatibility Type: TYPE_MISMATCH

Validation Errors:
  1. [TYPE_MISMATCH] Field 'age' type mismatch: source=string, registry=int

Resolution:
  - Update the source schema to match the registry schema, OR
  - Update the registry schema to accommodate the source data
================================================================================
```

### 해결 방법

1. **소스 스키마 수정**: 소스 DB의 컬럼 타입 변경
2. **Registry 스키마 수정**: 새 버전의 스키마 등록
3. **호환성 모드 변경**: `backward` 또는 `full` 모드로 변경

---

## Examples

### Example 1: 기본 설정

```yaml
sink:
  type: kafka
  properties:
    bootstrap.servers: localhost:9092
  value.format: avro
  schema-registry.url: http://localhost:8081
```

### Example 2: 인증 포함

```yaml
sink:
  type: kafka
  properties:
    bootstrap.servers: kafka.example.com:9092
    security.protocol: SASL_SSL
    sasl.mechanism: PLAIN
    sasl.jaas.config: "org.apache.kafka.common.security.plain.PlainLoginModule required username='user' password='pass';"
  value.format: avro
  schema-registry.url: https://schema-registry.example.com
  schema-registry.auth: registry-user:registry-pass
```

### Example 3: 단일 토픽으로 전송

```yaml
sink:
  type: kafka
  properties:
    bootstrap.servers: localhost:9092
  topic: cdc-events
  value.format: avro
  schema-registry.url: http://localhost:8081
  avro.subject-name-strategy: topic-record-name
```

### Example 4: 테이블별 토픽 매핑

```yaml
sink:
  type: kafka
  properties:
    bootstrap.servers: localhost:9092
  sink.tableId-to-topic.mapping: "mydb.users:users-topic;mydb.orders:orders-topic"
  value.format: avro
  schema-registry.url: http://localhost:8081
```

---

## Troubleshooting

### Schema not found

```
SchemaIncompatibleException: Schema not found in registry for subject: mydb.users-value
```

**해결**: Schema Registry에 스키마를 먼저 등록하거나, `avro.auto-register-schema: true` 설정

### Type mismatch

```
[TYPE_MISMATCH] Field 'amount' type mismatch: source=decimal(20,4), registry=decimal(10,2)
```

**해결**: Registry 스키마의 precision/scale을 소스와 맞추거나, 소스 컬럼 타입 수정

### Cannot connect to Schema Registry

```
Cannot connect to Schema Registry: http://localhost:8081
```

**해결**:
- Schema Registry가 실행 중인지 확인
- 네트워크 연결 확인
- URL이 정확한지 확인

---

## Best Practices

1. **운영 환경**: `avro.auto-register-schema: false` 사용
2. **스키마 버전 관리**: Git 등으로 스키마 파일 버전 관리
3. **호환성 모드**: 운영에서는 `strict` 또는 `forward` 권장
4. **모니터링**: 파이프라인 실패 시 알림 설정
5. **테스트**: 스키마 변경 전 개발 환경에서 충분히 테스트
