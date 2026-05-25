# Lance Server API 文档

## 1. 索引 API

### 1.1 创建索引
**请求**: `PUT /{index}`

**参数**:
- `{index}`: 索引名称

**请求体**:
```json
{
  "settings": {
    "number_of_shards": 1,
    "number_of_replicas": 1
  },
  "mappings": {
    "properties": {
      "text": {
        "type": "text"
      },
      "vector": {
        "type": "dense_vector",
        "dimensions": 768
      }
    }
  }
}
```

**响应**:
```json
{
  "acknowledged": true,
  "shards_acknowledged": true,
  "index": "test_index"
}
```

### 1.2 删除索引
**请求**: `DELETE /{index}`

**参数**:
- `{index}`: 索引名称

**响应**:
```json
{
  "acknowledged": true
}
```

### 1.3 获取索引信息
**请求**: `GET /{index}`

**参数**:
- `{index}`: 索引名称

**响应**:
```json
{
  "test_index": {
    "aliases": {},
    "mappings": {},
    "settings": {
      "index": {
        "creation_date": 1679234567890,
        "number_of_shards": 1,
        "number_of_replicas": 1,
        "uuid": "550e8400-e29b-41d4-a716-446655440000",
        "version": {
          "created": "8.0.0"
        },
        "provided_name": "test_index"
      }
    }
  }
}
```

### 1.4 检查索引是否存在
**请求**: `HEAD /{index}`

**参数**:
- `{index}`: 索引名称

**响应**:
- 200 OK: 索引存在
- 404 Not Found: 索引不存在

### 1.5 获取索引统计信息
**请求**: `GET /{index}/_stats`

**参数**:
- `{index}`: 索引名称

**响应**:
```json
{
  "_shards": {
    "total": 1,
    "successful": 1,
    "failed": 0
  },
  "indices": {
    "test_index": {
      "total": {
        "docs": {
          "count": 100,
          "deleted": 0
        }
      }
    }
  }
}
```

### 1.6 列出所有索引（简洁格式）
**请求**: `GET /_cat/indices`

**响应**:
```
green open test_index 1 0 0 0 0b 0b
green open another_index 1 0 0 0 0b 0b
```

### 1.7 列出所有索引（详细格式）
**请求**: `GET /_indices`

**响应**:
```json
{
  "count": 2,
  "indices": {
    "test_index": {
      "aliases": {},
      "mappings": {},
      "settings": {
        "index": {
          "creation_date": 1679234567890,
          "number_of_shards": 1,
          "number_of_replicas": 1,
          "uuid": "550e8400-e29b-41d4-a716-446655440000",
          "version": {
            "created": "8.0.0"
          },
          "provided_name": "test_index"
        }
      }
    },
    "another_index": {
      "aliases": {},
      "mappings": {},
      "settings": {
        "index": {
          "creation_date": 1679234567891,
          "number_of_shards": 1,
          "number_of_replicas": 1,
          "uuid": "550e8400-e29b-41d4-a716-446655440001",
          "version": {
            "created": "8.0.0"
          },
          "provided_name": "another_index"
        }
      }
    }
  }
}
```

### 1.8 获取集群健康状态
**请求**: `GET /_cluster/health`

**响应**:
```json
{
  "cluster_name": "lance-server-cluster",
  "status": "green",
  "timed_out": false,
  "number_of_nodes": 1,
  "number_of_data_nodes": 1,
  "active_primary_shards": 2,
  "active_shards": 2,
  "relocating_shards": 0,
  "initializing_shards": 0,
  "unassigned_shards": 0,
  "delayed_unassigned_shards": 0,
  "number_of_pending_tasks": 0,
  "number_of_in_flight_fetch": 0,
  "task_max_waiting_in_queue_millis": 0,
  "active_shards_percent_as_number": 100.0
}
```

## 2. 文档 API

### 2.1 创建文档
**请求**: `POST /{index}/_doc`

**参数**:
- `{index}`: 索引名称

**请求体**:
```json
{
  "text": "test document",
  "vector": [0.0, 1.0, 2.0]
}
```

**响应**:
```json
{
  "_index": "test_index",
  "_id": "550e8400-e29b-41d4-a716-446655440000",
  "_version": 1,
  "result": "created",
  "_shards": {
    "total": 1,
    "successful": 1,
    "failed": 0
  },
  "_seq_no": 0,
  "_primary_term": 1
}
```

### 2.2 创建文档（指定 ID）
**请求**: `POST /{index}/_doc/{id}`

**参数**:
- `{index}`: 索引名称
- `{id}`: 文档 ID

**请求体**:
```json
{
  "text": "test document with id",
  "vector": [0.0, 1.0, 2.0]
}
```

**响应**:
```json
{
  "_index": "test_index",
  "_id": "my_document_id",
  "_version": 1,
  "result": "created",
  "_shards": {
    "total": 1,
    "successful": 1,
    "failed": 0
  },
  "_seq_no": 0,
  "_primary_term": 1
}
```

### 2.3 获取文档
**请求**: `GET /{index}/_doc/{id}`

**参数**:
- `{index}`: 索引名称
- `{id}`: 文档 ID

**响应**:
```json
{
  "_index": "test_index",
  "_id": "test_doc_id",
  "_version": 1,
  "_seq_no": 0,
  "_primary_term": 1,
  "found": true,
  "_source": {
    "id": "test_doc_id",
    "text": "示例文档内容",
    "vector": [0.0, 0.0, 0.0]
  }
}
```

### 2.4 更新文档
**请求**: `POST /{index}/_update/{id}`

**参数**:
- `{index}`: 索引名称
- `{id}`: 文档 ID

**请求体**:
```json
{
  "doc": {
    "text": "updated test document",
    "vector": [0.0, 1.0, 2.0]
  }
}
```

**响应**:
```json
{
  "_index": "test_index",
  "_id": "test_doc_id",
  "_version": 2,
  "result": "updated",
  "_shards": {
    "total": 1,
    "successful": 1,
    "failed": 0
  },
  "_seq_no": 1,
  "_primary_term": 1
}
```

### 2.5 删除文档
**请求**: `DELETE /{index}/_doc/{id}`

**参数**:
- `{index}`: 索引名称
- `{id}`: 文档 ID

**响应**:
```json
{
  "_index": "test_index",
  "_id": "test_doc_id",
  "_version": 2,
  "result": "deleted",
  "_shards": {
    "total": 1,
    "successful": 1,
    "failed": 0
  },
  "_seq_no": 1,
  "_primary_term": 1
}
```

### 2.6 创建或更新文档
**请求**: `PUT /{index}/_doc/{id}`

**参数**:
- `{index}`: 索引名称
- `{id}`: 文档 ID

**请求体**:
```json
{
  "text": "test document",
  "vector": [0.0, 1.0, 2.0]
}
```

**响应**:
```json
{
  "_index": "test_index",
  "_id": "test_doc_id",
  "_version": 1,
  "result": "created",
  "_shards": {
    "total": 1,
    "successful": 1,
    "failed": 0
  },
  "_seq_no": 0,
  "_primary_term": 1
}
```

## 3. 搜索 API

### 3.1 搜索文档（POST）
**请求**: `POST /{index}/_search`

**参数**:
- `{index}`: 索引名称

**请求体**:
```json
{
  "query": {
    "match_all": {}
  },
  "size": 10,
  "from": 0,
  "knn": {
    "field": "vector",
    "query_vector": [0.0, 1.0, 2.0],
    "k": 5
  }
}
```

**响应**:
```json
{
  "took": 10,
  "timed_out": false,
  "_shards": {
    "total": 1,
    "successful": 1,
    "failed": 0
  },
  "hits": {
    "total": {
      "value": 100,
      "relation": "eq"
    },
    "max_score": 1.0,
    "hits": [
      {
        "_index": "test_index",
        "_id": "doc_0",
        "_score": 1.0,
        "_source": {
          "id": "doc_0",
          "text": "示例文档内容 0",
          "vector": [0.1, 0.1, 0.1]
        }
      }
    ]
  }
}
```

### 3.2 搜索文档（GET）
**请求**: `GET /{index}/_search?size=10&from=0`

**参数**:
- `{index}`: 索引名称
- `size`: 返回结果数量（默认 10）
- `from`: 偏移量（默认 0）

**响应**:
```json
{
  "took": 10,
  "timed_out": false,
  "_shards": {
    "total": 1,
    "successful": 1,
    "failed": 0
  },
  "hits": {
    "total": {
      "value": 100,
      "relation": "eq"
    },
    "max_score": 1.0,
    "hits": [
      {
        "_index": "test_index",
        "_id": "doc_0",
        "_score": 1.0,
        "_source": {
          "id": "doc_0",
          "text": "示例文档内容 0",
          "vector": [0.1, 0.1, 0.1]
        }
      }
    ]
  }
}
```

## 4. 错误处理

### 4.1 常见错误响应格式
```json
{
  "error": {
    "type": "index_not_found_exception",
    "reason": "no such index [test_index]"
  },
  "status": 404
}
```

### 4.2 常见错误类型
- `resource_already_exists_exception`: 资源已存在
- `index_not_found_exception`: 索引不存在
- `search_phase_execution_exception`: 搜索执行异常

## 5. 示例用法

### 5.1 创建索引并添加文档
```bash
# 创建索引
curl -X PUT "http://localhost:8080/test_index" \
  -H "Content-Type: application/json" \
  -d '{"settings": {"number_of_shards": 1, "number_of_replicas": 1}}'

# 添加文档
curl -X POST "http://localhost:8080/test_index/_doc" \
  -H "Content-Type: application/json" \
  -d '{"text": "Hello World", "vector": [0.0, 1.0, 2.0]}'
```

### 5.2 搜索文档
```bash
# 搜索文档
curl -X POST "http://localhost:8080/test_index/_search" \
  -H "Content-Type: application/json" \
  -d '{"query": {"match_all": {}}, "size": 5}'
```

## 6. 技术说明

1. **存储**: 使用 Lance 作为底层存储引擎
2. **并发**: 使用 Tokio 异步运行时和 Arc<RwLock> 进行并发控制
3. **路由**: 使用 Actix Web 框架进行路由管理
4. **序列化**: 使用 Serde 进行 JSON 序列化和反序列化
5. **错误处理**: 采用与 Elasticsearch 兼容的错误响应格式

## 7. 版本信息

- API 版本: 1.0.0
- 兼容 Elasticsearch API 版本: 8.0.0+