from opensearchpy import OpenSearch
from opensearchpy.helpers import bulk

os_config = {
    'hosts': "http://127.0.0.1:9200",
    'http_compress': True,
    'http_auth': ("admin", "admin"),
    'use_ssl': False,
    'verify_certs': False,
    'ssl_assert_hostname': False,
    'ssl_show_warn': False,
    'timeout': 60,  # 连接超时时间（秒）
    'max_retries': 3,  # 最大重试次数
    'retry_on_timeout': True,  # 超时重试
    'request_timeout': 120  # 请求超时时间（秒）
}

os_client = OpenSearch(**os_config)

# 测试连接
print("Testing connection...")
ping_result = os_client.ping()
print(f"Ping result: {ping_result}")

# 定义映射
mapping = {
    "settings": {
        "index": {
            "number_of_shards": 1,
            "number_of_replicas": 0,
            "knn": "true"
        }
    },
    "mappings": {
        "properties": {
            "_id": {
                "type": "text" # lance 没有 keyword，使用 text，如果没有 _id 字段，lance-server 会自动添加，与Elasticsearch/OpenSearch的内置_id保持一致
            },
            "text": {
                "type": "text"  # 使用OpenSearch默认分词器
            },
            "vector": {
                "type": "knn_vector",
                "dims": 32,
                "method": {
                    "name": "hnsw",
                    "space_type": "l2",
                    "parameters": {
                        "ef_construction": 128,
                        "m": 16
                    }
                }
            }
        }
    }
}

# 测试索引是否存在，如果索引存在则删除
print("Checking if index exists...")
index_exists = os_client.indices.exists(index="test123")
print(f"Index test123 exists: {index_exists}")
if index_exists:
    print("Index test123 already exists, deleting...")
    delete_result = os_client.indices.delete(index="test123")
    print(f"Delete index result: {delete_result}")

# 测试创建索引
print("Creating index test123...")
create_result = os_client.indices.create(index="test123", body=mapping)
print(f"Create index result: {create_result}")

# 测试获取索引信息
try:
    print("Getting index information...")
    index_info = os_client.indices.get(index="test123")
    print(f"Index information retrieved successfully")
except Exception as e:
    print(f"Error getting index information: {e}")
    # 测试失败
    exit(1)

# 测试获取映射信息
try:
    print("Getting mapping information...")
    mapping_info = os_client.indices.get_mapping(index="test123")
    properties = mapping_info["test123"]["mappings"]["properties"]
    if all(field in properties for field in ["text", "vector"]):
        print(f"All fields (text, vector) exist in mapping")
    else:
        missing_fields = [field for field in ["text", "vector"] if field not in properties]
        print(f"Error: missing fields in mapping: {missing_fields}")
        exit(1)
except Exception as e:
    print(f"Error getting mapping information: {e}")
    # 测试失败
    exit(1)

# 测试获取索引统计信息
try:
    print("Getting index stats...")
    stats_result = os_client.indices.stats(index="test123")
    print(f"Stats retrieved successfully")
except Exception as e:
    print(f"Error getting stats: {e}")
    # 测试失败
    exit(1)

# 测试索引文档
doc1 = {"text": "test123", "vector": [0.1] * 32}
try:
    print("Indexing document...")
    index_result = os_client.index(index="test123", body=doc1)
    doc1_id = index_result["_id"]
    print(f"Index result: {index_result}")
except Exception as e:
    print(f"Error indexing document: {e}")
    # 测试失败
    exit(1)

# 测试获取文档
try:
    print("Retrieving document...")
    get_result = os_client.get(index="test123", id=doc1_id)
    print(f"Get result: {get_result}")
    # 忽略_id字段，只比较text和vector字段（考虑浮点数精度）
    source = get_result["_source"]
    if source["text"] == doc1["text"]:
        # 比较向量，考虑浮点数精度
        original_vector = doc1["vector"]
        indexed_vector = source["vector"]
        if len(original_vector) == len(indexed_vector):
            # 检查所有向量元素是否在误差范围内
            all_close = all(abs(o - i) < 1e-6 for o, i in zip(original_vector, indexed_vector))
            if all_close:
                print(f"Document indexed successfully")
            else:
                print(f"Error: vector values do not match")
                print(f"Original vector: {original_vector[:3]}...")
                print(f"Indexed vector: {indexed_vector[:3]}...")
                exit(1)
        else:
            print(f"Error: vector dimensions do not match")
            print(f"Original dimension: {len(original_vector)}")
            print(f"Indexed dimension: {len(indexed_vector)}")
            exit(1)
    else:
        print(f"Error: text values do not match")
        print(f"Original text: {doc1['text']}")
        print(f"Indexed text: {source['text']}")
        exit(1)
except Exception as e:
    print(f"Error retrieving document: {e}")
    # 测试失败
    exit(1)

# 测试搜索文档
try:
    print("Searching documents...")
    search_result = os_client.search(index="test123", body={"query": {"match" : {"text": doc1["text"]}}})
    if search_result["hits"]["total"]["value"] == 1:
        # 检查搜索结果中的文档
        hit = search_result["hits"]["hits"][0]
        source = hit["_source"]
        # 忽略_id字段，只比较text和vector字段（考虑浮点数精度）
        if source["text"] == doc1["text"]:
            # 比较向量，考虑浮点数精度
            original_vector = doc1["vector"]
            indexed_vector = source["vector"]
            if len(original_vector) == len(indexed_vector):
                # 检查所有向量元素是否在误差范围内
                all_close = all(abs(o - i) < 1e-6 for o, i in zip(original_vector, indexed_vector))
                if all_close:
                    print(f"Document found in search results")
                else:
                    print(f"Error: vector values do not match in search results")
                    exit(1)
            else:
                print(f"Error: vector dimensions do not match in search results")
                exit(1)
        else:
            print(f"Error: text values do not match in search results")
            exit(1)
    else:
        print(f"Error: document not found in search results")
        exit(1)
except Exception as e:
    print(f"Error searching documents: {e}")

# 测试删除文档
try:
    print("Deleting document...")
    delete_result = os_client.delete(index="test123", id=doc1_id)
    try:
        get_result = os_client.get(index="test123", id=doc1_id)
        print(f"Error: document still exists after deletion")
        exit(1)
    except Exception as e:
        print(f"Document deleted successfully")
except Exception as e:
    print(f"Error deleting document: {e}")
    # 测试失败
    exit(1)

# 再次检查索引是否存在
try:
    print("Checking if index exists...")
    index_exists_final = os_client.indices.exists(index="test123")
    print(f"Index test123 exists: {index_exists_final}")
except Exception as e:
    print(f"Error checking index existence: {e}")

# 测试批量索引
doc2 = {"text": "test456", "vector": [0.2] * 32}
doc3 = {"text": "test789", "vector": [0.3] * 32}
try:
    print("Bulk indexing...")
    bulk_data = [{"_index": "test123", "_source": doc2}, {"_index": "test123", "_source": doc3}]
    success, failed = bulk(os_client, bulk_data)
    print(f"Bulk indexing success: {success}, failed: {failed}")
except Exception as e:
    print(f"Error bulk indexing: {e}")

# 测试搜索的其他模式
try:
    # 测试搜索所有文档
    print("Searching documents with match_all...")
    search_result = os_client.search(index="test123", body={"query": {"match_all": {}}})
    if search_result["hits"]["total"]["value"] == 2:
        # 检查所有搜索结果中的文档
        found_docs = []
        for hit in search_result["hits"]["hits"]:
            source = hit["_source"]
            # 检查文档是否匹配doc2或doc3
            for expected_doc in [doc2, doc3]:
                if source["text"] == expected_doc["text"]:
                    # 比较向量，考虑浮点数精度
                    original_vector = expected_doc["vector"]
                    indexed_vector = source["vector"]
                    if len(original_vector) == len(indexed_vector):
                        all_close = all(abs(o - i) < 1e-6 for o, i in zip(original_vector, indexed_vector))
                        if all_close:
                            found_docs.append(expected_doc)
                            break
        if len(found_docs) == 2:
            print(f"Documents found in search results with match_all")
        else:
            print(f"Error: documents not found in search results with match_all")
            exit(1)
except Exception as e:
    print(f"Error searching documents: {e}")
    # 测试失败
    exit(1)

# 测试更新映射
try:
    print("Putting mapping...")
    put_mapping_result = os_client.indices.put_mapping(index="test123", body={"properties": {"new_text": {"type": "text"}}})
    updated_mapping_info = os_client.indices.get_mapping(index="test123")
    if "new_text" in updated_mapping_info["test123"]["mappings"]["properties"] and "text" in updated_mapping_info["test123"]["mappings"]["properties"]:
        print(f"Updated mapping information retrieved successfully")
    else:
        print(f"Error: new_text field not found in updated mapping")
        exit(1)
except Exception as e:
    print(f"Error putting mapping: {e}")
    # 测试失败
    exit(1)

# 测试向量搜索
try:
    print("Testing vector search...")
    # 构造一个32维度的查询向量
    query_vector = [0.15] * 32
    # 使用knn搜索
    knn_search_body = {
        "query": {
            "knn": {
                "vector": {
                    "vector": query_vector,
                    "k": 2
                }
            }
        }
    }
    os_client.indices.refresh(index="test123")
    knn_search_result = os_client.search(index="test123", body=knn_search_body)
    print(f"Vector search results: {knn_search_result['hits']['total']['value']} documents found")
    for hit in knn_search_result['hits']['hits']:
        print(f"Document {hit['_id']} with score: {hit['_score']}")
except Exception as e:
    print(f"Error in vector search: {e}")

# 测试删除索引
try:
    print("Deleting index...")
    delete_index_result = os_client.indices.delete(index="test123")
    print(f"Delete index result: {delete_index_result}")
except Exception as e:
    print(f"Error deleting index: {e}")
