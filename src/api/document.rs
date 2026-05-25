use actix_web::{web, HttpResponse, Result as ActixResult};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use uuid::Uuid;

use crate::models::Document;
use crate::storage::LanceStorage;



pub async fn create_or_update_document(
    path: web::Path<(String, String)>,
    mut document: web::Json<Document>,
    storage: web::Data<Arc<LanceStorage>>,
) -> ActixResult<HttpResponse> {
    let (index_name, document_id) = path.into_inner();
    println!("create_or_update_document called: index={}, id={}", index_name, document_id);
    
    // 检查文档是否存在
    println!("Checking if document exists: {}/{}", index_name, document_id);
    let storage = storage.get_ref();
    let document_exists = storage.document_exists(&index_name, &document_id).await.unwrap_or(false);
    println!("Document exists: {}", document_exists);
    
    // 当文档存在时，直接调用 add_document 方法，与 create_document_with_id 相同的实现
    println!("Calling add_document for index: {}, id: {}", index_name, document_id);
    // 如果 document 不包含 _id 字段，添加 _id 字段
    if !document.fields.contains_key("_id") {
        document.fields.insert("_id".to_string(), serde_json::Value::from(document_id.clone()));
    }
    
    if let Err(e) = storage.add_document(&index_name, document.fields.clone()).await {
        println!("Error adding document: {}", e);
        return Ok(HttpResponse::InternalServerError().json(json!({"error": e, "status": 500})));
    }
    println!("Document added successfully: {}/{}", index_name, document_id);
    
    // 创建或更新文档
    let result = if document_exists { "updated" } else { "created" };
    println!("Will {} document: {}/{}", result, index_name, document_id);
    
    let response = json!({
        "_index": index_name,
        "_id": document_id,
        "_version": 1,
        "result": result,
        "_shards": {
            "total": 1,
            "successful": 1,
            "failed": 0
        },
        "_seq_no": 0,
        "_primary_term": 1,
        "_source": document.fields
    });
    
    println!("create_or_update_document completed: index={}, id={}, result={}", index_name, document_id, result);
    Ok(HttpResponse::Ok().json(response))
}

pub async fn create_document(
    path: web::Path<String>,
    mut document: web::Json<Document>,
    storage: web::Data<Arc<LanceStorage>>,
) -> ActixResult<HttpResponse> {
    let index_name = path.into_inner();
    println!("create_document called: index={}", index_name);
    
    let document_id = Uuid::new_v4().to_string();
    document.fields.insert("_id".to_string(), serde_json::Value::from(document_id.clone()));
    println!("Generated document ID: {}", document_id);
    
    // 获取存储并插入文档
    println!("Getting storage reference");
    let storage = storage.get_ref();
    // 调用存储的add_document方法插入文档
    println!("Calling add_document for index: {}, id: {}", index_name, document_id);
    if let Err(e) = storage.add_document(&index_name, document.fields.clone()).await {
        println!("Error adding document: {}", e);
        return Ok(HttpResponse::InternalServerError().json(json!({"error": e, "status": 500})));
    }
    println!("Document added successfully: {}/{}", index_name, document_id);
    
    let response = json!({
        "_index": index_name,
        "_id": document_id,
        "_version": 1,
        "result": "created",
        "_shards": {
            "total": 1,
            "successful": 1,
            "failed": 0
        },
        "_seq_no": 0,
        "_primary_term": 1
    });
    
    println!("create_document completed: index={}, id={}", index_name, document_id);
    Ok(HttpResponse::Created().json(response))
}

pub async fn create_document_with_id(
    path: web::Path<(String, String)>,
    document: web::Json<Document>,
    storage: web::Data<Arc<LanceStorage>>,
) -> ActixResult<HttpResponse> {
    let (index_name, document_id) = path.into_inner();
    println!("create_document_with_id called: index={}, id={}", index_name, document_id);
    
    // 获取存储引用并插入文档
    println!("Getting storage reference");
    let storage = storage.get_ref();
    println!("Calling add_document for index: {}, id: {}", index_name, document_id);
    if let Err(e) = storage.add_document(&index_name, document.fields.clone()).await {
        println!("Error adding document: {}", e);
        return Ok(HttpResponse::InternalServerError().json(json!({
            "error": e,
            "status": 500
        })));
    }
    println!("Document added successfully: {}/{}", index_name, document_id);
    
    // 构建成功响应
    let response = json!({
        "_index": index_name,
        "_id": document_id,
        "_version": 1,
        "result": "created",
        "_shards": {
            "total": 1,
            "successful": 1,
            "failed": 0
        },
        "_seq_no": 0,
        "_primary_term": 1
    });
    
    println!("create_document_with_id completed: index={}, id={}", index_name, document_id);
    Ok(HttpResponse::Created().json(response))
}

pub async fn update_document(
    path: web::Path<(String, String)>,
    document: web::Json<Value>,
    storage: web::Data<Arc<LanceStorage>>,
) -> ActixResult<HttpResponse> {
    let (index_name, document_id) = path.into_inner();
    println!("update_document called: index={}, id={}", index_name, document_id);
    
    // 获取存储引用
    let storage = storage.get_ref();
    
    // 检查文档是否存在
    let document_exists = storage.document_exists(&index_name, &document_id).await.unwrap_or(false);
    if !document_exists {
        return Ok(HttpResponse::NotFound().json(json!({
            "error": {
                "type": "document_not_found_exception",
                "reason": format!("[{}][{}]: document missing", index_name, document_id),
                "index": index_name,
                "shard": "[test123][0]",
                "index_uuid": "550e8400-e29b-41d4-a716-446655440000"
            },
            "status": 404
        })));
    }
    
    // 从文档中提取 _source 或 doc 字段
    let mut fields = HashMap::new();
    let document_value = &*document;
    if let Some(source) = document_value.get("_source") {
        if let serde_json::Value::Object(source_obj) = source {
            for (key, value) in source_obj {
                fields.insert(key.clone(), value.clone());
            }
        }
    } else if let Some(doc) = document_value.get("doc") {
        if let serde_json::Value::Object(doc_obj) = doc {
            for (key, value) in doc_obj {
                fields.insert(key.clone(), value.clone());
            }
        }
    } else if let serde_json::Value::Object(doc_obj) = document_value {
        for (key, value) in doc_obj {
            fields.insert(key.clone(), value.clone());
        }
    }
    
    // 确保文档包含 _id 字段
    fields.insert("_id".to_string(), serde_json::Value::from(document_id.clone()));
    
    // 先删除旧文档
    if let Err(e) = storage.delete_document(&index_name, &document_id).await {
        println!("Error deleting old document: {}", e);
        return Ok(HttpResponse::InternalServerError().json(json!({
            "error": e,
            "status": 500
        })));
    }
    
    // 然后添加新文档
    if let Err(e) = storage.add_document(&index_name, fields.clone()).await {
        println!("Error adding new document: {}", e);
        return Ok(HttpResponse::InternalServerError().json(json!({
            "error": e,
            "status": 500
        })));
    }
    
    let response = json!({
        "_index": index_name,
        "_id": document_id,
        "_version": 2,
        "result": "updated",
        "_shards": {
            "total": 1,
            "successful": 1,
            "failed": 0
        },
        "_seq_no": 1,
        "_primary_term": 1
    });
    
    println!("update_document completed: index={}, id={}", index_name, document_id);
    Ok(HttpResponse::Ok().json(response))
}


pub async fn get_document(
    path: web::Path<(String, String)>,
    storage: web::Data<Arc<LanceStorage>>,
) -> ActixResult<HttpResponse> {
    let (index_name, document_id) = path.into_inner();
    println!("get_document called: index={}, _id={}", index_name, document_id);
    
    // 使用 search_full_text 搜索文档
    let storage = storage.get_ref();
    
    // 搜索 _id 字段，使用文档 ID 作为查询关键词
    match storage.search_full_text(&index_name, &document_id, "_id", 1, 0).await {
        Ok(results) => {
            if !results.is_empty() {
                // 找到文档
                let result = &results[0];
                
                // 构建响应
                let response = json!({
                    "_index": index_name,
                    "_id": document_id,
                    "_version": 1,
                    "_seq_no": 0,
                    "_primary_term": 1,
                    "found": true,
                    "_source": result
                });
                
                println!("Document found: {}/{}", index_name, document_id);
                Ok(HttpResponse::Ok().json(response))
            } else {
                // 文档未找到
                let response = json!({
                    "error": {
                        "type": "document_not_found_exception",
                        "reason": format!("[{}][{}]: document missing", index_name, document_id),
                        "index": index_name,
                        "shard": "[test123][0]",
                        "index_uuid": "550e8400-e29b-41d4-a716-446655440000"
                    },
                    "status": 404
                });
                
                println!("Document not found: {}/{}", index_name, document_id);
                Ok(HttpResponse::NotFound().json(response))
            }
        },
        Err(e) => {
            // 搜索过程中出现错误
            println!("Error searching document: {}", e);
            let response = json!({
                "error": {
                    "type": "internal_server_error",
                    "reason": e
                },
                "status": 500
            });
            Ok(HttpResponse::InternalServerError().json(response))
        }
    }
}

pub async fn delete_document(
    path: web::Path<(String, String)>,
    storage: web::Data<Arc<LanceStorage>>,
) -> ActixResult<HttpResponse> {
    let (index_name, document_id) = path.into_inner();
    println!("delete_document called: index={}, _id={}", index_name, document_id);
    
    // 获取存储引用并删除文档
    let storage = storage.get_ref();
    if let Err(e) = storage.delete_document(&index_name, &document_id).await {
        println!("Error deleting document: {}", e);
        return Ok(HttpResponse::InternalServerError().json(json!({
            "error": e,
            "status": 500
        })));
    }
    
    let response = json!({
        "_index": index_name,
        "_id": document_id,
        "_version": 2,
        "result": "deleted",
        "_shards": {
            "total": 1,
            "successful": 1,
            "failed": 0
        },
        "_seq_no": 1,
        "_primary_term": 1
    });
    
    println!("delete_document completed: index={}, _id={}", index_name, document_id);
    Ok(HttpResponse::Ok().json(response))
}

pub async fn bulk(
    index: web::Path<String>,
    body: web::Bytes,
    storage: web::Data<Arc<LanceStorage>>,
) -> ActixResult<HttpResponse> {
    let index_name = index.into_inner();
    println!("bulk called: index={}", index_name);
    handle_bulk_request(index_name, body, storage).await
}

pub async fn bulk_without_index(
    body: web::Bytes,
    storage: web::Data<Arc<LanceStorage>>,
) -> ActixResult<HttpResponse> {
    println!("bulk_without_index called");
    // 对于根路径下的bulk请求，我们需要从每个操作中提取索引名
    // 目前简化处理，只支持单索引操作
    handle_bulk_request("" .to_string(), body, storage).await
}

async fn handle_bulk_request(
    default_index: String,
    body: web::Bytes,
    storage: web::Data<Arc<LanceStorage>>,
) -> ActixResult<HttpResponse> {
    println!("handle_bulk_request called, default_index: '{}', body length: {}", default_index, body.len());
    let storage = storage.get_ref();
    
    // 将请求体转换为字符串
    let body_str = String::from_utf8_lossy(&body);
    
    // 解析bulk请求体，每行一个JSON对象
    let lines: Vec<&str> = body_str.lines()
        .map(|line| line.trim())
        .filter(|line| !line.is_empty())
        .collect();
    println!("Parsed bulk request into {} lines", lines.len());
    
    // 处理每个操作
    let mut current_index = default_index;
    let mut documents = Vec::new();
    let mut doc_ids = Vec::new(); // 存储每个文档的 ID
    let mut i = 0;
    println!("Starting to process bulk operations");
    while i < lines.len() {
        // 操作行
        let op_line = lines[i];
        i += 1;
        
        // 解析操作
        let op_json: serde_json::Value = match serde_json::from_str(op_line) {
            Ok(json) => json,
            Err(_) => continue,
        };
        
        // 只处理index和create操作
        let (op_type, index_from_op) = if let Some(index_op) = op_json.get("index") {
            ("index", index_op.get("_index").and_then(|v| v.as_str()))
        } else if let Some(create_op) = op_json.get("create") {
            ("create", create_op.get("_index").and_then(|v| v.as_str()))
        } else {
            // 跳过其他操作类型
            if i < lines.len() && (op_json.get("delete").is_some() || op_json.get("update").is_some()) {
                i += 1; // delete操作没有文档行，update操作有文档行，但我们暂时不处理
            }
            continue;
        };
        
        // 从操作中提取索引名
        if let Some(index_name) = index_from_op {
            current_index = index_name.to_string();
        }
        
        // 确保有索引名
        if current_index.is_empty() {
            continue;
        }
        
        // 确保有文档行
        if i >= lines.len() {
            break;
        }
        
        // 文档行
        let doc_line = lines[i];
        i += 1;
        
        // 解析文档
        let doc_json: serde_json::Value = match serde_json::from_str(doc_line) {
            Ok(json) => json,
            Err(_) => continue,
        };
        
        // 转换为Document对象
        let mut fields = HashMap::new();
        
        // 直接复制_source中的所有字段（不转换字段名称）
        if let Some(source) = doc_json.get("_source") {
            // 如果是_source格式
            if let serde_json::Value::Object(source_obj) = source {
                for (key, value) in source_obj {
                    // 直接原样复制字段
                    fields.insert(key.clone(), value.clone());
                }
            }
        } else {
            // 否则直接使用文档对象
            if let serde_json::Value::Object(doc_obj) = doc_json {
                for (key, value) in doc_obj {
                    // 直接原样复制字段
                    fields.insert(key.clone(), value.clone());
                }
            }
        }
        
        // 从操作中提取_id字段
        let doc_id = if let Some(op_details) = op_json.get(op_type) {
            op_details.get("_id").and_then(|v| v.as_str()).unwrap_or("")
        } else {
            ""
        };
        
        // 如果没有_id字段，尝试从_source中获取
        let doc_id = if doc_id.is_empty() {
            if let Some(id_value) = fields.get("_id") {
                if let Some(id_str) = id_value.as_str() {
                    id_str.to_string()
                } else {
                    Uuid::new_v4().to_string()
                }
            } else {
                Uuid::new_v4().to_string()
            }
        } else {
            doc_id.to_string()
        };
        
        // 确保_id字段存在于文档中
        if !fields.contains_key("_id") {
            fields.insert("_id".to_string(), serde_json::Value::String(doc_id.clone()));
        }
        
        doc_ids.push(doc_id); // 存储文档 ID
        
        documents.push(fields);
    }
    
    // 调用存储层的批量插入方法
    if !documents.is_empty() && !current_index.is_empty() {
        println!("Processing bulk insert: {} documents into index '{}'", documents.len(), current_index);
        match storage.bulk_add_documents(&current_index, documents).await {
            Ok(_) => {
                // 构建成功响应
                let mut items = Vec::new();
                for (i, doc_id) in doc_ids.iter().enumerate() {
                    items.push(json!({
                        "index": {
                            "_index": current_index,
                            "_id": doc_id,
                            "_version": 1,
                            "result": "created",
                            "_shards": {
                                "total": 1,
                                "successful": 1,
                                "failed": 0
                            },
                            "_seq_no": i as i64,
                            "_primary_term": 1,
                            "status": 201
                        }
                    }));
                }
                let response = json!({
                    "took": 2,
                    "errors": false,
                    "items": items
                });
                Ok(HttpResponse::Ok().json(response))
            },
            Err(e) => {
                // 打印错误信息
                println!("Bulk add documents error: {}", e);
                // 构建错误响应
                let response = json!({
                    "error": {
                        "type": "bulk_exception",
                        "reason": e
                    },
                    "status": 500
                });
                Ok(HttpResponse::InternalServerError().json(response))
            }
        }
    } else {
        // 没有文档需要处理
        let response = json!({
            "took": 0,
            "errors": false,
            "items": []
        });
        Ok(HttpResponse::Ok().json(response))
    }
}
