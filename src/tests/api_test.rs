use actix_web::{test, web, App};
use crate::api::index::config as index_config;
use crate::storage::LanceStorage;
use std::sync::Arc;
use tempfile::tempdir;
use tokio::sync::RwLock;

#[actix_web::test]
async fn test_index_creation() {
    // 创建临时目录
    let temp_dir = tempdir().unwrap();
    let temp_path = temp_dir.path().to_str().unwrap();
    
    // 创建存储实例
    let storage = LanceStorage::new(temp_path).await;
    let storage_data = web::Data::new(Arc::new(storage));
    
    // 创建测试应用
    let app = test::init_service(
        App::new()
            .app_data(storage_data.clone())
            .service(web::scope("/api/indexes").configure(index_config))
    ).await;
    
    // 测试创建索引
    let req = test::TestRequest::put()
        .uri("/api/indexes/test_index")
        .set_json(serde_json::json!({}))
        .to_request();
    
    let resp = test::call_service(&app, req).await;
    println!("test_index_creation status: {}", resp.status());
    assert!(resp.status().is_success());
}

#[actix_web::test]
async fn test_index_exists() {
    // 创建临时目录
    let temp_dir = tempdir().unwrap();
    let temp_path = temp_dir.path().to_str().unwrap();
    
    // 创建存储实例
    let storage = LanceStorage::new(temp_path).await;
    
    // 创建默认的 mappings
    let mut mappings = std::collections::HashMap::new();
    let mut mappings_value = serde_json::Map::new();
    let mut properties = serde_json::Map::new();
    let mut text_property = serde_json::Map::new();
    text_property.insert("type".to_string(), serde_json::Value::String("text".to_string()));
    properties.insert("text".to_string(), serde_json::Value::Object(text_property));
    mappings_value.insert("properties".to_string(), serde_json::Value::Object(properties));
    mappings.insert("mappings".to_string(), serde_json::Value::Object(mappings_value));
    
    // 先创建索引
    storage.create_index("test_index", Some(mappings)).await.unwrap();
    
    let storage_data = web::Data::new(Arc::new(storage));
    
    // 创建测试应用
    let app = test::init_service(
        App::new()
            .app_data(storage_data.clone())
            .service(web::scope("/api/indexes").configure(index_config))
    ).await;
    
    // 测试检查索引是否存在
    let req = test::TestRequest::with_uri("/api/indexes/test_index")
        .method(actix_web::http::Method::HEAD)
        .to_request();
    
    let resp = test::call_service(&app, req).await;
    assert!(resp.status().is_success());
}

#[actix_web::test]
async fn test_index_deletion() {
    // 创建临时目录
    let temp_dir = tempdir().unwrap();
    let temp_path = temp_dir.path().to_str().unwrap();
    
    // 创建存储实例
    let storage = LanceStorage::new(temp_path).await;
    
    // 创建默认的 mappings
    let mut mappings = std::collections::HashMap::new();
    let mut mappings_value = serde_json::Map::new();
    let mut properties = serde_json::Map::new();
    let mut text_property = serde_json::Map::new();
    text_property.insert("type".to_string(), serde_json::Value::String("text".to_string()));
    properties.insert("text".to_string(), serde_json::Value::Object(text_property));
    mappings_value.insert("properties".to_string(), serde_json::Value::Object(properties));
    mappings.insert("mappings".to_string(), serde_json::Value::Object(mappings_value));
    
    // 先创建索引
    storage.create_index("test_index", Some(mappings)).await.unwrap();
    
    let storage_data = web::Data::new(Arc::new(storage));
    
    // 创建测试应用
    let app = test::init_service(
        App::new()
            .app_data(storage_data.clone())
            .service(web::scope("/api/indexes").configure(index_config))
    ).await;
    
    // 测试删除索引
    let req = test::TestRequest::delete()
        .uri("/api/indexes/test_index")
        .to_request();
    
    let resp = test::call_service(&app, req).await;
    assert!(resp.status().is_success());
}

#[actix_web::test]
async fn test_get_index() {
    // 创建临时目录
    let temp_dir = tempdir().unwrap();
    let temp_path = temp_dir.path().to_str().unwrap();
    
    // 创建存储实例
    let storage = LanceStorage::new(temp_path).await;
    
    // 创建默认的 mappings
    let mut mappings = std::collections::HashMap::new();
    let mut mappings_value = serde_json::Map::new();
    let mut properties = serde_json::Map::new();
    let mut text_property = serde_json::Map::new();
    text_property.insert("type".to_string(), serde_json::Value::String("text".to_string()));
    properties.insert("text".to_string(), serde_json::Value::Object(text_property));
    mappings_value.insert("properties".to_string(), serde_json::Value::Object(properties));
    mappings.insert("mappings".to_string(), serde_json::Value::Object(mappings_value));
    
    // 先创建索引
    storage.create_index("test_index", Some(mappings)).await.unwrap();
    
    let storage_data = web::Data::new(Arc::new(storage));
    
    // 创建测试应用
    let app = test::init_service(
        App::new()
            .app_data(storage_data.clone())
            .service(web::scope("/api/indexes").configure(index_config))
    ).await;
    
    // 测试获取索引信息
    let req = test::TestRequest::get()
        .uri("/api/indexes/test_index")
        .to_request();
    
    let resp = test::call_service(&app, req).await;
    assert!(resp.status().is_success());
}

#[actix_web::test]
async fn test_get_index_stats() {
    // 创建临时目录
    let temp_dir = tempdir().unwrap();
    let temp_path = temp_dir.path().to_str().unwrap();
    
    // 创建存储实例
    let storage = LanceStorage::new(temp_path).await;
    
    // 创建默认的 mappings
    let mut mappings = std::collections::HashMap::new();
    let mut mappings_value = serde_json::Map::new();
    let mut properties = serde_json::Map::new();
    let mut text_property = serde_json::Map::new();
    text_property.insert("type".to_string(), serde_json::Value::String("text".to_string()));
    properties.insert("text".to_string(), serde_json::Value::Object(text_property));
    mappings_value.insert("properties".to_string(), serde_json::Value::Object(properties));
    mappings.insert("mappings".to_string(), serde_json::Value::Object(mappings_value));
    
    // 先创建索引
    storage.create_index("test_index", Some(mappings)).await.unwrap();
    
    let storage_data = web::Data::new(Arc::new(storage));
    
    // 创建测试应用
    let app = test::init_service(
        App::new()
            .app_data(storage_data.clone())
            .service(web::scope("/api/indexes").configure(index_config))
    ).await;
    
    // 测试获取索引统计信息
    let req = test::TestRequest::get()
        .uri("/api/indexes/test_index/_stats")
        .to_request();
    
    let resp = test::call_service(&app, req).await;
    assert!(resp.status().is_success());
}

#[actix_web::test]
async fn test_document_creation() {
    // 创建临时目录
    let temp_dir = tempdir().unwrap();
    let temp_path = temp_dir.path().to_str().unwrap();
    
    // 创建存储实例
    let storage = LanceStorage::new(temp_path).await;
    
    // 创建默认的 mappings
    let mut mappings = std::collections::HashMap::new();
    let mut mappings_value = serde_json::Map::new();
    let mut properties = serde_json::Map::new();
    let mut text_property = serde_json::Map::new();
    text_property.insert("type".to_string(), serde_json::Value::String("text".to_string()));
    properties.insert("text".to_string(), serde_json::Value::Object(text_property));
    let mut vector_property = serde_json::Map::new();
    vector_property.insert("type".to_string(), serde_json::Value::String("dense_vector".to_string()));
    vector_property.insert("dimensions".to_string(), serde_json::Value::Number(serde_json::Number::from(3)));
    properties.insert("vector".to_string(), serde_json::Value::Object(vector_property));
    mappings_value.insert("properties".to_string(), serde_json::Value::Object(properties));
    mappings.insert("mappings".to_string(), serde_json::Value::Object(mappings_value));
    
    // 先创建索引
    storage.create_index("test_index", Some(mappings)).await.unwrap();
    
    let storage_data = web::Data::new(Arc::new(storage));
    
    // 创建测试应用
    let app = test::init_service(
        App::new()
            .app_data(storage_data.clone())
            .service(web::scope("/api/indexes").configure(index_config))
    ).await;
    
    // 测试创建文档
    let req = test::TestRequest::post()
        .uri("/api/indexes/test_index/_doc")
        .set_json(serde_json::json!({
            "text": "test document",
            "vector": [0.0, 1.0, 2.0]
        }))
        .to_request();
    
    let resp = test::call_service(&app, req).await;
    assert!(resp.status().is_success());
}

#[actix_web::test]
async fn test_document_creation_with_id() {
    // 创建临时目录
    let temp_dir = tempdir().unwrap();
    let temp_path = temp_dir.path().to_str().unwrap();
    
    // 创建存储实例
    let storage = LanceStorage::new(temp_path).await;
    
    // 创建默认的 mappings
    let mut mappings = std::collections::HashMap::new();
    let mut mappings_value = serde_json::Map::new();
    let mut properties = serde_json::Map::new();
    let mut text_property = serde_json::Map::new();
    text_property.insert("type".to_string(), serde_json::Value::String("text".to_string()));
    properties.insert("text".to_string(), serde_json::Value::Object(text_property));
    let mut vector_property = serde_json::Map::new();
    vector_property.insert("type".to_string(), serde_json::Value::String("dense_vector".to_string()));
    vector_property.insert("dimensions".to_string(), serde_json::Value::Number(serde_json::Number::from(3)));
    properties.insert("vector".to_string(), serde_json::Value::Object(vector_property));
    mappings_value.insert("properties".to_string(), serde_json::Value::Object(properties));
    mappings.insert("mappings".to_string(), serde_json::Value::Object(mappings_value));
    
    // 先创建索引
    storage.create_index("test_index", Some(mappings)).await.unwrap();
    
    let storage_data = web::Data::new(Arc::new(storage));
    
    // 创建测试应用
    let app = test::init_service(
        App::new()
            .app_data(storage_data.clone())
            .service(web::scope("/api/indexes").configure(index_config))
    ).await;
    
    // 测试指定ID创建文档
    let req = test::TestRequest::post()
        .uri("/api/indexes/test_index/_doc/my_document_id")
        .set_json(serde_json::json!({
            "text": "test document with id",
            "vector": [0.0, 1.0, 2.0]
        }))
        .to_request();
    
    let resp = test::call_service(&app, req).await;
    assert!(resp.status().is_success());
}

#[actix_web::test]
async fn test_get_document() {
    // 创建临时目录
    let temp_dir = tempdir().unwrap();
    let temp_path = temp_dir.path().to_str().unwrap();
    
    // 创建存储实例
    let storage = LanceStorage::new(temp_path).await;
    
    // 创建默认的 mappings
    let mut mappings = std::collections::HashMap::new();
    let mut mappings_value = serde_json::Map::new();
    let mut properties = serde_json::Map::new();
    let mut text_property = serde_json::Map::new();
    text_property.insert("type".to_string(), serde_json::Value::String("text".to_string()));
    properties.insert("text".to_string(), serde_json::Value::Object(text_property));
    mappings_value.insert("properties".to_string(), serde_json::Value::Object(properties));
    mappings.insert("mappings".to_string(), serde_json::Value::Object(mappings_value));
    
    // 先创建索引
    storage.create_index("test_index", Some(mappings)).await.unwrap();
    
    let storage_data = web::Data::new(Arc::new(storage));
    
    // 创建测试应用
    let app = test::init_service(
        App::new()
            .app_data(storage_data.clone())
            .service(web::scope("/api/indexes").configure(index_config))
    ).await;
    
    // 测试获取文档
    let req = test::TestRequest::get()
        .uri("/api/indexes/test_index/_doc/test_doc_id")
        .to_request();
    
    let resp = test::call_service(&app, req).await;
    assert!(resp.status().is_success());
}

#[actix_web::test]
async fn test_update_document() {
    // 创建临时目录
    let temp_dir = tempdir().unwrap();
    let temp_path = temp_dir.path().to_str().unwrap();
    
    // 创建存储实例
    let storage = LanceStorage::new(temp_path).await;
    
    // 创建默认的 mappings
    let mut mappings = std::collections::HashMap::new();
    let mut mappings_value = serde_json::Map::new();
    let mut properties = serde_json::Map::new();
    let mut text_property = serde_json::Map::new();
    text_property.insert("type".to_string(), serde_json::Value::String("text".to_string()));
    properties.insert("text".to_string(), serde_json::Value::Object(text_property));
    let mut vector_property = serde_json::Map::new();
    vector_property.insert("type".to_string(), serde_json::Value::String("dense_vector".to_string()));
    vector_property.insert("dimensions".to_string(), serde_json::Value::Number(serde_json::Number::from(3)));
    properties.insert("vector".to_string(), serde_json::Value::Object(vector_property));
    mappings_value.insert("properties".to_string(), serde_json::Value::Object(properties));
    mappings.insert("mappings".to_string(), serde_json::Value::Object(mappings_value));
    
    // 先创建索引
    storage.create_index("test_index", Some(mappings)).await.unwrap();
    
    let storage_data = web::Data::new(Arc::new(storage));
    
    // 创建测试应用
    let app = test::init_service(
        App::new()
            .app_data(storage_data.clone())
            .service(web::scope("/api/indexes").configure(index_config))
    ).await;
    
    // 测试更新文档
    let req = test::TestRequest::post()
        .uri("/api/indexes/test_index/_update/test_doc_id")
        .set_json(serde_json::json!({
            "doc": {
                "text": "updated test document",
                "vector": [0.0, 1.0, 2.0]
            }
        }))
        .to_request();
    
    let resp = test::call_service(&app, req).await;
    assert!(resp.status().is_success());
}

#[actix_web::test]
async fn test_delete_document() {
    // 创建临时目录
    let temp_dir = tempdir().unwrap();
    let temp_path = temp_dir.path().to_str().unwrap();
    
    // 创建存储实例
    let storage = LanceStorage::new(temp_path).await;
    
    // 创建默认的 mappings
    let mut mappings = std::collections::HashMap::new();
    let mut mappings_value = serde_json::Map::new();
    let mut properties = serde_json::Map::new();
    let mut text_property = serde_json::Map::new();
    text_property.insert("type".to_string(), serde_json::Value::String("text".to_string()));
    properties.insert("text".to_string(), serde_json::Value::Object(text_property));
    mappings_value.insert("properties".to_string(), serde_json::Value::Object(properties));
    mappings.insert("mappings".to_string(), serde_json::Value::Object(mappings_value));
    
    // 先创建索引
    storage.create_index("test_index", Some(mappings)).await.unwrap();
    
    let storage_data = web::Data::new(Arc::new(storage));
    
    // 创建测试应用
    let app = test::init_service(
        App::new()
            .app_data(storage_data.clone())
            .service(web::scope("/api/indexes").configure(index_config))
    ).await;
    
    // 测试删除文档
    let req = test::TestRequest::delete()
        .uri("/api/indexes/test_index/_doc/test_doc_id")
        .to_request();
    
    let resp = test::call_service(&app, req).await;
    assert!(resp.status().is_success());
}