use crate::storage::LanceStorage;
use std::path::Path;
use tempfile::tempdir;

#[tokio::test]
async fn test_storage_new() {
    // 创建临时目录
    let temp_dir = tempdir().unwrap();
    let temp_path = temp_dir.path().to_str().unwrap();
    
    // 测试创建存储实例
    let _storage = LanceStorage::new(temp_path).await;
    
    // 验证基础目录是否存在
    assert!(Path::new(temp_path).exists());
}

#[tokio::test]
async fn test_create_index() {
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
    
    // 测试创建索引
    let result = storage.create_index("test_index", Some(mappings)).await;
    
    // 验证创建是否成功
    assert!(result.is_ok());
}

#[tokio::test]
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
    
    // 创建索引
    storage.create_index("test_index", Some(mappings)).await.unwrap();
    
    // 测试索引是否存在
    let exists = storage.get_dataset("test_index").await.is_ok();
    assert!(exists);
    
    // 测试不存在的索引
    let not_exists = storage.get_dataset("non_existent_index").await.is_err();
    assert!(not_exists);
}

#[tokio::test]
async fn test_delete_index() {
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
    
    // 创建索引
    storage.create_index("test_index", Some(mappings)).await.unwrap();
    
    // 测试删除索引
    let result = storage.delete_index("test_index").await;
    assert!(result.is_ok());
    
    // 验证索引是否不存在
    let exists = storage.get_dataset("test_index").await.is_ok();
    assert!(!exists);
}

#[tokio::test]
async fn test_list_indices() {
    // 创建临时目录
    let temp_dir = tempdir().unwrap();
    let temp_path = temp_dir.path().to_str().unwrap();
    
    // 创建存储实例
    let storage = LanceStorage::new(temp_path).await;
    
    // 创建默认的 mappings
    let create_mappings = || {
        let mut mappings = std::collections::HashMap::new();
        let mut mappings_value = serde_json::Map::new();
        let mut properties = serde_json::Map::new();
        let mut text_property = serde_json::Map::new();
        text_property.insert("type".to_string(), serde_json::Value::String("text".to_string()));
        properties.insert("text".to_string(), serde_json::Value::Object(text_property));
        mappings_value.insert("properties".to_string(), serde_json::Value::Object(properties));
        mappings.insert("mappings".to_string(), serde_json::Value::Object(mappings_value));
        mappings
    };
    
    // 创建索引
    storage.create_index("test_index_1", Some(create_mappings())).await.unwrap();
    storage.create_index("test_index_2", Some(create_mappings())).await.unwrap();
    
    // 测试列出索引
    let indices = storage.list_indices().await;
    assert!(indices.contains(&"test_index_1".to_string()));
    assert!(indices.contains(&"test_index_2".to_string()));
}