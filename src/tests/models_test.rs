use crate::models::{Document, SearchRequest};
use serde_json::json;

#[test]
fn test_document_serialization() {
    // 测试文档序列化
    let mut fields = std::collections::HashMap::new();
    fields.insert("text".to_string(), json!("test document"));
    fields.insert("vector".to_string(), json!([0.0, 1.0, 2.0]));
    
    let document = Document { fields };
    
    // 测试序列化
    let serialized = serde_json::to_string(&document).unwrap();
    assert!(serialized.contains("test document"));
    assert!(serialized.contains("[0.0,1.0,2.0]"));
}



#[test]
fn test_search_request_deserialization() {
    // 测试搜索请求反序列化
    let json_str = r#"
    {
        "query": {
            "match_all": {}
        },
        "size": 10,
        "from": 0
    }
    "#;
    
    let request: SearchRequest = serde_json::from_str(json_str).unwrap();
    assert!(request.query.is_some());
    assert_eq!(request.size, Some(10));
    assert_eq!(request.from, Some(0));
}