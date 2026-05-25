use serde::{Deserialize, Serialize};
use std::collections::HashMap;



#[derive(Debug, Serialize, Deserialize)]
pub struct Document {
    #[serde(flatten)]
    pub fields: HashMap<String, serde_json::Value>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SearchRequest {
    pub query: Option<Query>,
    pub size: Option<u32>,
    pub from: Option<u32>,
    pub knn: Option<KnnQuery>,
    // 新增字段，支持客户端请求格式
    pub start: Option<i64>,
    pub end: Option<i64>,
    pub limit: Option<u32>,
    pub sort: Option<Vec<SortField>>,
    pub format: Option<String>,
    pub need_total: Option<bool>,
    pub use_search_after: Option<bool>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SortField {
    pub field: String,
    pub direction: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Query {
    pub match_all: Option<HashMap<String, String>>,
    #[serde(rename = "match")]
    pub match_query: Option<HashMap<String, serde_json::Value>>,
    pub term: Option<HashMap<String, serde_json::Value>>,
    pub range: Option<HashMap<String, serde_json::Value>>,
    pub knn: Option<HashMap<String, KnnVectorQuery>>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct KnnQuery {
    pub field: String,
    pub query_vector: Vec<f32>,
    pub k: u32,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct KnnVectorQuery {
    pub vector: Vec<f32>,
    pub k: u32,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Hit {
    pub index: String,
    pub id: String,
    pub score: Option<f32>,
    #[serde(rename = "_source")]
    pub source: Document,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct IndexStats {
    pub docs: DocStats,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DocStats {
    pub count: u64,
    pub deleted: u64,
}