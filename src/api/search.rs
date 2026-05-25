use actix_web::{web, HttpResponse, Result as ActixResult};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;

use crate::models::SearchRequest;
use crate::storage::LanceStorage;



pub async fn search(
    index: web::Path<String>,
    req: Option<web::Json<SearchRequest>>,
    web::Query(query_params): web::Query<HashMap<String, String>>,
    storage: web::Data<Arc<LanceStorage>>,
) -> ActixResult<HttpResponse> {
    let index_name = index.into_inner();
    println!("search called: index={}", index_name);
    println!("Query params: {:?}", query_params);
    
    let storage = storage.get_ref();
    
    // 检查索引是否存在
    println!("Checking if index exists: {}", index_name);
    let _dataset_arc = storage.get_dataset(&index_name).await.map_err(|e| {
        actix_web::error::InternalError::new(
            e,
            actix_web::http::StatusCode::NOT_FOUND
        )
    })?;
    
    // 获取dataset统计信息
    println!("Getting dataset stats for index: {}", index_name);
    let (total_count, _) = match storage.get_dataset_stats(&index_name).await {
        Ok(stats) => stats,
        Err(e) => {
            let response = json!({
                "error": {
                    "type": "search_phase_execution_exception",
                    "reason": e
                },
                "status": 500
            });
            return Ok(HttpResponse::InternalServerError().json(response));
        }
    };
    
    // 处理查询
    println!("Processing search query");
    let (size, from) = if let Some(ref req) = req {
        println!("Using request body parameters");
        // 优先使用 limit 字段，如果存在的话
        let effective_size = req.limit.or(req.size).unwrap_or(10);
        (effective_size, req.from.unwrap_or(0))
    } else {
        // 从查询参数中解析
        println!("Using URL query parameters");
        let size = query_params.get("size").and_then(|s| s.parse().ok()).unwrap_or(10);
        let from = query_params.get("from").and_then(|f| f.parse().ok()).unwrap_or(0);
        (size, from)
    };
    
    println!("Search parameters: size={}, from={}", size, from);
    
    // 执行搜索
    let search_results = if let Some(req) = req {
        println!("Request body provided: {:?}", req);
        // 检查是否是 KNN 向量搜索 (顶层 knn 字段)
        if let Some(knn_query) = &req.knn {
            println!("Executing vector search from top-level knn field");
            storage.search_vector(
                &index_name,
                &knn_query.query_vector,
                &knn_query.field,
                size as usize,
                from as usize
            ).await
        } 
        // 检查是否是文本搜索
        else if let Some(query) = &req.query {
            println!("Executing text search: {:?}", query);
            // 处理 knn 查询 (OpenSearch 风格)
            if let Some(knn_query) = &query.knn {
                println!("Executing vector search from OpenSearch-style knn field");
                // 假设只有一个字段
                if let Some((field, knn_params)) = knn_query.iter().next() {
                    storage.search_vector(
                        &index_name,
                        &knn_params.vector,
                        field,
                        size as usize,
                        from as usize
                    ).await
                } else {
                    println!("KNN query has no fields");
                    Err("KNN query must have at least one field".to_string())
                }
            }
            // 处理 match 查询
            else if let Some(match_query) = &query.match_query {
                println!("Executing match query: {:?}", match_query);
                // 假设只有一个字段
                if let Some((field, value)) = match_query.iter().next() {
                    if let Some(query_str) = value.as_str() {
                        storage.search_full_text(
                            &index_name,
                            query_str,
                            field,
                            size as usize,
                            from as usize
                        ).await
                    } else {
                        println!("Match query value is not a string: {:?}", value);
                        Err("Match query value must be a string".to_string())
                    }
                } else {
                    println!("Match query has no fields");
                    Err("Match query must have at least one field".to_string())
                }
            }
            // 处理 term 查询
            else if let Some(term_query) = &query.term {
                println!("Executing term query: {:?}", term_query);
                // 假设只有一个字段
                if let Some((field, value)) = term_query.iter().next() {
                    if let Some(query_str) = value.as_str() {
                        storage.search_full_text(
                            &index_name,
                            query_str,
                            field,
                            size as usize,
                            from as usize
                        ).await
                    } else {
                        println!("Term query value is not a string: {:?}", value);
                        Err("Term query value must be a string".to_string())
                    }
                } else {
                    println!("Term query has no fields");
                    Err("Term query must have at least one field".to_string())
                }
            }
            // 处理 range 查询
            else if let Some(range_query) = &query.range {
                println!("Executing range query: {:?}", range_query);
                // 假设只有一个字段
                if let Some((field, range_params)) = range_query.iter().next() {
                    println!("Range query field: {}, params: {:?}", field, range_params);
                    // 简化处理，直接返回所有文档
                    // 这里使用 search_full_text 并查询一个空字符串，这样会匹配所有文档
                    // 使用 _id 字段作为默认字段，因为它是必有的
                    storage.search_full_text(
                        &index_name,
                        "",
                        "_id",
                        size as usize,
                        from as usize
                    ).await
                } else {
                    println!("Range query has no fields");
                    Err("Range query must have at least one field".to_string())
                }
            }
            // 处理 match_all 查询
            else if query.match_all.is_some() {
                println!("Executing match_all query");
                // 对于 match_all，返回所有文档
                // 这里使用 search_full_text 并查询一个空字符串，这样会匹配所有文档
                // 使用 _id 字段作为默认字段，因为它是必有的
                storage.search_full_text(
                    &index_name,
                    "",
                    "_id", // 使用 _id 字段作为默认字段，因为它是必有的
                    size as usize,
                    from as usize
                ).await
            }
            else {
                println!("Unsupported query type: {:?}", query);
                Err("Unsupported query type".to_string())
            }
        }
        // 无查询，但有其他参数（如 start、end、limit 等），使用 match_all 查询
        else if req.start.is_some() || req.end.is_some() || req.limit.is_some() || req.sort.is_some() {
            println!("Executing match_all query for client request format");
            // 使用 search_full_text 并查询一个空字符串，这样会匹配所有文档
            // 使用 _id 字段作为默认字段，因为它是必有的
            storage.search_full_text(
                &index_name,
                "",
                "_id", // 使用 _id 字段作为默认字段，因为它是必有的
                size as usize,
                from as usize
            ).await
        }
        // 无查询，返回空结果
        else {
            println!("No query provided");
            Ok(vec![])
        }
    } else {
        // 无请求体，但有 URL 查询参数，执行默认的 match_all 查询
        println!("No request body provided, executing default match_all query");
        // 使用 search_full_text 并查询一个空字符串，这样会匹配所有文档
        // 使用 _id 字段作为默认字段，因为它是必有的
        storage.search_full_text(
            &index_name,
            "",
            "_id",
            size as usize,
            from as usize
        ).await
    };
    
    // 处理搜索结果
    let response = match search_results {
        Ok(results) => {
            // 构建 hits
            let hits: Vec<serde_json::Value> = results.iter().map(|result| {
                // 尝试从结果中获取 _id 字段
                let doc_id = result.get("_id").and_then(|v| v.as_str()).unwrap_or("");
                
                json!({
                    "_index": index_name,
                    "_id": doc_id,
                    "_score": result.get("score").unwrap_or(&serde_json::json!(1.0)),
                    "_source": result
                })
            }).collect();
            
            json!({
                "took": 10,
                "timed_out": false,
                "shards": {
                    "total": 1,
                    "successful": 1,
                    "failed": 0
                },
                "hits": {
                    "total": {
                        "value": results.len(),
                        "relation": "eq"
                    },
                    "max_score": results.first().and_then(|r| r.get("score").and_then(|s| s.as_f64())).unwrap_or(1.0),
                    "hits": hits
                }
            })
        },
        Err(e) => {
            json!({
                "error": {
                    "type": "illegal_argument_exception",
                    "reason": e
                },
                "status": 400
            })
        }
    };
    
    // 检查是否是错误响应
    if let Some(status) = response.get("status") {
        if let Some(status_code) = status.as_u64() {
            if status_code == 400 {
                println!("search completed with 400 error: index={}, error={}", index_name, response.get("error").unwrap_or(&serde_json::json!("")));
                return Ok(HttpResponse::BadRequest().json(response));
            }
        }
    }
    
    println!("search completed: index={}, found {} documents, returned {}", index_name, total_count, response["hits"]["total"]["value"]);
    Ok(HttpResponse::Ok().json(response))
}

pub async fn count(
    index: web::Path<String>,
    _req: Option<web::Json<SearchRequest>>,
    storage: web::Data<Arc<LanceStorage>>,
) -> ActixResult<HttpResponse> {
    println!("COUNT ENDPOINT: Received request");
    let index_name = index.into_inner();
    println!("COUNT ENDPOINT: index={}", index_name);
    
    let storage = storage.get_ref();
    
    // 检查索引是否存在
    println!("COUNT ENDPOINT: Checking if index exists: {}", index_name);
    let _dataset_arc = storage.get_dataset(&index_name).await.map_err(|e| {
        actix_web::error::InternalError::new(
            e,
            actix_web::http::StatusCode::NOT_FOUND
        )
    })?;
    
    // 获取dataset统计信息
    println!("COUNT ENDPOINT: Getting dataset stats for count: {}", index_name);
    let (total_count, _) = match storage.get_dataset_stats(&index_name).await {
        Ok(stats) => {
            println!("COUNT ENDPOINT: Got stats: count={}", stats.0);
            stats
        },
        Err(e) => {
            println!("COUNT ENDPOINT: Error getting stats: {}", e);
            let response = json!({
                "error": {
                    "type": "search_phase_execution_exception",
                    "reason": e
                },
                "status": 500
            });
            return Ok(HttpResponse::InternalServerError().json(response));
        }
    };
    
    // 构建响应
    let response = json!({
        "count": total_count,
        "_shards": {
            "total": 1,
            "successful": 1,
            "failed": 0
        }
    });
    
    println!("COUNT ENDPOINT: Completed: index={}, count={}", index_name, total_count);
    Ok(HttpResponse::Ok().json(response))
}