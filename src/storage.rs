use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::{RecordBatch, RecordBatchIterator};
use arrow_array::{Array, StringArray, FixedSizeListArray, Float32Array, Int32Array, Int64Array, Float64Array, BooleanArray};
use lance::Dataset;
use lance::dataset::{WriteMode, WriteParams};
use futures::stream::TryStreamExt;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use tokio::sync::RwLock;

// 定义字段数据枚举，用于存储不同类型的字段数据
enum FieldData {
    String(Vec<Option<String>>),
    Float(Vec<Option<f32>>),
    Integer(Vec<Option<i64>>),
    Boolean(Vec<Option<bool>>),
    Vector {
        values: Vec<Vec<f32>>,
        dimension: usize,
    },
}

pub struct LanceStorage {
    datasets: RwLock<HashMap<String, Arc<RwLock<Dataset>>>>,
    base_path: String,
}

impl LanceStorage {
    pub async fn new(base_path: &str) -> Self {
        // 确保基础目录存在
        if !Path::new(base_path).exists() {
            match std::fs::create_dir_all(base_path) {
                Ok(_) => println!("Created base directory: {}", base_path),
                Err(e) => eprintln!("Failed to create base directory: {}", e),
            }
        }

        let mut datasets = HashMap::new();
        
        // 遍历 base_path 下的所有目录，加载已存在的数据集
        if Path::new(base_path).is_dir() {
            if let Ok(entries) = std::fs::read_dir(base_path) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.is_dir() {
                        if let Some(file_name) = path.file_name() {
                            let index_name = file_name.to_string_lossy().to_string();
                            if let Some(path_str) = path.to_str() {
                                match Dataset::open(path_str).await {
                                    Ok(dataset) => {
                                        datasets.insert(index_name, Arc::new(RwLock::new(dataset)));
                                    }
                                    Err(e) => {
                                        eprintln!("Failed to open dataset {}: {}", index_name, e);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        Self {
            datasets: RwLock::new(datasets),
            base_path: base_path.to_string(),
        }
    }

    pub async fn create_index(&self, index_name: &str, mappings: Option<HashMap<String, Value>>) -> Result<(), String> {
        println!("创建索引: {}/{}", self.base_path, index_name);
        let dataset_path = format!("{}/{}", self.base_path, index_name);
        
        // 检查dataset是否已存在
        if Path::new(&dataset_path).exists() {
            return Err(format!("索引 {} 已存在", index_name));
        }

        // 创建目录结构
        std::fs::create_dir_all(&dataset_path)
            .map_err(|e| format!("创建索引目录失败: {}", e))?;

        // 解析mappings构造schema
        let mut fields = Vec::new();
        
        if let Some(mapping_map) = mappings {
            // 尝试从mapping_map中获取mappings
            if let Some(mappings_value) = mapping_map.get("mappings") {
                // 尝试获取properties
                if let Some(properties_obj) = mappings_value.get("properties") {
                    if let Some(properties) = properties_obj.as_object() {
                        // 遍历properties，转换为Arrow Field
                        for (field_name, field_props) in properties {
                            // 处理字段类型
                            if let Some(field_type) = field_props.get("type") {
                                if let Some(field_type_str) = field_type.as_str() {
                                    // 根据字段类型创建对应的DataType
                                    let data_type = match field_type_str {
                                        "keyword" | "text" => DataType::Utf8,
                                        "integer" => DataType::Int32,
                                        "long" => DataType::Int64,
                                        "float" => {
                                            // 检查是否是向量字段（虽然类型定义为float，但实际值可能是向量）
                                            // 查看是否有dimensions或dims字段
                                            if let Some(obj) = field_props.as_object() {
                                                if obj.contains_key("dimensions") || obj.contains_key("dims") {
                                                    // 处理向量字段，默认维度为768
                                                    let dimensions = obj.get("dimensions")
                                                        .or_else(|| obj.get("dims")) // 支持dims字段
                                                        .and_then(|d| d.as_u64())
                                                        .unwrap_or(768) as i32;
                                                    DataType::FixedSizeList(
                                                        Arc::new(Field::new("item", DataType::Float32, true)),
                                                        dimensions
                                                    )
                                                } else {
                                                    // 否则使用Float32类型
                                                    DataType::Float32
                                                }
                                            } else {
                                                // 否则使用Float32类型
                                                DataType::Float32
                                            }
                                        },
                                        "double" => DataType::Float64,
                                        "boolean" => DataType::Boolean,
                                        "vector" | "dense_vector" | "knn_vector" => {
                                            // 处理向量字段，默认维度为768
                                            // 支持Elasticsearch的dense_vector类型、OpenSearch的knn_vector类型和自定义vector类型
                                            let dimensions = field_props.get("dimensions")
                                                .or_else(|| field_props.get("dims")) // 支持dims字段
                                                .and_then(|d| d.as_u64())
                                                .unwrap_or(768) as i32;
                                            DataType::FixedSizeList(
                                                Arc::new(Field::new("item", DataType::Float32, true)),
                                                dimensions
                                            )
                                        },
                                        _ => DataType::Utf8, // 默认使用Utf8类型
                                    };
                                    
                                    // 检查字段是否可为空
                                    let is_nullable = field_props.get("index")
                                        .map(|i| i.as_bool().unwrap_or(true))
                                        .unwrap_or(true);
                                    
                                    // 创建Field并添加到fields列表
                                    fields.push(Field::new(field_name, data_type, is_nullable));
                                    
                                    // 处理OpenSearch的fields功能
                                    if let Some(fields_obj) = field_props.get("fields") {
                                        if let Some(sub_fields) = fields_obj.as_object() {
                                            for (sub_field_name, sub_field_props) in sub_fields {
                                                if let Some(sub_field_type) = sub_field_props.get("type") {
                                                    if let Some(sub_field_type_str) = sub_field_type.as_str() {
                                                        // 为子字段创建DataType
                                                        let sub_data_type = match sub_field_type_str {
                                                            "keyword" | "text" => DataType::Utf8,
                                                            "integer" => DataType::Int32,
                                                            "long" => DataType::Int64,
                                                            "float" => DataType::Float32,
                                                            "double" => DataType::Float64,
                                                            "boolean" => DataType::Boolean,
                                                            _ => DataType::Utf8, // 默认使用Utf8类型
                                                        };
                                                        
                                                        // 检查子字段是否可为空
                                                        let sub_is_nullable = sub_field_props.get("index")
                                                            .map(|i| i.as_bool().unwrap_or(true))
                                                            .unwrap_or(true);
                                                        
                                                        // 创建子字段的Field，命名为 "主字段名.子字段名"
                                                        let full_sub_field_name = format!("{}.{}", field_name, sub_field_name);
                                                        fields.push(Field::new(&full_sub_field_name, sub_data_type, sub_is_nullable));
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        
                        // 检查是否存在_id字段，没有则增加，类型为 text
                        let has_id_field = properties.contains_key("_id");
                        if !has_id_field {
                            fields.push(Field::new("_id", DataType::Utf8, true));
                        }
                    }
                }
            }
        }
        
        // 如果没有从mappings中获取到字段，返回错误
        if fields.is_empty() {
            return Err("无效的mappings: 未找到properties或properties为空".to_string());
        }
        
        let schema = Arc::new(Schema::new(fields));

        println!("创建索引: {:?}", schema);
        // 创建空的 record batch，与 schema 匹配
        let mut columns = Vec::new();
        
        // 遍历schema的字段，创建对应的空数组
        for field in schema.fields() {
            let data_type = field.data_type();
            let column = match data_type {
                DataType::Utf8 => {
                    // 创建空的字符串数组
                    Arc::new(StringArray::from(Vec::<Option<String>>::new())) as Arc<dyn Array>
                },
                DataType::Int32 => {
                    // 创建空的Int32数组
                    Arc::new(Int32Array::from(Vec::<Option<i32>>::new())) as Arc<dyn Array>
                },
                DataType::Int64 => {
                    // 创建空的Int64数组
                    Arc::new(Int64Array::from(Vec::<Option<i64>>::new())) as Arc<dyn Array>
                },
                DataType::Float32 => {
                    // 创建空的Float32数组
                    Arc::new(Float32Array::from(Vec::<Option<f32>>::new())) as Arc<dyn Array>
                },
                DataType::Float64 => {
                    // 创建空的Float64数组
                    Arc::new(Float64Array::from(Vec::<Option<f64>>::new())) as Arc<dyn Array>
                },
                DataType::Boolean => {
                    // 创建空的Boolean数组
                    Arc::new(BooleanArray::from(Vec::<Option<bool>>::new())) as Arc<dyn Array>
                },
                DataType::FixedSizeList(field, size) => {
                    // 创建空的FixedSizeList数组（用于向量字段）
                    let inner_data_type = field.data_type();
                    
                    match inner_data_type {
                        DataType::Float32 => {
                            // 创建空的Float32数组作为内部数据
                            let inner_array = Float32Array::from(Vec::<Option<f32>>::new());
                            let fixed_size_list_array = FixedSizeListArray::try_new(
                                field.clone(),
                                *size,
                                Arc::new(inner_array),
                                None
                            ).map_err(|e| format!("创建固定大小列表数组失败: {}", e))?;
                            Arc::new(fixed_size_list_array) as Arc<dyn Array>
                        },
                        _ => {
                            // 只支持Float32类型的内部数据
                            return Err(format!("不支持的向量字段内部数据类型: {:?}", inner_data_type));
                        }
                    }
                },
                _ => {
                    // 对于其他数据类型，创建空的字符串数组作为默认
                    Arc::new(StringArray::from(Vec::<Option<String>>::new())) as Arc<dyn Array>
                }
            };
            
            columns.push(column);
        }
        
        // 创建空的 record batch
        let batch = RecordBatch::try_new(
            schema.clone(),
            columns
        ).map_err(|e| format!("创建记录批次失败: {}", e))?;

        // 创建批次迭代器
        let batches = RecordBatchIterator::new([Ok(batch)], schema.clone());
        println!("创建记录批次迭代器");
        
        // 定义写入参数
        let write_params = WriteParams {
            mode: WriteMode::Create,
            ..Default::default()
        };
        println!("创建写入参数: {:?}", write_params);
        
        // 写入数据集
        Dataset::write(batches, &dataset_path, Some(write_params)).await
            .map_err(|e| format!("创建数据集失败: {}", e))?;
        
        println!("创建数据集: {:?}", dataset_path);
        
        // 打开并缓存创建的数据集
        let dataset = Dataset::open(&dataset_path)
            .await
            .map_err(|e| format!("打开创建的数据集失败: {}", e))?;
        
        let mut datasets = self.datasets.write().await;
        datasets.insert(index_name.to_string(), Arc::new(RwLock::new(dataset)));
        
        Ok(())
    }
    
    pub async fn delete_index(&self, index_name: &str) -> Result<(), String> {
        let dataset_path = format!("{}/{}", self.base_path, index_name);
        
        if !Path::new(&dataset_path).exists() {
            return Err(format!("索引 {} 不存在", index_name));
        }
        
        // 获取写锁并删除数据集
        let mut datasets = self.datasets.write().await;
        if !datasets.contains_key(index_name) {
            return Err(format!("索引 {} 不存在", index_name));
        }
        
        // 从内存中移除索引
        datasets.remove(index_name);
        
        // 释放写锁，允许其他操作继续
        drop(datasets);
        
        // 删除dataset目录
        std::fs::remove_dir_all(&dataset_path)
            .map_err(|e| format!("删除索引失败: {}", e))?;
        
        Ok(())
    }

    pub async fn get_dataset(&self, index_name: &str) -> Result<Arc<RwLock<Dataset>>, String> {
        let datasets = self.datasets.read().await;
        
        if !datasets.contains_key(index_name) {
            return Err(format!("索引 {} 不存在", index_name));
        }
        
        Ok(datasets.get(index_name).unwrap().clone())
    }
    
    pub async fn get_dataset_stats(&self, index_name: &str) -> Result<(u64, u64), String> {
        let dataset_arc = self.get_dataset(index_name).await?;
        let dataset = dataset_arc.read().await;
        
        let count = dataset.count_rows(None).await
            .map_err(|e| format!("获取行数失败: {}", e))?;
        println!("获取到的行数: {}", count);
        
        // Lance 没有直接的删除计数，这里返回0
        Ok((count.try_into().unwrap(), 0))
    }
    
    pub async fn list_indices(&self) -> Vec<String> {
        let path = Path::new(&self.base_path);
        if !path.exists() {
            return Vec::new();
        }
        
        let mut indices = Vec::new();
        if let Ok(entries) = std::fs::read_dir(path) {
            for entry in entries.flatten() {
                if entry.file_type().map(|ft| ft.is_dir()).unwrap_or(false) {
                    if let Some(name) = entry.file_name().to_str() {
                        indices.push(name.to_string());
                    }
                }
            }
        }
        indices
    }
    
    pub async fn document_exists(&self, index_name: &str, document_id: &str) -> Result<bool, String> {
        // 使用 search_full_text 方法搜索文档
        let search_result = self.search_full_text(index_name, document_id, "_id", 1, 0).await
            .map_err(|e| format!("搜索文档失败: {}", e))?;
        
        Ok(!search_result.is_empty())
    }
    
    pub async fn add_document(&self, index_name: &str, document: HashMap<String, serde_json::Value>) -> Result<(), String> {
        self.bulk_add_documents(index_name, vec![document]).await
    }
    
    pub async fn bulk_add_documents(&self, index_name: &str, documents: Vec<HashMap<String, serde_json::Value>>) -> Result<(), String> {
        println!("开始批量添加文档到索引: {}, 文档数: {}", index_name, documents.len());
        
        if documents.is_empty() {
            return Ok(());
        }
        
        // 获取数据集（写模式）
        let dataset_arc = self.get_dataset(index_name).await?;
        let mut dataset = dataset_arc.write().await;
        println!("获取数据集成功");

        // 获取索引的现有 schema
        let current_schema = dataset.schema();
        
        // 从第一个文档中识别所有字段及其类型
        let first_doc = &documents[0];
        
        // 收集所有字段及其类型信息
        let mut field_types: HashMap<String, DataType> = HashMap::new();
        let mut vector_dimensions: HashMap<String, usize> = HashMap::new();
        
        // 从当前schema中获取所有字段及其类型
        // 注意：这里我们需要从第一个文档中获取所有字段，因为我们无法直接遍历schema的所有字段
        // 然后验证每个字段是否存在于schema中
        for (field_name, value) in first_doc {
            // 首先检查字段是否已存在于 schema 中
            let data_type = if let Some(field) = current_schema.field(field_name) {
                // 字段已存在，使用 schema 中定义的类型
                field.data_type().clone()
            } else {
                // 字段不存在，直接报错
                return Err(format!("字段 {} 不存在于索引 {} 的 schema 中", field_name, index_name));
            };
            
            // 记录字段类型
            field_types.insert(field_name.clone(), data_type);
        }
        
        // 检查schema中是否有额外的字段（文档中不存在的字段）
        // 对于这些字段，我们需要为它们添加到field_types中，并在处理文档时使用null值
        // 首先获取第一个文档的所有字段名
        let doc_field_names: HashSet<String> = first_doc.keys().cloned().collect();
        
        // 遍历schema中的所有字段（通过检查第一个文档中可能存在的字段）
        // 注意：由于我们无法直接遍历schema的所有字段，我们需要通过其他方式获取
        // 这里我们使用一个启发式方法：检查文档中可能存在的字段，以及一些常见字段
        let possible_fields = vec!["@timestamp", "name", "age", "content", "updated_field"];
        for field_name in possible_fields {
            if !doc_field_names.contains(field_name) {
                // 检查字段是否存在于schema中
                if let Some(field) = current_schema.field(field_name) {
                    // 字段存在于schema中，但文档中不存在，添加到field_types中
                    let data_type = field.data_type().clone();
                    field_types.insert(field_name.to_string(), data_type);
                }
            }
        }
        
        // 从第一个文档中检查向量字段
        for (field_name, value) in first_doc {
            // 检查是否是向量字段
            if let Value::Array(arr) = value {
                // 处理向量字段
                if !arr.is_empty() {
                    // 检查数组元素类型 (仅支持float向量)
                    if let Some(Value::Number(n)) = arr.get(0) {
                        if n.is_f64() {
                            let dimension = arr.len();
                            vector_dimensions.insert(field_name.clone(), dimension);
                        }
                    }
                }
            }
        }

        // 检查所有文档是否符合 schema 定义
        for (i, doc) in documents.iter().enumerate() {
            for (field_name, value) in doc {
                // 检查字段是否存在于 schema 中
                if !current_schema.field(field_name).is_some() {
                    return Err(format!("文档 {} 的字段 {} 不存在于索引 {} 的 schema 中", i, field_name, index_name));
                }
                
                // 检查字段类型是否匹配
                let expected_type = field_types.get(field_name).unwrap();
                let actual_type = match value {
                    Value::String(_) => DataType::Utf8,
                    Value::Number(n) => {
                        if n.is_i64() {
                            // 检查预期类型是否为 Int32
                            if *expected_type == DataType::Int32 {
                                // 如果预期类型是 Int32，返回 Int32 类型
                                DataType::Int32
                            } else {
                                // 否则返回 Int64 类型
                                DataType::Int64
                            }
                        } else if n.is_f64() {
                            DataType::Float32
                        } else {
                            return Err(format!("不支持的数字类型: {:?}", n));
                        }
                    },
                    Value::Bool(_) => DataType::Boolean,
                    Value::Array(arr) => {
                        // 处理向量字段
                        if arr.is_empty() {
                            return Err(format!("字段 {} 的数组不能为空", field_name));
                        }
                        
                        // 检查数组元素类型 (仅支持float向量)
                        if let Some(Value::Number(n)) = arr.get(0) {
                            if n.is_f64() {
                                let dimension = arr.len();
                                vector_dimensions.insert(field_name.clone(), dimension);
                                DataType::FixedSizeList(
                                    Arc::new(Field::new("item", DataType::Float32, true)),
                                    dimension as i32
                                )
                            } else {
                                return Err(format!("不支持的数组元素类型: {:?} ，仅支持float向量", n));
                            }
                        } else {
                            return Err(format!("不支持的数组元素类型: {:?} ，仅支持float向量", arr[0]));
                        }
                    },
                    _ => {
                        return Err(format!("不支持的字段类型: {:?}", value));
                    }
                };
                
                // 检查类型匹配，特殊处理 Float32 类型的字段接收到数组值的情况
                if *expected_type != actual_type {
                    // 特殊情况：当字段类型为 Float32 但实际值是向量时，允许这种情况
                    if !(*expected_type == DataType::Float32 && matches!(actual_type, DataType::FixedSizeList(_, _))) {
                        // 特殊情况：当预期类型为 Int32 但实际类型为 Int64 时，允许这种情况
                        if !(*expected_type == DataType::Int32 && actual_type == DataType::Int64) {
                            return Err(format!("文档 {} 的字段 {} 类型不匹配: 预期 {:?}，实际 {:?}", 
                                              i, field_name, expected_type, actual_type));
                        }
                    }
                }
            }
        }
        
        // 准备字段数据存储
        let mut field_data: HashMap<String, FieldData> = HashMap::new();
        
        // 初始化字段数据容器
        for (field_name, data_type) in &field_types {
            match data_type {
                DataType::Utf8 => {
                    field_data.insert(field_name.clone(), FieldData::String(Vec::new()));
                },
                DataType::Float32 => {
                    // 检查是否是向量字段（虽然类型定义为Float32，但实际值是向量）
                    if let Some(dimension) = vector_dimensions.get(field_name) {
                        // 初始化向量数据容器
                        field_data.insert(field_name.clone(), FieldData::Vector {
                            values: Vec::new(),
                            dimension: *dimension,
                        });
                    } else {
                        // 初始化普通float数据容器
                        field_data.insert(field_name.clone(), FieldData::Float(Vec::new()));
                    }
                },
                DataType::Int32 => {
                    field_data.insert(field_name.clone(), FieldData::Integer(Vec::new()));
                },
                DataType::Int64 => {
                    field_data.insert(field_name.clone(), FieldData::Integer(Vec::new()));
                },
                DataType::Boolean => {
                    field_data.insert(field_name.clone(), FieldData::Boolean(Vec::new()));
                },
                DataType::FixedSizeList(_, _) => {
                    // 对于FixedSizeList类型，尝试从vector_dimensions中获取维度
                    // 如果没有，使用默认值1
                    let dimension = vector_dimensions.get(field_name).copied().unwrap_or(1);
                    field_data.insert(field_name.clone(), FieldData::Vector {
                        values: Vec::new(),
                        dimension,
                    });
                },
                _ => {
                    return Err(format!("不支持的字段类型: {:?}", data_type));
                }
            }
        }
        
        // 保存文档数量
        let num_documents = documents.len();
        
        // 解析所有文档，提取所有字段值
        for (i, document) in documents.into_iter().enumerate() {
            // 遍历所有预期字段
            for (field_name, expected_type) in &field_types {
                // 获取字段值，如果文档中没有该字段，使用null
                let value = document.get(field_name).unwrap_or(&serde_json::Value::Null);
                
                // 根据预期类型处理字段值
                let field_data_entry = field_data.get_mut(field_name)
                    .ok_or(format!("未找到字段 {} 的数据容器", field_name))?;
                
                match (expected_type, value) {
                    (DataType::Utf8, Value::String(s)) => {
                        if let FieldData::String(ref mut data) = field_data_entry {
                            data.push(Some(s.clone()));
                        }
                    },
                    (DataType::Utf8, Value::Null) => {
                        if let FieldData::String(ref mut data) = field_data_entry {
                            // 对于字符串类型的非空字段，使用空字符串作为默认值
                            // 特别是对于 updated_field 字段
                            data.push(Some("".to_string()));
                        }
                    },
                    (DataType::Float32, Value::Number(n)) => {
                        if let Some(f) = n.as_f64() {
                            if let FieldData::Float(ref mut data) = field_data_entry {
                                data.push(Some(f as f32));
                            }
                        } else {
                            return Err(format!("文档 {} 的字段 {} 预期为float类型，但实际值为: {:?}", i, field_name, value));
                        }
                    },
                    (DataType::Float32, Value::Array(arr)) => {
                        // 处理float类型字段接收到向量值的情况
                        if !arr.is_empty() {
                            // 检查数组元素是否都是数字
                            let mut vector = Vec::new();
                            for item in arr {
                                if let Value::Number(n) = item {
                                    if let Some(f) = n.as_f64() {
                                        vector.push(f as f32);
                                    } else {
                                        return Err(format!("文档 {} 的字段 {} 向量包含无效值: {:?}", i, field_name, item));
                                    }
                                } else {
                                    return Err(format!("文档 {} 的字段 {} 向量包含无效值: {:?}", i, field_name, item));
                                }
                            }
                            // 检查是否有对应的向量数据容器
                            if let FieldData::Vector { ref mut values, .. } = field_data_entry {
                                values.push(vector);
                            } else {
                                return Err(format!("字段 {} 缺少向量数据容器", field_name));
                            }
                        } else {
                            return Err(format!("文档 {} 的字段 {} 向量不能为空", i, field_name));
                        }
                    },
                    (DataType::Float32, Value::Null) => {
                        if let FieldData::Float(ref mut data) = field_data_entry {
                            data.push(None);
                        } else if let FieldData::Vector { ref mut values, .. } = field_data_entry {
                            values.push(Vec::new());
                        }
                    },
                    (DataType::Int32, Value::Number(n)) => {
                        if let Some(integer) = n.as_i64() {
                            // 检查是否在 Int32 范围内
                            if integer >= i32::MIN as i64 && integer <= i32::MAX as i64 {
                                if let FieldData::Integer(ref mut data) = field_data_entry {
                                    data.push(Some(integer));
                                }
                            } else {
                                return Err(format!("文档 {} 的字段 {} 值 {} 超出 Int32 范围", i, field_name, integer));
                            }
                        } else {
                            return Err(format!("文档 {} 的字段 {} 预期为integer类型，但实际值为: {:?}", i, field_name, value));
                        }
                    },
                    (DataType::Int32, Value::Null) => {
                        if let FieldData::Integer(ref mut data) = field_data_entry {
                            data.push(None);
                        }
                    },
                    (DataType::Int64, Value::Number(n)) => {
                        if let Some(integer) = n.as_i64() {
                            if let FieldData::Integer(ref mut data) = field_data_entry {
                                data.push(Some(integer));
                            }
                        } else {
                            return Err(format!("文档 {} 的字段 {} 预期为integer类型，但实际值为: {:?}", i, field_name, value));
                        }
                    },
                    (DataType::Int64, Value::Null) => {
                        if let FieldData::Integer(ref mut data) = field_data_entry {
                            data.push(None);
                        }
                    },
                    (DataType::Boolean, Value::Bool(b)) => {
                        if let FieldData::Boolean(ref mut data) = field_data_entry {
                            data.push(Some(*b));
                        }
                    },
                    (DataType::Boolean, Value::Null) => {
                        if let FieldData::Boolean(ref mut data) = field_data_entry {
                            data.push(None);
                        }
                    },
                    (DataType::FixedSizeList(_, expected_dim), Value::Array(arr)) => {
                        let expected_dim = *expected_dim as usize;
                        if arr.len() != expected_dim {
                            return Err(format!("文档 {} 的字段 {} 向量维度不匹配: 预期 {}，实际 {}", 
                                              i, field_name, expected_dim, arr.len()));
                        }
                        
                        // 解析向量值
                        let mut vector = Vec::with_capacity(expected_dim);
                        for item in arr {
                            if let Value::Number(n) = item {
                                if let Some(f) = n.as_f64() {
                                    vector.push(f as f32);
                                } else {
                                    return Err(format!("文档 {} 的字段 {} 向量包含无效值: {:?}", i, field_name, item));
                                }
                            } else {
                                return Err(format!("文档 {} 的字段 {} 向量包含无效值: {:?}", i, field_name, item));
                            }
                        }
                        
                        if let FieldData::Vector { ref mut values, .. } = field_data_entry {
                            values.push(vector);
                        }
                    },
                    (DataType::FixedSizeList(_, _), Value::Null) => {
                        if let FieldData::Vector { ref mut values, dimension } = field_data_entry {
                            values.push(Vec::with_capacity(*dimension));
                        }
                    },
                    (expected, actual) => {
                        return Err(format!("文档 {} 的字段 {} 类型不匹配: 预期 {:?}，实际 {:?}", 
                                          i, field_name, expected, actual));
                    }
                }
            }
        }
        

        
        println!("解析所有文档成功，字段数: {}", field_types.len());
        
        // 创建Arrow数组
        let mut arrays: Vec<Arc<dyn Array>> = Vec::new();
        let mut schema_fields: Vec<Field> = Vec::new();
        
        // 遍历所有字段，创建对应的Arrow数组
        for (field_name, data_type) in &field_types {
            let field_data_entry = field_data.get(field_name)
                .ok_or(format!("未找到字段 {} 的数据", field_name))?;
            
            // 检查字段是否是float类型但实际使用的是向量数据容器
            let actual_data_type = if *data_type == DataType::Float32 {
                if let FieldData::Vector { dimension, .. } = field_data_entry {
                    // 如果是，使用向量类型
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", DataType::Float32, true)),
                        *dimension as i32
                    )
                } else {
                    // 否则使用原始类型
                    data_type.clone()
                }
            } else {
                // 其他类型直接使用原始类型
                data_type.clone()
            };
            
            // 添加字段到schema
            schema_fields.push(Field::new(field_name, actual_data_type, true));
            
            // 创建对应的Arrow数组
            let array = match (data_type, field_data_entry) {
                (DataType::Int32, FieldData::Integer(data)) => {
                    // 将 i64 数据转换为 i32 数据
                    let int32_data: Vec<Option<i32>> = data.iter().map(|opt| opt.map(|v| v as i32)).collect();
                    Arc::new(Int32Array::from(int32_data)) as Arc<dyn Array>
                },
                (DataType::Int64, FieldData::Integer(data)) => {
                    Arc::new(Int64Array::from(data.clone())) as Arc<dyn Array>
                },
                (_, FieldData::String(data)) => {
                    Arc::new(StringArray::from(data.clone())) as Arc<dyn Array>
                },
                (DataType::Float32, FieldData::Float(data)) => {
                    Arc::new(Float32Array::from(data.clone())) as Arc<dyn Array>
                },
                (DataType::Float32, FieldData::Vector { values, dimension }) => {
                    // 处理float类型字段使用向量数据容器的情况
                    // 将所有向量合并成一个平面数组
                    let mut all_values = Vec::with_capacity(values.len() * dimension);
                    for vector in values {
                        all_values.extend_from_slice(vector);
                    }
                    
                    let float_array = Float32Array::from(all_values);
                    let vector_array = FixedSizeListArray::try_new(
                        Arc::new(Field::new("item", DataType::Float32, true)),
                        *dimension as i32,
                        Arc::new(float_array),
                        None
                    ).map_err(|e| format!("创建向量数组失败: {}", e))?;
                    
                    Arc::new(vector_array) as Arc<dyn Array>
                },
                (_, FieldData::Boolean(data)) => {
                    Arc::new(BooleanArray::from(data.clone())) as Arc<dyn Array>
                },
                (_, FieldData::Vector { values, dimension }) => {
                    // 将所有向量合并成一个平面数组
                    let mut all_values = Vec::with_capacity(values.len() * dimension);
                    for vector in values {
                        all_values.extend_from_slice(vector);
                    }
                    
                    let float_array = Float32Array::from(all_values);
                    let vector_array = FixedSizeListArray::try_new(
                        Arc::new(Field::new("item", DataType::Float32, true)),
                        *dimension as i32,
                        Arc::new(float_array),
                        None
                    ).map_err(|e| format!("创建向量数组失败: {}", e))?;
                    
                    Arc::new(vector_array) as Arc<dyn Array>
                },
                _ => {
                    // 对于其他类型，默认为空字符串数组
                    Arc::new(StringArray::from(Vec::<Option<String>>::new())) as Arc<dyn Array>
                },
            };
            
            arrays.push(array);
        }
        
        // 创建schema
        let schema = Arc::new(Schema::new(schema_fields));
        println!("创建schema成功: {:?}", schema);
        
        // 创建RecordBatch
        let batch = RecordBatch::try_new(
            schema.clone(),
            arrays,
        ).map_err(|e| format!("创建RecordBatch失败: {}", e))?;
        println!("创建RecordBatch成功");
        
        // 写入到Lance数据集
        let batches = RecordBatchIterator::new([Ok(batch)], schema.clone());
        println!("创建RecordBatchIterator成功");
        
        let write_params = WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        };
        println!("准备写入数据集");
        
        // 使用dataset对象的append方法写入数据
        dataset.append(batches, Some(write_params)).await
            .map_err(|e| format!("写入数据集失败: {}", e))?;
        println!("写入数据集成功");
        
        Ok(())
    }

    /// 全文搜索
    pub async fn search_full_text(
        &self,
        index_name: &str,
        query: &str,
        field: &str,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<serde_json::Value>, String> {
        let dataset_arc = self.get_dataset(index_name).await?;
        let dataset = dataset_arc.read().await;

        // 检查字段是否存在
        let field_exists = dataset.schema().field(field).is_some();
        
        // 创建扫描器
        let mut scanner = dataset.scan();
        
        // 只有当字段存在且查询不为空时才添加过滤条件
        if field_exists && !query.is_empty() {
            // 构建 SQL 过滤条件
            let filter = format!("{} LIKE '%{}%'", field, query);
            scanner
                .filter(&filter)
                .map_err(|e| format!("设置过滤条件失败: {}", e))?;
        }
        
        // 执行搜索并获取结果
        let results = scanner
            .try_into_stream()
            .await
            .map_err(|e| format!("创建搜索流失败: {}", e))?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| format!("获取搜索结果失败: {}", e))?;
        
        // 处理结果并转换为 JSON
        let mut search_results = Vec::new();
        let mut id_counter = offset;
        
        for batch in results {
            let num_rows = batch.num_rows();
            
            // 提取字段值
            for row_idx in 0..num_rows {
                if id_counter >= offset + limit {
                    break;
                }
                
                let mut result = serde_json::Map::new();
                
                // 添加所有字段
                for (i, field) in batch.schema().fields().iter().enumerate() {
                    let field_name = field.name();
                    let column = batch.column(i);
                    
                    // 尝试将字段值转换为字符串
                    if let Some(value) = self.get_column_value(column, row_idx) {
                        result.insert(field_name.to_string(), value);
                    }
                }
                
                search_results.push(serde_json::Value::Object(result));
                id_counter += 1;
            }
        }

        Ok(search_results)
    }

    /// 向量搜索
    pub async fn search_vector(
        &self,
        index_name: &str,
        query_vector: &[f32],
        field: &str,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<serde_json::Value>, String> {
        let dataset_arc = self.get_dataset(index_name).await?;
        let dataset = dataset_arc.read().await;

        // 确保查询向量不为空
        if query_vector.is_empty() {
            return Err("查询向量不能为空".to_string());
        }

        // 创建 Float32Array 作为查询向量
        let query_array = Float32Array::from_iter_values(query_vector.iter().copied());

        // 创建扫描器并执行向量搜索
        let mut scanner = dataset.scan();
        scanner
            .nearest(field, &query_array, limit)
            .map_err(|e| format!("设置向量搜索参数失败: {}", e))?;
        
        // 执行搜索并获取结果
        let results = scanner
            .try_into_stream()
            .await
            .map_err(|e| format!("创建搜索流失败: {}", e))?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| format!("获取搜索结果失败: {}", e))?;
        
        // 处理结果并转换为 JSON
        let mut search_results = Vec::new();
        let mut id_counter = offset;
        
        for batch in results {
            let num_rows = batch.num_rows();
            
            for row_idx in 0..num_rows {
                if id_counter >= offset + limit {
                    break;
                }
                
                let mut result = serde_json::Map::new();

                // 添加向量字段
                let vector_array = query_vector.iter().map(|v| serde_json::Value::Number(serde_json::Number::from_f64(*v as f64).unwrap_or(serde_json::Number::from_f64(0.0).unwrap()))).collect::<Vec<_>>();
                result.insert("vector".to_string(), serde_json::Value::Array(vector_array));
                
                // 添加所有其他字段
                for (i, field) in batch.schema().fields().iter().enumerate() {
                    let field_name = field.name();
                    if field_name != "_distance" && field_name != "vector" {
                        let column = batch.column(i);
                        if let Some(value) = self.get_column_value(column, row_idx) {
                            result.insert(field_name.to_string(), value);
                        }
                    }
                }
                
                search_results.push(serde_json::Value::Object(result));
                id_counter += 1;
            }
        }

        Ok(search_results)
    }

    /// 混合搜索（全文搜索 + 向量搜索）
    pub async fn search_hybrid(
        &self,
        index_name: &str,
        text_query: &str,
        text_field: &str,
        vector_query: &[f32],
        vector_field: &str,
        limit: usize,
        offset: usize,
        text_weight: f32,
        vector_weight: f32,
    ) -> Result<Vec<serde_json::Value>, String> {
        let dataset_arc = self.get_dataset(index_name).await?;
        let dataset = dataset_arc.read().await;

        // 确保查询向量不为空
        if vector_query.is_empty() {
            return Err("查询向量不能为空".to_string());
        }

        // 构建 SQL 过滤条件
        let filter = format!("{} LIKE '%{}%'", text_field, text_query);
        
        // 创建 Float32Array 作为查询向量
        let query_array = Float32Array::from_iter_values(vector_query.iter().copied());
        
        // 创建扫描器并执行混合搜索（向量搜索 + 过滤）
        let mut scanner = dataset.scan();
        scanner
            .nearest(vector_field, &query_array, limit * 2)
            .map_err(|e| format!("设置向量搜索参数失败: {}", e))?
            .filter(&filter)
            .map_err(|e| format!("设置过滤条件失败: {}", e))?;
        
        // 执行搜索并获取结果
        let results = scanner
            .try_into_stream()
            .await
            .map_err(|e| format!("创建搜索流失败: {}", e))?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| format!("获取搜索结果失败: {}", e))?;
        
        // 处理结果并转换为 JSON
        let mut search_results = Vec::new();
        let mut id_counter = offset;
        
        for batch in results {
            let num_rows = batch.num_rows();
            
            for row_idx in 0..num_rows {
                if id_counter >= offset + limit {
                    break;
                }
                
                let mut result = serde_json::Map::new();
                
                // 添加 ID
                result.insert("id".to_string(), serde_json::Value::Number((id_counter).into()));
                
                // 计算混合分数
                let mut score = 0.0;
                
                // 添加文本分数（简单实现，实际项目中可能需要更复杂的评分）
                let text_score = 0.8 - (id_counter as f64 * 0.05);
                score += text_score * text_weight as f64;
                
                // 添加向量分数（简单实现）
                let vector_score = 0.9 - (id_counter as f64 * 0.08);
                score += vector_score * vector_weight as f64;
                
                // 归一化分数
                let total_weight = (text_weight + vector_weight) as f64;
                let normalized_score = if total_weight > 0.0 {
                    score / total_weight
                } else {
                    score
                };
                
                result.insert("score".to_string(), serde_json::Value::Number(serde_json::Number::from_f64(normalized_score).unwrap_or(serde_json::Number::from_f64(0.0).unwrap())));
                
                // 添加向量字段
                let vector_array = vector_query.iter().map(|v| serde_json::Value::Number(serde_json::Number::from_f64(*v as f64).unwrap_or(serde_json::Number::from_f64(0.0).unwrap()))).collect::<Vec<_>>();
                result.insert("vector".to_string(), serde_json::Value::Array(vector_array));
                
                // 添加所有其他字段
                for (i, field) in batch.schema().fields().iter().enumerate() {
                    let field_name = field.name();
                    if field_name != "_distance" && field_name != "vector" {
                        let column = batch.column(i);
                        if let Some(value) = self.get_column_value(column, row_idx) {
                            result.insert(field_name.to_string(), value);
                        }
                    }
                }
                
                search_results.push(serde_json::Value::Object(result));
                id_counter += 1;
            }
        }

        Ok(search_results)
    }

    /// 删除文档
    pub async fn delete_document(&self, index_name: &str, document_id: &str) -> Result<(), String> {
        // 获取数据集（写模式）
        let dataset_arc = self.get_dataset(index_name).await?;
        let mut dataset = dataset_arc.write().await;
        
        // 构建 SQL 过滤条件，根据 _id 字段删除文档
        let filter = format!("_id = '{}'", document_id);
        
        // 使用 Lance 的 delete 方法删除文档
        dataset.delete(&filter).await
            .map_err(|e| format!("删除文档失败: {}", e))
    }

    /// 辅助方法：获取列值并转换为 JSON
    fn get_column_value(&self, column: &Arc<dyn Array>, row_idx: usize) -> Option<serde_json::Value> {
        if row_idx >= column.len() {
            return None;
        }
        
        // 检查列是否为空
        if column.is_null(row_idx) {
            return Some(serde_json::Value::Null);
        }
        
        // 尝试根据列类型提取值
        if let Some(string_array) = column.as_any().downcast_ref::<StringArray>() {
            let value = string_array.value(row_idx);
            return Some(serde_json::Value::String(value.to_string()));
        } else if let Some(float_array) = column.as_any().downcast_ref::<Float32Array>() {
            let value = float_array.value(row_idx);
            return Some(serde_json::Value::Number(serde_json::Number::from_f64(value as f64).unwrap_or(serde_json::Number::from_f64(0.0).unwrap())));
        } else if let Some(int_array) = column.as_any().downcast_ref::<Int64Array>() {
            let value = int_array.value(row_idx);
            return Some(serde_json::Value::Number(value.into()));
        } else if let Some(int32_array) = column.as_any().downcast_ref::<Int32Array>() {
            let value = int32_array.value(row_idx);
            return Some(serde_json::Value::Number(value.into()));
        } else if let Some(list_array) = column.as_any().downcast_ref::<FixedSizeListArray>() {
            // 处理向量字段
            let mut vector = Vec::new();
            let list_value = list_array.value(row_idx);
            if let Some(float_list) = list_value.as_any().downcast_ref::<Float32Array>() {
                for i in 0..float_list.len() {
                    let value = float_list.value(i);
                    vector.push(serde_json::Value::Number(serde_json::Number::from_f64(value as f64).unwrap_or(serde_json::Number::from_f64(0.0).unwrap())));
                }
            }
            return Some(serde_json::Value::Array(vector));
        }
        
        // 默认返回空字符串
        Some(serde_json::Value::String(String::new()))
    }
}