//use actix_cors::Cors;
use actix_web::{web, App, HttpServer};
use clap::Parser;
use std::sync::Arc;

mod api;
mod models;
mod storage;
#[cfg(test)]
mod tests;

use api::*;
use storage::LanceStorage;

/// Lance Server 命令行参数
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// 服务器监听的 IP 地址
    #[arg(short, long, default_value = "127.0.0.1")]
    host: String,
    
    /// 服务器监听的端口
    #[arg(short, long, default_value = "9200")]
    port: String,
    
    /// 数据存储路径
    #[arg(short, long, default_value = "data/lance")]
    data_path: String,
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    // 解析命令行参数
    let args = Args::parse();
    
    println!("开始初始化 LanceStorage...");
    let storage = Arc::new(LanceStorage::new(&args.data_path).await);
    
    let address = format!("{}:{}", args.host, args.port);
    println!("启动 Lance RESTful 服务器，地址: {}", address);
    
    HttpServer::new(move || {
        //let cors = Cors::default()
        //    .allow_any_origin()
        //    .allow_any_method()
        //    .allow_any_header()
        //    .max_age(3600);
        
        App::new()
        //    .wrap(cors)
            .app_data(web::Data::new(storage.clone()))
            // 注册所有API路由
            .configure(index::config)
    })
    .bind(address)?
    .run()
    .await
}