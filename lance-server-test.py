import argparse
import os
import random
import requests
import sys
import time
import uuid
from elasticsearch import Elasticsearch
from elasticsearch.helpers import bulk

def main():
    """主函数，通过参数控制不同测试场景"""
    parser = argparse.ArgumentParser(description='Lance-Server测试脚本')
    parser.add_argument('--host', default='127.0.0.1',
                       help='Lance-Server主机地址（默认：127.0.0.1）')
    parser.add_argument('--port', type=int, default=9200,
                       help='Lance-Server端口（默认：9200）')
    parser.add_argument('--index-name', default='test_hybrid_search',
                       help='要操作的索引名（默认：test_hybrid_search）')
    parser.add_argument('--username', default='',
                       help='Lance-Server用户名（默认：空）')
    parser.add_argument('--password', default='',
                       help='Lance-Server密码（默认：空）')
    parser.add_argument('--use-ssl', default='0',
                       help='是否使用SSL连接（默认：0）')
    parser.add_argument('--verify-certs', default='0',
                       help='是否验证证书（默认：0）')
    parser.add_argument('--embedding-model', default='sentence-transformers/all-MiniLM-L6-v2', 
                       help='Embedding模型名称（默认：sentence-transformers/all-MiniLM-L6-v2）')
    parser.add_argument('--dataset-path', default='./dataset',
                       help='数据集路径（默认：./dataset）')
    parser.add_argument('--do-embedding', default='0',
                       help='是否生成Embedding（默认：0）')
    parser.add_argument('--debug', default='0',
                       help='是否调试模式（默认：0）')
    parser.add_argument('--mode', default='query',
                       help='模式（query或insert）（默认：query）')
    parser.add_argument('--batch-size', type=int, default=10000,
                       help='批量插入大小（默认：10000），设置过小会导致写入性能下降')
    parser.add_argument('--batch-num', type=int, default=10000,
                       help='批量插入次数（默认：10000），设置为0时使用默认值')
    parser.add_argument('--test-batch-size', type=int, default=0,
                       help='测试批量插入大小与默认大小的差距（默认：0），设置为0表示不测试')

    args = parser.parse_args()

    if args.debug == "1":
        print(f"连接Lance-Server: {args.host}:{args.port}")
        print(f"索引名: {args.index_name}")
        print(f"用户名: {args.username}")
        print(f"是否使用SSL: {args.use_ssl}")
        print(f"是否验证证书: {args.verify_certs}")
        print(f"是否生成Embedding: {args.do_embedding}")
        print(f"Embedding模型: {args.embedding_model}")
        print(f"数据集路径: {args.dataset_path}")
        print(f"批量大小: {args.batch_size}")

    try:
        # 创建Elasticsearch客户端
        if args.use_ssl == "1":
            # 使用HTTPS连接
            es_url = f"https://{args.host}:{args.port}"
        else:
            # 使用HTTP连接
            es_url = f"http://{args.host}:{args.port}"
        
        es_config = {
            'hosts': [es_url],
            'verify_certs': args.verify_certs == "1",
            'ssl_show_warn': args.use_ssl == "1",
            'request_timeout': 30  # 增加请求超时时间到30秒
        }
        
        # 只有在启用安全认证时才设置basic_auth
        # 当xpack.security.enabled=false时，应该跳过认证
        if args.username and args.password and args.username != "" and args.password != "":
            es_config['basic_auth'] = (args.username, args.password)
        
        print(f"Lance-Server配置: {es_config}")
        es = Elasticsearch(**es_config)
        
        # 检查连接
        if not es.ping():
            print("错误: 无法连接到Lance-Server")
            return 1
            
        if args.debug == "1":
            print("连接成功")

        if args.mode == "query":
            # 查询模式
            if not es.indices.exists(index=args.index_name):
                print(f"错误: 索引 {args.index_name} 不存在")
                return 1
            print(f"索引库{args.index_name}文档数量：{es.count(index=args.index_name)['count']}")
            # 执行全文搜索查询
            for i in range(3):
                start_time = time.time()
                
                if args.do_embedding == "1":
                    # 向量搜索查询
                    # 生成查询文本的向量
                    query_text = "战斗"
                    query_vector = [random.uniform(-1, 1) for _ in range(768)]
                    
                    query_body = {
                        "query": {
                            "script_score": {
                                "query": {"match_all": {}},
                                "script": {
                                    "source": "cosineSimilarity(params.query_vector, 'vector') + 1.0",
                                    "params": {
                                        "query_vector": query_vector
                                    }
                                }
                            }
                        },
                        "size": 100,
                        "_source": ["text", "file_path"]
                    }
                else:
                    # 全文搜索查询
                    query_body = {
                        "query": {
                            "match": {
                                "text": "战斗"
                            }
                        },
                        "size": 100
                    }
                
                results = es.search(index=args.index_name, body=query_body)
                end_time = time.time()
                
                print(f"第{i+1}查询时间: {end_time - start_time} 秒")
                print(f"命中文档数: {results['hits']['total']['value']}")
                
                if args.debug == "1":
                    for hit in results['hits']['hits'][:5]:  # 只显示前5个结果
                        print(f"文档ID: {hit['_id']}, 分数: {hit['_score']:.4f}")
                        if 'text' in hit['_source']:
                            print(f"文本: {hit['_source']['text'][:100]}...")
        elif args.mode == "insert":
            # 插入模式
            # 检查索引是否存在，不存在则创建
            if not es.indices.exists(index=args.index_name):
                if args.debug == "1":
                    print(f"索引 {args.index_name} 不存在，创建新索引")
                
                # 定义索引映射
                mapping = {
                    "settings": {
                        "index": {
                            "number_of_shards": 1,
                            "number_of_replicas": 0
                        }
                    },
                    "mappings": {
                        "properties": {
                            "id": {
                                "type": "keyword"
                            },
                            "text": {
                                "type": "text",
                                "analyzer": "standard"
                            },
                            "vector": {
                                "type": "dense_vector",  # Elasticsearch使用dense_vector类型
                                "dims": 768,  # 默认向量维度
                                "index": True,  # 开启向量索引
                                "similarity": "cosine"  # 余弦相似度
                            }
                        }
                    }
                }
                
                es.indices.create(index=args.index_name, body=mapping)
                if args.debug == "1":
                    print(f"索引 {args.index_name} 创建成功")
            else:
                if args.debug == "1":
                    print(f"索引 {args.index_name} 已存在")

            # 从数据集路径读取所有txt文件数据，并向量化
            start_time = time.time()
            # 递归搜索所有子目录下的txt文件
            dataset_files = []
            for root, dirs, files in os.walk(args.dataset_path):
                for file in files:
                    if file.endswith('.txt'):
                        dataset_files.append(os.path.join(root, file))
            import pdb
            pdb.set_trace()
            data = []
            data_read_finish = False
            for file_path in dataset_files:
                if args.debug == "1":
                    print(f"处理文件: {file_path}")
                with open(file_path, 'r', encoding='utf-8') as f:
                    # 读取文件内容
                    content = f.read()
                    # 切割成 512 个字符的段落，填充为 {"text": "段落内容", "vector": 嵌入向量}
                    paragraphs = [content[i:i+512] for i in range(0, len(content), 512)]
                    for p in paragraphs:
                        p = p.strip()
                        if p == "":
                            continue
                        doc = {
                            "_index": args.index_name,
                            "_source": {
                                "id": str(uuid.uuid4()),
                                "text": p,
                                "vector": [random.uniform(-1, 1) for _ in range(768)]
                            }
                        }
                        data.append(doc)
                        if args.test_batch_size > 0 and len(data) >= args.test_batch_size + args.batch_size:
                            data_read_finish = True
                            break
                if data_read_finish:
                    break
            end_time = time.time()
            print(f"向量化数据耗时: {end_time - start_time} 秒")

            # 批量插入数据
            if args.test_batch_size > 0:
                if args.batch_num <= 0:
                    args.batch_num = 10000
                start_time = time.time()
                for i in range(args.batch_num):
                    # 插入正常批次大小
                    if args.batch_size > 0:
                        start_time = time.time()
                        success, errors = bulk(es, data[0:args.batch_size])
                        end_time = time.time()
                        print(f"单批次插入{args.batch_size}条耗时: {end_time - start_time} 秒")
                    start_time = time.time()
                    # 插入对比批次大小
                    success, errors = bulk(es, data[0:args.test_batch_size])
                    end_time = time.time()
                    print(f"单批次插入{args.test_batch_size}条耗时: {end_time - start_time} 秒")
            else:
                # 逐条插入文档
                success_count = 0
                for i in range(0, len(data)):
                    try:
                        response = es.index(
                            index=data[i]['_index'],
                            body=data[i]['_source'],
                            id=data[i]['_source']['id']
                        )
                        if response['result'] == 'created' or response['result'] == 'updated':
                            success_count += 1
                        else:
                            print(f"插入失败: {response}")
                    except Exception as e:
                        print(f"批量插入失败: {e}")
                
                end_time = time.time()
                
                # 刷新索引以确保数据可搜索
                es.indices.refresh(index=args.index_name)
                
                # 获取索引统计信息
                stats = es.indices.stats(index=args.index_name)
                doc_count = stats['indices'][args.index_name]['total']['docs']['count']
                
                print(f"添加数据耗时: {end_time - start_time} 秒")
                print(f"成功插入文档数: {success_count}")
                print(f"索引总文档数: {doc_count}")
        elif args.mode == "delete":
            # 删除索引
            if es.indices.exists(index=args.index_name):
                es.indices.delete(index=args.index_name)
                print(f"索引 {args.index_name} 删除成功")
            else:
                print(f"索引 {args.index_name} 不存在，无需删除")
    except Exception as e:
        print(f"错误: {e}")
        import traceback
        traceback.print_exc()
        return 1

    print("lance-server测试完成")
    return 0


if __name__ == "__main__":
    sys.exit(main())

# docker run -itd --name=elasticsearch --restart=always -p 9200:9200 -p 9300:9300 -e "discovery.type=single-node" -e "xpack.security.enabled=false" swr.cn-north-4.myhuaweicloud.com/ddn-k8s/docker.io/library/elasticsearch:8.19.6
