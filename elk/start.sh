#!/bin/bash
set -e

echo "=============================================="
echo "  启动 ELK + Kafka 环境"
echo "=============================================="

# 检查 Docker 是否运行
if ! docker info > /dev/null 2>&1; then
    echo "错误: Docker 未运行，请先启动 Docker"
    exit 1
fi

cd "$(dirname "$0")"

echo ""
echo "启动容器..."
docker-compose up -d

echo ""
echo "等待服务启动..."
echo "(这可能需要 1-2 分钟)"

# 运行设置脚本
echo ""
echo "运行设置脚本..."
chmod +x setup.sh
./setup.sh

echo ""
echo "=============================================="
echo "  所有服务已启动！"
echo "=============================================="
echo ""
echo "  访问地址:"
echo "  - Kibana: http://localhost:5601"
echo "  - Elasticsearch: http://localhost:9200"
echo "  - Kafka: localhost:9092"
echo ""
echo "  ⚠ 宿主机 Go 服务接入前，必须确保:"
echo "  1. /etc/hosts 包含 kafka 映射:"
echo "     sudo sh -c 'echo \"$(hostname -I | awk '{print $1}') kafka\" >> /etc/hosts'"
echo "  2. 应用 log-config.json 的 kafka.brokers 指向本机 IP:9092"
echo ""
echo "  查看日志: docker-compose logs -f"
echo "  停止服务: docker-compose down"
echo "  验证链路: ./verify-pipeline.sh"
echo ""