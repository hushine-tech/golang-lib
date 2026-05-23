#!/bin/bash
cd "$(dirname "$0")"
echo "停止所有服务..."
docker-compose down
echo "已停止所有服务 (数据保留在 volume 中)"
echo "删除所有数据: docker-compose down -v"