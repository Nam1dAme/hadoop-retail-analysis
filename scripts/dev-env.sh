#!/usr/bin/env bash
# 项目本地开发环境初始化脚本：必须通过 source 加载；全部路径限定在本项目内，不加载外部或旧项目模块。

_behavior_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
export BEHAVIOR_ROOT="$_behavior_root"

# Java 与 Hadoop 工具链路径
export JAVA_HOME="$BEHAVIOR_ROOT/var/tools/java11"
export HADOOP_HOME="$BEHAVIOR_ROOT/var/tools/hadoop-3.4.2"
export HADOOP_CONF_DIR="$BEHAVIOR_ROOT/config/hadoop"
export HADOOP_COMMON_HOME="$HADOOP_HOME" HADOOP_HDFS_HOME="$HADOOP_HOME"
export HADOOP_YARN_HOME="$HADOOP_HOME" HADOOP_MAPRED_HOME="$HADOOP_HOME"

# 运行日志、PID 与进程标识隔离配置
export HADOOP_LOG_DIR="$BEHAVIOR_ROOT/var/log/hadoop"
export HADOOP_PID_DIR="$BEHAVIOR_ROOT/var/run/hadoop"
export HADOOP_IDENT_STRING=behavior
export HADOOP_STOP_TIMEOUT=30

# 数值计算线程数限制与 PATH 注入
export OMP_NUM_THREADS=4 MKL_NUM_THREADS=4
export PATH="$BEHAVIOR_ROOT/.venv/bin:$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH"

unset _behavior_root
