#!/usr/bin/env bash
# 构建 MapReduce 作业 JAR 并编译运行全部 Java 单元测试（契约、NPY 写出与作业逻辑）。
set -euo pipefail

source "$(dirname "$0")/dev-env.sh"
cd "$BEHAVIOR_ROOT"

# 1. 构建主作业 JAR
scripts/build-jobs.sh

# 2. 清理并编译测试源码
rm -rf jobs/target/test-classes
mkdir -p jobs/target/test-classes
javac --release 11 \
  -cp "jobs/target/behavior-jobs.jar:$(hadoop classpath --glob)" \
  -d jobs/target/test-classes \
  jobs/src/test/java/cn/behavior/*.java

# 3. 依次执行三组 Java 单元测试
java -Xmx64m -cp "jobs/target/test-classes:jobs/target/behavior-jobs.jar:$(hadoop classpath --glob)" cn.behavior.ContractTest
java -Xmx64m -cp "jobs/target/test-classes:jobs/target/behavior-jobs.jar:$(hadoop classpath --glob)" cn.behavior.NpyTest
java -Xmx64m -cp "jobs/target/test-classes:jobs/target/behavior-jobs.jar:$(hadoop classpath --glob)" cn.behavior.JobsUnitTest
