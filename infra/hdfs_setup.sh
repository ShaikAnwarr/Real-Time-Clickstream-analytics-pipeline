#!/usr/bin/env bash
# infra/hdfs_setup.sh
# Placeholder: local HDFS setup is complex; for development you can:
# - Use a single-node Hadoop docker image (e.g., bde2020/hadoop-namenode:2.0.0-hadoop2.7.4-java8)
# - Or use local filesystem instead of HDFS to persist streaming files.
#
# Example (not runnable here): start a docker-compose that contains a namenode/datanode.
echo "This file is a placeholder. For local testing the pipeline writes to Postgres. If you want HDFS,"
echo "use an HDFS docker image or a local Hadoop single-node distribution. Update streaming_app.py write paths accordingly."
