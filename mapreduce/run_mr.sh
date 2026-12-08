#!/bin/bash
# Run INSIDE the namenode container:  bash /mapreduce/run_mr.sh
set -euo pipefail
B=/firewatch/mr
EXAMPLES=$(ls "$HADOOP_HOME"/share/hadoop/mapreduce/hadoop-mapreduce-examples-*.jar)
hdfs dfs -rm -r -f $B/out_wordcount $B/out_stats

# 1) wordcount on one key per line
yarn jar "$EXAMPLES" wordcount $B/keys $B/out_wordcount

# 2) custom job: events and burned area (integer centi-hectares) per district
rm -rf /tmp/mrbuild && mkdir -p /tmp/mrbuild/classes
javac -cp "$(hadoop classpath)" -d /tmp/mrbuild/classes /mapreduce/DistrictFireStats.java
jar cf /tmp/mrbuild/dfs.jar -C /tmp/mrbuild/classes .
yarn jar /tmp/mrbuild/dfs.jar DistrictFireStats $B/area $B/out_stats

hdfs dfs -cat $B/out_stats/part-r-00000
