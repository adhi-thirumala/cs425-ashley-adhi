#!/usr/bin/env bash
# Hadoop HDFS + Spark standalone on the course VMs, for the RainStorm vs Spark comparison.
#   ./bigdata.sh configure   write the configs below into ~/bigdata on every VM
#   ./bigdata.sh format      format the HDFS namenode (VM1); wipes HDFS
#   ./bigdata.sh start       namenode + Spark master on VM1, a datanode + Spark worker on every VM
#   ./bigdata.sh stop
#   ./bigdata.sh status
# Expects ~/bigdata/hadoop-$HADOOP_VERSION and ~/bigdata/spark-$SPARK_VERSION-bin-hadoop3 (unpacked
# from dlcdn.apache.org) and Java 21 at $JAVA_HOME on every VM.
# Ports: HDFS 9000 (rpc) / 9870 (ui), Spark 7077 (master) / 18080 + 18081 (ui); 8080 and 8081 are
# taken by dgrep and dkvs.
cd "$(dirname "$0")"
source ../scripts/common.sh

HADOOP_VERSION=3.5.0
SPARK_VERSION=4.3.0
MASTER_VM=1
MASTER_HOST=$(printf 'fa26-cs425-c%03d.cs.illinois.edu' "$MASTER_VM")
JAVA_HOME=/usr/lib/jvm/java-21-openjdk
REMOTE_ENV="export JAVA_HOME=$JAVA_HOME HADOOP_HOME=~/bigdata/hadoop-$HADOOP_VERSION \
SPARK_HOME=~/bigdata/spark-$SPARK_VERSION-bin-hadoop3; \
export HADOOP_CONF_DIR=\$HADOOP_HOME/etc/hadoop PATH=\$HADOOP_HOME/bin:\$SPARK_HOME/bin:\$PATH"

configure() {
  local conf
  conf=$(mktemp -d)
  cat > "$conf/core-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://$MASTER_HOST:9000</value></property>
  <property><name>hadoop.tmp.dir</name><value>/home/cs425/bigdata/hdfs/tmp</value></property>
</configuration>
XML
  cat > "$conf/hdfs-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.replication</name><value>3</value></property>
  <property><name>dfs.namenode.name.dir</name><value>file:///home/cs425/bigdata/hdfs/name</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file:///home/cs425/bigdata/hdfs/data</value></property>
  <property><name>dfs.namenode.rpc-bind-host</name><value>0.0.0.0</value></property>
  <property><name>dfs.namenode.http-bind-host</name><value>0.0.0.0</value></property>
  <property><name>dfs.permissions.enabled</name><value>false</value></property>
</configuration>
XML
  cat > "$conf/hadoop-env.sh.append" <<ENV
export JAVA_HOME=$JAVA_HOME
export HADOOP_HEAPSIZE_MAX=512m
ENV
  cat > "$conf/spark-env.sh" <<ENV
export JAVA_HOME=$JAVA_HOME
export HADOOP_CONF_DIR=/home/cs425/bigdata/hadoop-$HADOOP_VERSION/etc/hadoop
export SPARK_MASTER_HOST=$MASTER_HOST
export SPARK_MASTER_WEBUI_PORT=18080
export SPARK_WORKER_WEBUI_PORT=18081
export SPARK_WORKER_CORES=2
export SPARK_WORKER_MEMORY=2g
export SPARK_DAEMON_MEMORY=512m
export PYSPARK_PYTHON=python3
ENV
  for i in $VMS; do
    {
      scp -q "$conf"/* "$(host "$i"):~/bigdata/" &&
        ssh "$(host "$i")" "cd ~/bigdata && H=hadoop-$HADOOP_VERSION/etc/hadoop &&
          mv core-site.xml hdfs-site.xml \$H/ &&
          { grep -v '^export \(JAVA_HOME\|HADOOP_HEAPSIZE_MAX\)=' \$H/hadoop-env.sh; cat hadoop-env.sh.append; } > env.tmp &&
          mv env.tmp \$H/hadoop-env.sh && rm hadoop-env.sh.append &&
          mv spark-env.sh spark-$SPARK_VERSION-bin-hadoop3/conf/ && mkdir -p hdfs && echo 'VM $i configured'"
    } &
  done
  wait
  rm -rf "$conf"
}

on_master() { ssh "$(host "$MASTER_VM")" "$REMOTE_ENV; $1"; }

case "${1:-}" in
  configure) configure ;;
  format) on_master "hdfs namenode -format -force -nonInteractive 2>&1 | tail -2" ;;
  start)
    on_master "hdfs --daemon start namenode; \$SPARK_HOME/sbin/start-master.sh >/dev/null; echo 'VM $MASTER_VM: namenode + spark master'"
    for i in $VMS; do
      ssh "$(host "$i")" "$REMOTE_ENV; hdfs --daemon start datanode;
        \$SPARK_HOME/sbin/start-worker.sh spark://$MASTER_HOST:7077 >/dev/null; echo 'VM $i: datanode + worker'" &
    done
    wait ;;
  stop)
    for i in $VMS; do
      ssh "$(host "$i")" "$REMOTE_ENV; \$SPARK_HOME/sbin/stop-worker.sh >/dev/null; hdfs --daemon stop datanode" &
    done
    wait
    on_master "\$SPARK_HOME/sbin/stop-master.sh >/dev/null; hdfs --daemon stop namenode" ;;
  status)
    on_master "hdfs dfsadmin -report 2>/dev/null | head -12; curl -s localhost:18080/json/ | python3 -c 'import json,sys; d=json.load(sys.stdin); print(\"spark workers alive:\", sum(w[\"state\"]==\"ALIVE\" for w in d[\"workers\"]), \"cores:\", d[\"cores\"])'" ;;
  *) echo "usage: $0 configure|format|start|stop|status"; exit 1 ;;
esac
