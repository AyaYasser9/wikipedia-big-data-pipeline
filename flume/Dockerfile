FROM eclipse-temurin:8-jre-jammy

ENV FLUME_VERSION=1.11.0
ENV HADOOP_VERSION=3.3.6
ENV FLUME_HOME=/opt/flume
ENV HADOOP_HOME=/opt/hadoop

ENV PATH=$FLUME_HOME/bin:$HADOOP_HOME/bin:$PATH

RUN apt-get update && \
    apt-get install -y wget tar procps && \
    rm -rf /var/lib/apt/lists/*

# Install Flume
RUN wget https://archive.apache.org/dist/flume/${FLUME_VERSION}/apache-flume-${FLUME_VERSION}-bin.tar.gz \
    -O /tmp/flume.tar.gz && \
    tar -xzf /tmp/flume.tar.gz -C /opt && \
    mv /opt/apache-flume-${FLUME_VERSION}-bin ${FLUME_HOME} && \
    rm /tmp/flume.tar.gz

# Install Hadoop
RUN wget https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz \
    -O /tmp/hadoop.tar.gz && \
    tar -xzf /tmp/hadoop.tar.gz -C /opt && \
    mv /opt/hadoop-${HADOOP_VERSION} ${HADOOP_HOME} && \
    rm /tmp/hadoop.tar.gz

# Add Hadoop libraries to Flume classpath
ENV FLUME_CLASSPATH=/opt/hadoop/share/hadoop/client/*:/opt/hadoop/share/hadoop/common/*:/opt/hadoop/share/hadoop/common/lib/*:/opt/hadoop/share/hadoop/hdfs/*:/opt/hadoop/share/hadoop/hdfs/lib/*

WORKDIR /opt/flume

COPY flume.conf /opt/flume/conf/flume.conf
COPY flume-env.sh /opt/flume/conf/flume-env.sh

CMD ["flume-ng", "agent", "--conf", "/opt/flume/conf", "--conf-file", "/opt/flume/conf/flume.conf", "--name", "a1", "-Dflume.root.logger=INFO,console"]