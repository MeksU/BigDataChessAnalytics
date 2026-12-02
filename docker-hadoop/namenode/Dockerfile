FROM bde2020/hadoop-base:2.0.0-hadoop3.2.1-java8

RUN echo 'deb http://archive.debian.org/debian stretch main' > /etc/apt/sources.list \
 && echo 'deb http://archive.debian.org/debian-security stretch/updates main' >> /etc/apt/sources.list \
 && echo 'Acquire::Check-Valid-Until "false";' > /etc/apt/apt.conf.d/99no-check-valid-until \
 && apt-get update && apt-get install -y python3 \
 && rm -rf /var/lib/apt/lists/*

HEALTHCHECK CMD curl -f http://localhost:9870/ || exit 1

ENV HDFS_CONF_dfs_namenode_name_dir=file:///hadoop/dfs/name
RUN mkdir -p /hadoop/dfs/name
VOLUME /hadoop/dfs/name

ADD run.sh /run.sh
RUN sed -i 's/\r$//' /run.sh && chmod a+x /run.sh

EXPOSE 9870

CMD ["/run.sh"]
