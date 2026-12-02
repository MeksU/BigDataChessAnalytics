FROM bde2020/hadoop-base:2.0.0-hadoop3.2.1-java8

RUN echo 'deb http://archive.debian.org/debian stretch main' > /etc/apt/sources.list \
 && echo 'deb http://archive.debian.org/debian-security stretch/updates main' >> /etc/apt/sources.list \
 && echo 'Acquire::Check-Valid-Until "false";' > /etc/apt/apt.conf.d/99no-check-valid-until \
 && apt-get update && apt-get install -y python3 \
 && rm -rf /var/lib/apt/lists/*

HEALTHCHECK CMD curl -f http://localhost:8042/ || exit 1

ADD run.sh /run.sh
RUN sed -i 's/\r$//' /run.sh && chmod a+x /run.sh

EXPOSE 8042

CMD ["/run.sh"]
