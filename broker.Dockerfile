FROM apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f
USER root
RUN apk upgrade --no-cache && rm /opt/kafka/libs/snappy-java-1.1.10.7.jar /opt/kafka/libs/lz4-java-1.11.2.jar
COPY --chmod=0444 target/dependency/snappy-java-1.1.10.9.jar target/dependency/lz4-java-1.11.4.jar /opt/kafka/libs/
USER 1000:1000
