# Full-featured intentd-java image with JDK 28 EA + Leyden AOT + ZGC.
# Starting options (MALLOC_ARENA_MAX=2, -XX:+UseZGC, -XX:AOTCache,
# -XX:TrimNativeHeapInterval=60000, -XX:NativeMemoryTracking=summary,
# -XX:ZUncommitDelay=30) are baked into /opt/intentd-java/entrypoint.sh.
FROM 043513501672.dkr.ecr.us-west-2.amazonaws.com/intentd-java:2b59853-jdk28-leyden

ENV HOME=/data/home \
    INTENTD_JAVA_DATA_DIR=/data/intentd \
    INTENTD_TCP_PORT=7443 \
    INTENTD_TAILCAT_BIN=/usr/local/bin/tailcat \
    MALLOC_ARENA_MAX=2

COPY target/intentd-java-0.1.0-SNAPSHOT.jar /opt/intentd-java/app.jar
COPY docker/entrypoint.sh /opt/intentd-java/entrypoint.sh

EXPOSE 7443
ENTRYPOINT ["/opt/intentd-java/entrypoint.sh"]
CMD ["serve"]
