FROM eclipse-temurin:21-jre-alpine@sha256:5d7689f47d670aca766b9503a70bccc2d73b4eb9221ae8f714ae958313c4ce70
RUN apk upgrade --no-cache
WORKDIR /app
COPY --chmod=0555 target/dependency/*.jar lib/
COPY --chmod=0444 target/reconcile-1.0.0.jar jvm.args ./
USER 10001:10001
ENTRYPOINT ["java","@jvm.args","-XX:ActiveProcessorCount=2","-Xmx384m","-cp","reconcile-1.0.0.jar:lib/*","reconcile.Demo"]
