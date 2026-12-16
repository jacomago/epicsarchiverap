FROM gradle:9.3.0-jdk25 AS javadoc-build

USER root
WORKDIR /src
COPY . .
RUN gradle javadoc --no-daemon

FROM python:3.13-slim AS docs-build

WORKDIR /docs
COPY docs/ .
COPY --from=javadoc-build /src/docs/api api
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir . && \
    sphinx-build source build

FROM gradle:9.3.0-jdk25 AS build

ARG ARCHAPPL_SITEID=default
ENV ARCHAPPL_SITEID=${ARCHAPPL_SITEID}
ARG VERSION=unknown

USER root
WORKDIR /src
COPY . .
# Docs are not baked into the WARs here; they are injected into the mgmt/singletomcat
# images at assembly time (see below), so this stage does not depend on docs-build.
RUN gradle :mgmt:war :etl:war :engine:war :retrieval:war --no-daemon -PprojVersion=${VERSION} -x sphinx -x javadoc

FROM eclipse-temurin:25-jdk AS expand-wars

WORKDIR /wars
COPY --from=build /src/mgmt/build/libs/mgmt.war /wars/mgmt/
COPY --from=build /src/etl/build/libs/etl.war /wars/etl/
COPY --from=build /src/engine/build/libs/engine.war /wars/engine/
COPY --from=build /src/retrieval/build/libs/retrieval.war /wars/retrieval/

# Keep the application's classes isolated in each webapp, just as when they
# lived in WEB-INF/classes. Deduplicate only the third-party JARs.
RUN for app in mgmt etl engine retrieval; do \
        (cd "$app" && jar -xf "$app.war" && rm "$app.war" && test -f WEB-INF/lib/shared.jar) || exit 1; \
    done && \
    mkdir lib && cp mgmt/WEB-INF/lib/*.jar lib/ && rm lib/shared.jar && \
    for app in mgmt etl engine retrieval; do \
        for dependency in "$app"/WEB-INF/lib/*.jar; do \
            name=${dependency##*/}; \
            [ "$name" != shared.jar ] || continue; \
            cmp -s "$dependency" "lib/$name" || { echo "No identical Docker-shared JAR for $dependency" >&2; exit 1; }; \
            rm "$dependency" || exit 1; \
        done; \
    done

FROM tomcat:11 AS tomcat-base

ENV ARCHAPPL_APPLIANCES=/usr/local/tomcat/archappl_conf/appliances.xml
ENV ARCHAPPL_POLICIES=/usr/local/tomcat/archappl_conf/policies.py
ENV ARCHAPPL_SHORT_TERM_FOLDER=/usr/local/tomcat/storage/sts
ENV ARCHAPPL_MEDIUM_TERM_FOLDER=/usr/local/tomcat/storage/mts
ENV ARCHAPPL_LONG_TERM_FOLDER=/usr/local/tomcat/storage/lts
ENV ARCHAPPL_MYIDENTITY=archappl0
ENV CATALINA_OUT=/dev/stdout

FROM tomcat-base AS copy-webapp
COPY docker/archappl/copy_conf/context.xml /usr/local/tomcat/conf

COPY --from=expand-wars /wars/lib /usr/local/tomcat/lib

FROM copy-webapp AS singletomcat
COPY --from=expand-wars /wars/mgmt /usr/local/tomcat/webapps/mgmt
COPY --from=docs-build /docs/build /usr/local/tomcat/webapps/mgmt/ui/help
COPY --from=expand-wars /wars/etl /usr/local/tomcat/webapps/etl
COPY --from=expand-wars /wars/engine /usr/local/tomcat/webapps/engine
COPY --from=expand-wars /wars/retrieval /usr/local/tomcat/webapps/retrieval

FROM copy-webapp AS mgmt
COPY --from=expand-wars /wars/mgmt /usr/local/tomcat/webapps/mgmt
COPY --from=docs-build /docs/build /usr/local/tomcat/webapps/mgmt/ui/help

FROM copy-webapp AS etl
COPY --from=expand-wars /wars/etl /usr/local/tomcat/webapps/etl

FROM copy-webapp AS engine
COPY --from=expand-wars /wars/engine /usr/local/tomcat/webapps/engine

FROM copy-webapp AS retrieval
COPY --from=expand-wars /wars/retrieval /usr/local/tomcat/webapps/retrieval

LABEL org.opencontainers.image.source=https://github.com/archiver-appliance/epicsarchiverap
LABEL org.opencontainers.image.description="Docker image for the Archiver Appliance, both as a singletomcat or single war image."
