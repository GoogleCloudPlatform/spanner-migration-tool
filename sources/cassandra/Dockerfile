# --- Go Builder Stage ---
FROM google-go.pkg.dev/golang:1.26.12 AS go-builder

# Disable cgo to remove gcc dependency
ENV CGO_ENABLED=0

RUN DEBIAN_FRONTEND=noninteractive apt-get update && \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends git && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Clone the ZDM Proxy repo
RUN git clone https://github.com/datastax/zdm-proxy.git

WORKDIR /app/zdm-proxy/proxy

# Build ZDM Proxy
RUN go build -o zdm-proxy

# --- Java Builder Stage ---
FROM gcr.io/google.com/cloudsdktool/google-cloud-cli:596.0.1-slim AS java-builder

RUN DEBIAN_FRONTEND=noninteractive apt-get update && \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends git maven default-jdk-headless && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Clone the Java Spanner Cassandra repo
# Using specific tag or main branch. For stability, usually better to pin, but instructions enable main.
RUN git clone -b v1.1.0 https://github.com/googleapis/java-spanner-cassandra.git

WORKDIR /app/java-spanner-cassandra

# Build the project to get the shaded jar
RUN mvn clean install -DskipTests

# --- Final Image ---
FROM gcr.io/google.com/cloudsdktool/google-cloud-cli:596.0.1-slim

# Install bash, ca-certificates, curl, jq, openssl, gettext-base (for envsubst), and Java JRE
RUN DEBIAN_FRONTEND=noninteractive apt-get update && \
    DEBIAN_FRONTEND=noninteractive apt-get upgrade -y && \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      bash \
      ca-certificates \
      curl \
      jq \
      openssl \
      gettext-base \
      default-jre-headless && \
    rm -rf /var/lib/apt/lists/*

EXPOSE 9042 14002

WORKDIR /app

# Copy ZDM Proxy binary
COPY --from=go-builder /app/zdm-proxy/proxy/zdm-proxy .

# Copy Java Spanner Cassandra Proxy JAR and dependencies
# The build produces spanner-cassandra-launcher.jar and a lib/ directory with dependencies.
COPY --from=java-builder /app/java-spanner-cassandra/google-cloud-spanner-cassandra/target/spanner-cassandra-launcher.jar spanner-cassandra-proxy.jar
COPY --from=java-builder /app/java-spanner-cassandra/google-cloud-spanner-cassandra/target/lib ./lib

# Copy configuration template
COPY spanner-cassandra-config.yaml .

# Copy entrypoint
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

ENTRYPOINT ["/entrypoint.sh"]