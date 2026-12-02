# Kafka Connect (distributed mode) with the Debezium Oracle connector.
# The Oracle JDBC driver is not shipped in the Debezium image for licensing reasons;
# it is downloaded from Maven Central and verified by checksum.
FROM quay.io/debezium/connect:3.7.1.Final

ARG OJDBC_VERSION=23.26.0.0.0
ARG OJDBC_SHA1=aea576f3827874d02b3dbd3ea6518955d0d1f1c7

RUN curl -fsSL -o /kafka/libs/ojdbc11-${OJDBC_VERSION}.jar \
      https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc11/${OJDBC_VERSION}/ojdbc11-${OJDBC_VERSION}.jar \
 && echo "${OJDBC_SHA1}  /kafka/libs/ojdbc11-${OJDBC_VERSION}.jar" | sha1sum -c -
