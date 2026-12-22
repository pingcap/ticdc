# Build CDC and the matching CSE exporter for the target architecture first.
# Both artifacts must be supplied in bin/; this image never downloads an exporter.
FROM rockylinux:9.3
RUN dnf install -y ca-certificates tzdata libstdc++ libgcc openssl-libs \
    && dnf clean all
COPY bin/cdc /cdc
COPY bin/cse-ctl /usr/local/bin/cse-ctl
# Fail the image build when the supplied exporter cannot load its runtime libraries.
RUN mkdir -p /var/lib/ticdc && chown 10001:10001 /var/lib/ticdc
WORKDIR /var/lib/ticdc
USER 10001:10001
RUN /usr/local/bin/cse-ctl snapshot inspect --help >/dev/null \
    && /usr/local/bin/cse-ctl snapshot prepare --help >/dev/null \
    && /usr/local/bin/cse-ctl snapshot serve --help >/dev/null
EXPOSE 8300
ENTRYPOINT ["/cdc"]
CMD ["server", "--newarch=true", "--data-dir=/var/lib/ticdc"]
