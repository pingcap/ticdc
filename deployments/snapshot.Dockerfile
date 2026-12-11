# Build CDC and the matching CSE exporter for the target architecture first.
# Both artifacts must be supplied in bin/; this image never downloads an exporter.
FROM rockylinux:9.3
RUN dnf install -y ca-certificates tzdata libstdc++ libgcc openssl-libs \
    && dnf clean all
COPY bin/cdc /cdc
COPY bin/cse-ctl /usr/local/bin/cse-ctl
# Fail the image build when the supplied exporter cannot load its runtime libraries.
RUN /usr/local/bin/cse-ctl snapshot --help >/dev/null
EXPOSE 8300
ENTRYPOINT ["/cdc"]
CMD ["server"]
