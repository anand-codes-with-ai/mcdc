# Used by goreleaser (dockers_v2): copies the binary it already built.
FROM gcr.io/distroless/static-debian13:nonroot
ARG TARGETPLATFORM
COPY $TARGETPLATFORM/mcdc /usr/bin/mcdc
EXPOSE 9090
ENTRYPOINT ["/usr/bin/mcdc"]
CMD ["-config", "/etc/mcdc/mcdc.yaml"]
