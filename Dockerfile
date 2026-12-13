FROM gcr.io/distroless/static:nonroot
ARG TARGETARCH
WORKDIR /
COPY --chmod=755 bin/challenge-instance_linux_${TARGETARCH} /challenge-instance
ENTRYPOINT ["/challenge-instance"]
CMD ["help"]
