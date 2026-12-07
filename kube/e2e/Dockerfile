# The end-to-end test workload. Build the binary first, from kube/:
#   CGO_ENABLED=0 go build -trimpath -o e2e/bin/app ./e2e/app
#   docker build -t quepaxa-e2e:dev e2e
FROM gcr.io/distroless/static:nonroot
COPY bin/app /app
USER 65532:65532
ENTRYPOINT ["/app"]
