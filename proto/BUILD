load("@rules_go//proto:def.bzl", "go_proto_library")
load("@rules_proto//proto:defs.bzl", "proto_library")

proto_library(
    name = "correlator_proto",
    srcs = ["correlator.proto"],
    visibility = ["//visibility:public"],
    deps = [
        "@protobuf//:timestamp_proto",
    ],
)

go_proto_library(
    name = "correlator_go_proto",
    importpath = "github.com/naufilf/telemetry-correlator/proto",
    proto = ":correlator_proto",
    visibility = ["//visibility:public"],
)
