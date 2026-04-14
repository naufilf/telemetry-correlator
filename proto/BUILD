load("@rules_go//proto:def.bzl", "go_proto_library")  # Updated from @io_bazel_rules_go
load("@rules_proto//proto:defs.bzl", "proto_library")

proto_library(
    name = "correlator_proto",
    srcs = ["correlator.proto"],
    visibility = ["//visibility:public"],
    deps = [
        "@protobuf//:timestamp_proto",  # Updated from @com_google_protobuf
    ],
)

go_proto_library(
    name = "correlator_go_proto",
    importpath = "github.com/yourusername/correlator/proto",
    proto = ":correlator_proto",
    visibility = ["//visibility:public"],
)
