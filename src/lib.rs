pub mod config;
pub mod exchange;
pub mod grpc;
pub mod handoff;
pub mod merge;
pub mod merger;
pub mod types;

/// Generated gRPC types for the `orderbook` proto package.
pub mod proto {
    // tonic's generated service traits return Result<_, tonic::Status> by
    // value, and Status is larger than clippy's 128-byte threshold.
    #![allow(clippy::result_large_err)]
    tonic::include_proto!("orderbook");
}
