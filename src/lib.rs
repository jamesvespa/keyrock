pub mod config;
pub mod exchange;
pub mod grpc;
pub mod handoff;
pub mod merge;
pub mod merger;
pub mod types;

/// Generated gRPC types for the `orderbook` proto package.
pub mod proto {
    tonic::include_proto!("orderbook");
}
