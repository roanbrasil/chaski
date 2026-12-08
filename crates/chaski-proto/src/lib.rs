//! Protobuf definitions and generated gRPC/`CloudEvents` types for Chaski.

#![allow(
    clippy::all,
    clippy::pedantic,
    missing_debug_implementations,
    unreachable_pub,
    rust_2018_idioms
)]

/// Generated `chaski.v1` gRPC and Protobuf types.
pub mod v1 {
    tonic::include_proto!("chaski.v1");
}
