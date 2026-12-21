//! HTTP coordinator and command-line options for minikv.
//!
//! Use [`http::build_router`] with an initialized [`minikv_core::AppState`].
//! The router has no authentication layer. Restrict access to trusted clients
//! or add authorization middleware before serving requests.

pub mod cli;
pub mod cluster;
mod error;
pub mod http;

pub use error::Error;
