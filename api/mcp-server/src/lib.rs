//! MCP server of the conductor: lets an agent pick a registered jobworkerp
//! server and inspect it, run its functions and manage its workers. Every
//! tool is a thin wrapper over the server-operation app.

mod config;
mod handler;
mod server;
mod tools;

pub use config::McpConfig;
pub use server::McpServer;
