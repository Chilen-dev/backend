/// Configuration needed to (re)create the MPRIS server.
#[derive(Clone)]
pub struct ServerConfig {
    pub identity: String,
    pub identifier: String,
}
