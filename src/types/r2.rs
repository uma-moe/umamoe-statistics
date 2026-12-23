pub const DEFAULT_DATA_BUCKET: &str = "umamoe-data";
pub const DEFAULT_RUNS_BUCKET: &str = "umamoe-runs";
pub const DEFAULT_STATISTICS_PREFIX: &str = "statistics";
pub const DEFAULT_TRAINING_PREFIX: &str = "training";
pub const DEFAULT_LOCAL_BASE_PATH_PREFIX: &str = "/assets/statistics";

#[derive(Clone, Debug)]
pub struct R2Config {
    pub endpoint: String,
    pub host: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub bucket: String,
    pub prefix: String,
    pub base_path_prefix: String,
}

pub struct R2Client {
    http: Client,
    config: R2Config,
}
