pub(crate) const DEFAULT_DATA_BUCKET: &str = "umamoe-data";
pub(crate) const DEFAULT_STATISTICS_PREFIX: &str = "statistics";
pub(crate) const DEFAULT_LOCAL_BASE_PATH_PREFIX: &str = "/assets/statistics";

#[derive(Clone, Debug)]
pub(crate) struct R2Config {
    pub(crate) endpoint: String,
    pub(crate) host: String,
    pub(crate) access_key_id: String,
    pub(crate) secret_access_key: String,
    pub(crate) bucket: String,
    pub(crate) prefix: String,
    pub(crate) base_path_prefix: String,
}

pub(crate) struct R2Client {
    http: Client,
    config: R2Config,
}
