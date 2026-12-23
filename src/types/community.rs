const REFRESH_INTERVAL: Duration = Duration::from_secs(300);
const MIN_TRAINERS: i64 = 10;

#[derive(Parser)]
#[command(about = "Publish privacy-filtered community statistics for trainer records")]
struct CommunityArgs {
    /// Refresh the snapshots once and exit.
    #[arg(long)]
    once: bool,

    /// Refresh only log scores, CM scores and benchmarks in an existing snapshot table.
    #[arg(long)]
    reports_only: bool,
}
