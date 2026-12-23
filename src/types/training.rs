use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const TRAINING_SCHEMA_VERSION: u32 = 1;
pub const MAX_RECENT_RUNS_FEED: usize = 500;
pub const MAX_TOP_RUNS_PER_BUCKET: usize = 50;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeckCardSlot {
    pub card_id: i32,
    pub limit_break: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParentRecord {
    pub trained_chara_id: Option<i64>,
    pub card_id: i32,
    pub lender_account_id: Option<String>,
    pub lender_name: Option<String>,
    pub is_borrowed: bool,
    pub rank_score: Option<i64>,
    pub blue_stars: i32,
    pub pink_stars: i32,
    pub green_stars: i32,
    pub white_count: i32,
    pub factor_ids: Vec<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SparkSummary {
    pub blue_stat: Option<String>,
    pub blue_stars: i32,
    pub pink_type: Option<String>,
    pub pink_stars: i32,
    pub green_stars: i32,
    pub white_count: i32,
    pub white_3star_count: i32,
    pub skill_spark_ids: Vec<i32>,
    pub total_3star_count: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedTrainingRun {
    pub run_id: String,
    pub account_hash: String,
    pub public_player_name: Option<String>,
    pub share_id: Option<String>,
    pub visibility: String,
    pub card_id: i32,
    pub scenario_id: i32,
    pub region: String,
    pub run_mode: String,
    pub status: String,
    pub has_turn_log: bool,
    pub turn_count: i32,
    pub rank_score: i64,
    pub stats: [i32; 5],
    pub unspent_sp: i32,
    pub races_run: i32,
    pub fans: i64,
    pub deck: Vec<DeckCardSlot>,
    pub parents: Vec<ParentRecord>,
    pub sparks: SparkSummary,
    pub luck_score: Option<f64>,
    pub started_at: Option<String>,
    pub completed_at: String,
    pub telemetry: Option<RunExecutionTelemetry>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TurnSnapshot {
    pub turn: i32,
    pub stats: [i32; 5],
    pub stat_deltas: [i32; 5],
    pub stat_sum: i32,
    pub score_est: i32,
    pub skill_points: i32,
    pub sp_delta: i32,
    pub energy: i32,
    pub max_energy: i32,
    pub mood: i32,
    pub fans: i64,
    pub orange_bonds: i32,
    pub action: TurnActionKind,
    pub selected_facility: Option<usize>,
    pub is_rainbow: bool,
    pub fail_rate: Option<i32>,
    pub failed_training: bool,
    pub partners_on_selected: Vec<i32>,
    pub hints_gained: Vec<(i32, i32)>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnActionKind {
    Training,
    Rest,
    Race,
    Recreation,
    Infirmary,
    #[default]
    Unknown,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CardRunTelemetry {
    pub support_card_id: i32,
    pub limit_break: i32,
    pub appearances: u32,
    pub specialty_appearances: u32,
    pub selected_appearances: u32,
    pub rainbow_turns: u32,
    pub bond_at_turn_24: Option<i32>,
    pub turn_to_orange_bond: Option<i32>,
    pub attributed_stat_gain: [f64; 5],
    pub attributed_sp_gain: f64,
    pub hints_attributed: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PhaseBreakdown {
    pub turns: u32,
    pub trainings: u32,
    pub rests: u32,
    pub races: u32,
    pub recreations: u32,
    pub infirmaries: u32,
    pub rainbows: u32,
    pub failures: u32,
    pub risky_clicks: u32,
    pub stat_gain_sum: i32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RunExecutionTelemetry {
    pub turns: Vec<TurnSnapshot>,
    pub card_contributions: Vec<CardRunTelemetry>,
    pub hinted_skills: BTreeMap<i32, i32>,
    pub phases: [PhaseBreakdown; 4],
    pub total_rainbows: u32,
    pub total_failures: u32,
    pub risky_clicks: u32,
    pub wasted_energy_turns: u32,
    pub max_consecutive_rainbows: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PercentileBand {
    pub p10: f64,
    pub p25: f64,
    pub p50: f64,
    pub p75: f64,
    pub p90: f64,
    pub p95: f64,
    pub p99: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrainingManifestOutput {
    pub schema_version: u32,
    pub generated_at: String,
    pub dataset_version: String,
    pub total_runs: u64,
    pub manual_runs: u64,
    pub independent_runs: u64,
    pub turns_analyzed: u64,
    pub files: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScenarioOverviewRow {
    pub scenario_id: i32,
    pub total_runs: u64,
    pub manual_runs: u64,
    pub independent_runs: u64,
    pub turn_log_runs: u64,
    pub unique_players: u64,
    pub unique_decks: u64,
    pub best_score: i64,
    pub avg_score: f64,
    pub score_percentiles: PercentileBand,
    pub avg_stat_sum: f64,
    pub avg_unspent_sp: f64,
    pub avg_races: f64,
    pub best_fans: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrainingOverviewOutput {
    pub schema_version: u32,
    pub generated_at: String,
    pub dataset_version: String,
    pub total_runs: u64,
    pub manual_runs: u64,
    pub independent_runs: u64,
    pub turn_log_runs: u64,
    pub turns_analyzed: u64,
    pub unique_players: u64,
    pub unique_decks: u64,
    pub best_score: i64,
    pub best_stat_sum: i32,
    pub best_fans: i64,
    pub scenarios: Vec<ScenarioOverviewRow>,
    pub latest_runs: Vec<TrainingRunFeedRow>,
    pub top_runs_30d: Vec<TrainingRunFeedRow>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeckPerformanceRow {
    pub deck_hash: String,
    pub cards: Vec<DeckCardSlot>,
    pub type_counts: [u8; 7],
    pub type_label: String,
    pub scenarios: Vec<i32>,
    pub trainees: Vec<i32>,
    pub runs: u64,
    pub manual_runs: u64,
    pub independent_runs: u64,
    pub unique_players: u64,
    pub best_score: i64,
    pub avg_score: f64,
    pub p50_score: f64,
    pub p90_score: f64,
    pub score_floor: i64,
    pub best_stat_sum: i32,
    pub avg_stat_sum: f64,
    pub avg_stats: [f64; 5],
    pub avg_unspent_sp: f64,
    pub avg_races: f64,
    pub best_fans: i64,
    pub avg_fans: f64,
    pub avg_3star_sparks: f64,
    pub avg_parse_pct: f64,
    pub hinted_skill_ids: Vec<i32>,
    pub sample_run_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecksOutput {
    pub schema_version: u32,
    pub generated_at: String,
    pub total_decks: usize,
    pub decks: Vec<DeckPerformanceRow>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CardSkillHintStat {
    pub skill_id: i32,
    pub runs_seen: u64,
    pub rate_pct: f64,
    pub baseline_rate_pct: f64,
    pub excess_rate_pct: f64,
    pub avg_hint_level: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CardSynergyEntry {
    pub partner_card_id: i32,
    pub co_runs: u64,
    pub avg_score: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CardLimitBreakSlice {
    pub limit_break: i32,
    pub runs: u64,
    pub avg_score: f64,
    pub p90_score: f64,
    pub avg_stat_sum: f64,
    pub score_lift: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SupportCardAnalyticsRow {
    pub support_card_id: i32,
    pub card_type: String,
    pub scenario_id: i32,
    pub limit_break: i32,
    pub runs: u64,
    pub turn_log_runs: u64,
    pub usage_share_pct: f64,
    pub avg_score: f64,
    pub p90_score: f64,
    pub best_score: i64,
    pub score_lift_vs_scenario: f64,
    pub avg_stat_sum: f64,
    pub avg_races: f64,
    pub avg_appearances_per_run: f64,
    pub specialty_rate_pct: f64,
    pub rainbow_turns_per_run: f64,
    pub avg_bond_at_turn_24: Option<f64>,
    pub median_turn_to_orange_bond: Option<f64>,
    pub attributed_stat_gain_per_run: [f64; 5],
    pub attributed_sp_gain_per_run: f64,
    pub hint_rates: Vec<CardSkillHintStat>,
    pub top_synergies: Vec<CardSynergyEntry>,
    pub lb_breakdown: Vec<CardLimitBreakSlice>,
    pub top_run_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SupportCardsOutput {
    pub schema_version: u32,
    pub generated_at: String,
    pub total_rows: usize,
    pub cards: Vec<SupportCardAnalyticsRow>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TurnPercentilePoint {
    pub turn: i32,
    pub sample_count: u64,
    pub stat_sum: PercentileBand,
    pub score: PercentileBand,
    pub stats_p50: [f64; 5],
    pub stats_p90: [f64; 5],
    pub sp_p50: f64,
    pub sp_p90: f64,
    pub fans_p50: f64,
    pub orange_bonds_p50: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PhaseBenchmark {
    pub phase: String,
    pub train_pct: f64,
    pub rest_pct: f64,
    pub race_pct: f64,
    pub recreation_pct: f64,
    pub infirmary_pct: f64,
    pub rainbow_rate_pct: f64,
    pub avg_stat_gain_per_turn: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScenarioBenchmarks {
    pub scenario_id: i32,
    pub sample_runs: u64,
    pub turn_log_runs: u64,
    pub score_percentiles: PercentileBand,
    pub stat_sum_percentiles: PercentileBand,
    pub turn_curves: Vec<TurnPercentilePoint>,
    pub phase_benchmarks: Vec<PhaseBenchmark>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchmarksOutput {
    pub schema_version: u32,
    pub generated_at: String,
    pub scenarios: Vec<ScenarioBenchmarks>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TraineeMetaRow {
    pub card_id: i32,
    pub scenario_id: i32,
    pub runs: u64,
    pub unique_players: u64,
    pub best_score: i64,
    pub avg_score: f64,
    pub p50_score: f64,
    pub p90_score: f64,
    pub avg_stat_sum: f64,
    pub avg_stats: [f64; 5],
    pub avg_races: f64,
    pub avg_fans: f64,
    pub spark_3star_rate_pct: f64,
    pub top_deck_hashes: Vec<String>,
    pub top_card_ids: Vec<i32>,
    pub top_hinted_skills: Vec<(i32, f64)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TraineesOutput {
    pub schema_version: u32,
    pub generated_at: String,
    pub trainees: Vec<TraineeMetaRow>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrainingRunFeedRow {
    pub run_id: String,
    pub share_id: Option<String>,
    pub player_label: String,
    pub card_id: i32,
    pub scenario_id: i32,
    pub region: String,
    pub run_mode: String,
    pub has_turn_log: bool,
    pub turn_count: i32,
    pub races_run: i32,
    pub rank_score: i64,
    pub parse_pct: f64,
    pub stat_sum: i32,
    pub stats: [i32; 5],
    pub unspent_sp: i32,
    pub fans: i64,
    pub deck_hash: String,
    pub deck_cards: Vec<DeckCardSlot>,
    pub sparks_3star: i32,
    pub white_sparks: i32,
    pub luck_score: f64,
    pub completed_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunsFeedOutput {
    pub schema_version: u32,
    pub generated_at: String,
    pub total_runs: usize,
    pub runs: Vec<TrainingRunFeedRow>,
}

#[derive(Debug, Clone)]
pub struct CompiledTrainingBundle {
    pub manifest: TrainingManifestOutput,
    pub overview: TrainingOverviewOutput,
    pub decks: DecksOutput,
    pub cards: SupportCardsOutput,
    pub benchmarks: BenchmarksOutput,
    pub trainees: TraineesOutput,
    pub runs: RunsFeedOutput,
}
