use chrono::{DateTime, Duration, Utc};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use crate::types::training::{
    BenchmarksOutput, CardLimitBreakSlice, CardSkillHintStat, CardSynergyEntry,
    CompiledTrainingBundle, DeckCardSlot, DeckPerformanceRow, DecksOutput, NormalizedTrainingRun,
    PercentileBand, PhaseBenchmark, RunsFeedOutput, ScenarioBenchmarks, ScenarioOverviewRow,
    SparkSummary, SupportCardAnalyticsRow, SupportCardsOutput, TraineeMetaRow, TraineesOutput,
    TrainingManifestOutput, TrainingOverviewOutput, TrainingRunFeedRow, TurnPercentilePoint,
    MAX_RECENT_RUNS_FEED, TRAINING_SCHEMA_VERSION,
};

#[derive(Default)]
struct ScenarioAcc {
    total_runs: u64,
    manual_runs: u64,
    independent_runs: u64,
    turn_log_runs: u64,
    parsed_telemetry_runs: u64,
    players: HashSet<String>,
    decks: HashSet<String>,
    scores: Vec<f64>,
    stat_sums: Vec<f64>,
    sp_sum: f64,
    races_sum: f64,
    best_score: i64,
    best_fans: i64,
    skill_run_counts: HashMap<i32, u64>,
    turns: BTreeMap<i32, TurnBucketAcc>,
    phases: [PhaseAcc; 4],
}

#[derive(Default)]
struct TurnBucketAcc {
    stat_sums: Vec<f64>,
    scores: Vec<f64>,
    stats: [Vec<f64>; 5],
    sps: Vec<f64>,
    fans: Vec<f64>,
    orange_bonds: Vec<f64>,
}

#[derive(Default)]
struct PhaseAcc {
    turns: u64,
    trainings: u64,
    rests: u64,
    races: u64,
    recreations: u64,
    infirmaries: u64,
    rainbows: u64,
    stat_gain_sum: i64,
}

#[derive(Default)]
struct DeckAcc {
    cards: Vec<DeckCardSlot>,
    type_counts: [u8; 7],
    scenarios: BTreeSet<i32>,
    trainees: BTreeSet<i32>,
    runs: u64,
    manual_runs: u64,
    independent_runs: u64,
    players: HashSet<String>,
    scores: Vec<f64>,
    best_score: i64,
    score_floor: i64,
    best_stat_sum: i32,
    stat_sum_total: f64,
    stats_total: [f64; 5],
    sp_total: f64,
    races_total: f64,
    fans_total: f64,
    best_fans: i64,
    sparks_3star_total: f64,
    parse_pct_total: f64,
    hinted_skills: BTreeSet<i32>,
    sample_runs: Vec<(i64, String)>,
}

#[derive(Default)]
struct CardScenarioLbAcc {
    runs: u64,
    turn_log_runs: u64,
    scores: Vec<f64>,
    best_score: i64,
    stat_sum_total: f64,
    races_total: f64,
    appearances_total: u64,
    specialty_total: u64,
    rainbow_turns_total: u64,
    bond_24_sum: f64,
    bond_24_count: u64,
    turns_to_orange: Vec<f64>,
    attributed_stat_gain: [f64; 5],
    attributed_sp_gain: f64,
    skill_hints: HashMap<i32, (u64, u64)>, // skill_id -> (runs_seen, sum_level)
    co_cards: HashMap<i32, (u64, f64)>,    // partner_card_id -> (co_runs, score_sum)
    top_runs: Vec<(i64, String)>,
}

#[derive(Default)]
struct TraineeScenarioAcc {
    runs: u64,
    players: HashSet<String>,
    scores: Vec<f64>,
    best_score: i64,
    stat_sum_total: f64,
    stats_total: [f64; 5],
    races_total: f64,
    fans_total: f64,
    runs_with_3star: u64,
    deck_counts: HashMap<String, u64>,
    card_counts: HashMap<i32, u64>,
    skill_counts: HashMap<i32, u64>,
}

pub struct TrainingCompiler {
    dataset_version: String,
    card_types: HashMap<u32, u32>,
    runs: Vec<NormalizedTrainingRun>,
}

impl TrainingCompiler {
    pub fn new(dataset_version: String, card_types: HashMap<u32, u32>) -> Self {
        Self {
            dataset_version,
            card_types,
            runs: Vec::new(),
        }
    }

    pub fn pushRun(&mut self, run: NormalizedTrainingRun) {
        self.runs.push(run);
    }

    pub fn runCount(&self) -> usize {
        self.runs.len()
    }

    pub fn compile(&self) -> CompiledTrainingBundle {
        let generated_at = Utc::now().to_rfc3339();
        let mut scenarios: BTreeMap<i32, ScenarioAcc> = BTreeMap::new();
        let mut all_players: HashSet<String> = HashSet::new();
        let mut all_decks: HashSet<String> = HashSet::new();
        let mut total_runs = 0u64;
        let mut manual_runs = 0u64;
        let mut independent_runs = 0u64;
        let mut turn_log_runs = 0u64;
        let mut turns_analyzed = 0u64;
        let mut best_score = 0i64;
        let mut best_stat_sum = 0i32;
        let mut best_fans = 0i64;

        // Pass 1: Collect scenario score distributions first so every run & deck gets a true FFLogs parse percentile!
        for run in &self.runs {
            if run.status != "completed" {
                continue;
            }
            let sc = scenarios.entry(run.scenario_id).or_default();
            sc.total_runs += 1;
            if run.run_mode == "independent" {
                sc.independent_runs += 1;
                independent_runs += 1;
            } else {
                sc.manual_runs += 1;
                manual_runs += 1;
            }
            if run.has_turn_log || run.telemetry.is_some() {
                sc.turn_log_runs += 1;
                turn_log_runs += 1;
            }
            sc.players.insert(run.account_hash.clone());
            all_players.insert(run.account_hash.clone());
            let deck_hash = canonicalDeckHash(&run.deck);
            if !deck_hash.is_empty() {
                sc.decks.insert(deck_hash.clone());
                all_decks.insert(deck_hash);
            }
            let stat_sum: i32 = run.stats.iter().sum();
            sc.scores.push(run.rank_score as f64);
            sc.stat_sums.push(f64::from(stat_sum));
            sc.sp_sum += f64::from(run.unspent_sp);
            sc.races_sum += f64::from(run.races_run);
            sc.best_score = sc.best_score.max(run.rank_score);
            sc.best_fans = sc.best_fans.max(run.fans);

            total_runs += 1;
            best_score = best_score.max(run.rank_score);
            best_stat_sum = best_stat_sum.max(stat_sum);
            best_fans = best_fans.max(run.fans);

            if let Some(ref tel) = run.telemetry {
                sc.parsed_telemetry_runs += 1;
                turns_analyzed += tel.turns.len() as u64;
                for &skill_id in tel.hinted_skills.keys() {
                    *sc.skill_run_counts.entry(skill_id).or_insert(0) += 1;
                }
                for t in &tel.turns {
                    let tb = sc.turns.entry(t.turn).or_default();
                    tb.stat_sums.push(f64::from(t.stat_sum));
                    tb.scores.push(f64::from(t.score_est));
                    for i in 0..5 {
                        tb.stats[i].push(f64::from(t.stats[i]));
                    }
                    tb.sps.push(f64::from(t.skill_points));
                    tb.fans.push(t.fans as f64);
                    tb.orange_bonds.push(f64::from(t.orange_bonds));
                }
                for phase_i in 0..4 {
                    let src = &tel.phases[phase_i];
                    let dst = &mut sc.phases[phase_i];
                    dst.turns += u64::from(src.turns);
                    dst.trainings += u64::from(src.trainings);
                    dst.rests += u64::from(src.rests);
                    dst.races += u64::from(src.races);
                    dst.recreations += u64::from(src.recreations);
                    dst.infirmaries += u64::from(src.infirmaries);
                    dst.rainbows += u64::from(src.rainbows);
                    dst.stat_gain_sum += i64::from(src.stat_gain_sum);
                }
            }
        }

        // Pre-sort scenario scores for O(log N) FFLogs parse percentile computation
        let mut sorted_scenario_scores: HashMap<i32, Vec<f64>> = HashMap::new();
        let mut scenario_avg_score: HashMap<i32, f64> = HashMap::new();
        for (&sid, sc) in &scenarios {
            let mut sorted = sc.scores.clone();
            sorted.sort_by(|a, b| a.total_cmp(b));
            let avg = if sorted.is_empty() {
                0.0
            } else {
                sorted.iter().sum::<f64>() / sorted.len() as f64
            };
            scenario_avg_score.insert(sid, avg);
            sorted_scenario_scores.insert(sid, sorted);
        }

        // Pass 2: Aggregate decks, support cards, trainees, and run feeds
        let mut deck_map: HashMap<String, DeckAcc> = HashMap::new();
        let mut card_lb_map: HashMap<(i32, i32, i32), CardScenarioLbAcc> = HashMap::new();
        let mut trainee_map: HashMap<(i32, i32), TraineeScenarioAcc> = HashMap::new();
        let mut feed_rows: Vec<TrainingRunFeedRow> = Vec::new();

        for run in &self.runs {
            if run.status != "completed" {
                continue;
            }
            let stat_sum: i32 = run.stats.iter().sum();
            let parse_pct = sorted_scenario_scores
                .get(&run.scenario_id)
                .map_or(50.0, |scores| {
                    computeParsePercentile(scores, run.rank_score as f64)
                });
            let luck = run
                .luck_score
                .unwrap_or_else(|| computeSparkLuckScore(&run.sparks));
            let deck_hash = canonicalDeckHash(&run.deck);
            let player_label = run.public_player_name.clone().unwrap_or_else(|| {
                format!(
                    "Trainer #{}",
                    &run.account_hash[..run.account_hash.len().min(6)]
                )
            });

            // Feed row
            feed_rows.push(TrainingRunFeedRow {
                run_id: run.run_id.clone(),
                share_id: run.share_id.clone(),
                player_label: player_label.clone(),
                card_id: run.card_id,
                scenario_id: run.scenario_id,
                region: run.region.clone(),
                run_mode: run.run_mode.clone(),
                has_turn_log: run.has_turn_log || run.telemetry.is_some(),
                turn_count: run.turn_count,
                races_run: run.races_run,
                rank_score: run.rank_score,
                parse_pct: round1(parse_pct),
                stat_sum,
                stats: run.stats,
                unspent_sp: run.unspent_sp,
                fans: run.fans,
                deck_hash: deck_hash.clone(),
                deck_cards: canonicalDeckSlots(&run.deck),
                sparks_3star: run.sparks.total_3star_count,
                white_sparks: run.sparks.white_count,
                luck_score: round2(luck),
                completed_at: run.completed_at.clone(),
            });

            // Deck aggregation
            if !deck_hash.is_empty() {
                let d = deck_map.entry(deck_hash.clone()).or_insert_with(|| {
                    let canonical = canonicalDeckSlots(&run.deck);
                    let type_counts = computeDeckTypeCounts(&canonical, &self.card_types);
                    DeckAcc {
                        cards: canonical,
                        type_counts,
                        score_floor: i64::MAX,
                        ..DeckAcc::default()
                    }
                });
                d.scenarios.insert(run.scenario_id);
                if run.card_id > 0 {
                    d.trainees.insert(run.card_id);
                }
                d.runs += 1;
                if run.run_mode == "independent" {
                    d.independent_runs += 1;
                } else {
                    d.manual_runs += 1;
                }
                d.players.insert(run.account_hash.clone());
                d.scores.push(run.rank_score as f64);
                d.best_score = d.best_score.max(run.rank_score);
                d.score_floor = d.score_floor.min(run.rank_score);
                d.best_stat_sum = d.best_stat_sum.max(stat_sum);
                d.stat_sum_total += f64::from(stat_sum);
                for i in 0..5 {
                    d.stats_total[i] += f64::from(run.stats[i]);
                }
                d.sp_total += f64::from(run.unspent_sp);
                d.races_total += f64::from(run.races_run);
                d.fans_total += run.fans as f64;
                d.best_fans = d.best_fans.max(run.fans);
                d.sparks_3star_total += f64::from(run.sparks.total_3star_count);
                d.parse_pct_total += parse_pct;
                if let Some(ref tel) = run.telemetry {
                    for &sid in tel.hinted_skills.keys() {
                        d.hinted_skills.insert(sid);
                    }
                }
                pushTopSample(&mut d.sample_runs, run.rank_score, run.run_id.clone(), 5);
            }

            // Support card aggregation (both specific LB and rolled-up LB = -1)
            let unique_deck_ids: Vec<DeckCardSlot> = {
                let mut seen = HashSet::new();
                run.deck
                    .iter()
                    .filter(|s| s.card_id > 0 && seen.insert(s.card_id))
                    .cloned()
                    .collect()
            };
            for slot in &unique_deck_ids {
                let card_tel = run.telemetry.as_ref().and_then(|t| {
                    t.card_contributions
                        .iter()
                        .find(|c| c.support_card_id == slot.card_id)
                });

                for lb_key in [slot.limit_break.clamp(0, 4), -1] {
                    let acc = card_lb_map
                        .entry((slot.card_id, run.scenario_id, lb_key))
                        .or_default();
                    acc.runs += 1;
                    acc.scores.push(run.rank_score as f64);
                    acc.best_score = acc.best_score.max(run.rank_score);
                    acc.stat_sum_total += f64::from(stat_sum);
                    acc.races_total += f64::from(run.races_run);
                    pushTopSample(&mut acc.top_runs, run.rank_score, run.run_id.clone(), 5);

                    for partner in &unique_deck_ids {
                        if partner.card_id != slot.card_id {
                            let entry = acc.co_cards.entry(partner.card_id).or_insert((0, 0.0));
                            entry.0 += 1;
                            entry.1 += run.rank_score as f64;
                        }
                    }

                    if let Some(ref tel) = run.telemetry {
                        acc.turn_log_runs += 1;
                        for (&skill_id, &lvl) in &tel.hinted_skills {
                            let entry = acc.skill_hints.entry(skill_id).or_insert((0, 0));
                            entry.0 += 1;
                            entry.1 += lvl.max(1) as u64;
                        }
                    }

                    if let Some(ct) = card_tel {
                        acc.appearances_total += u64::from(ct.appearances);
                        acc.specialty_total += u64::from(ct.specialty_appearances);
                        acc.rainbow_turns_total += u64::from(ct.rainbow_turns);
                        if let Some(b24) = ct.bond_at_turn_24 {
                            acc.bond_24_sum += f64::from(b24);
                            acc.bond_24_count += 1;
                        }
                        if let Some(t80) = ct.turn_to_orange_bond {
                            acc.turns_to_orange.push(f64::from(t80));
                        }
                        for i in 0..5 {
                            acc.attributed_stat_gain[i] += ct.attributed_stat_gain[i];
                        }
                        acc.attributed_sp_gain += ct.attributed_sp_gain;
                    }
                }
            }

            // Trainee aggregation
            if run.card_id > 0 {
                let tr = trainee_map
                    .entry((run.card_id, run.scenario_id))
                    .or_default();
                tr.runs += 1;
                tr.players.insert(run.account_hash.clone());
                tr.scores.push(run.rank_score as f64);
                tr.best_score = tr.best_score.max(run.rank_score);
                tr.stat_sum_total += f64::from(stat_sum);
                for i in 0..5 {
                    tr.stats_total[i] += f64::from(run.stats[i]);
                }
                tr.races_total += f64::from(run.races_run);
                tr.fans_total += run.fans as f64;
                if run.sparks.total_3star_count > 0 {
                    tr.runs_with_3star += 1;
                }
                if !deck_hash.is_empty() {
                    *tr.deck_counts.entry(deck_hash).or_insert(0) += 1;
                }
                for slot in &unique_deck_ids {
                    *tr.card_counts.entry(slot.card_id).or_insert(0) += 1;
                }
                if let Some(ref tel) = run.telemetry {
                    for &sid in tel.hinted_skills.keys() {
                        *tr.skill_counts.entry(sid).or_insert(0) += 1;
                    }
                }
            }
        }

        // Build Scenario Overview & Benchmarks
        let mut scenario_overviews = Vec::with_capacity(scenarios.len());
        let mut scenario_benchmarks = Vec::with_capacity(scenarios.len());
        for (&sid, sc) in &scenarios {
            let n = sc.total_runs.max(1) as f64;
            let score_band = computePercentiles(&sc.scores);
            let stat_band = computePercentiles(&sc.stat_sums);
            scenario_overviews.push(ScenarioOverviewRow {
                scenario_id: sid,
                total_runs: sc.total_runs,
                manual_runs: sc.manual_runs,
                independent_runs: sc.independent_runs,
                turn_log_runs: sc.turn_log_runs,
                unique_players: sc.players.len() as u64,
                unique_decks: sc.decks.len() as u64,
                best_score: sc.best_score,
                avg_score: round1(sc.scores.iter().sum::<f64>() / n),
                score_percentiles: score_band.clone(),
                avg_stat_sum: round1(sc.stat_sums.iter().sum::<f64>() / n),
                avg_unspent_sp: round1(sc.sp_sum / n),
                avg_races: round1(sc.races_sum / n),
                best_fans: sc.best_fans,
            });

            let turn_curves: Vec<TurnPercentilePoint> = sc
                .turns
                .iter()
                .map(|(&turn, tb)| {
                    let mut stats_p50 = [0.0; 5];
                    let mut stats_p90 = [0.0; 5];
                    for i in 0..5 {
                        let b = computePercentiles(&tb.stats[i]);
                        stats_p50[i] = b.p50;
                        stats_p90[i] = b.p90;
                    }
                    let sp_band = computePercentiles(&tb.sps);
                    let fans_band = computePercentiles(&tb.fans);
                    let bond_band = computePercentiles(&tb.orange_bonds);
                    TurnPercentilePoint {
                        turn,
                        sample_count: tb.stat_sums.len() as u64,
                        stat_sum: computePercentiles(&tb.stat_sums),
                        score: computePercentiles(&tb.scores),
                        stats_p50,
                        stats_p90,
                        sp_p50: sp_band.p50,
                        sp_p90: sp_band.p90,
                        fans_p50: fans_band.p50,
                        orange_bonds_p50: bond_band.p50,
                    }
                })
                .collect();

            let phase_names = ["Junior", "Classic", "Senior", "Finals"];
            let phase_benchmarks: Vec<PhaseBenchmark> = sc
                .phases
                .iter()
                .enumerate()
                .map(|(idx, p)| {
                    let t = p.turns.max(1) as f64;
                    let tr = p.trainings.max(1) as f64;
                    PhaseBenchmark {
                        phase: phase_names[idx].to_string(),
                        train_pct: round1(p.trainings as f64 * 100.0 / t),
                        rest_pct: round1(p.rests as f64 * 100.0 / t),
                        race_pct: round1(p.races as f64 * 100.0 / t),
                        recreation_pct: round1(p.recreations as f64 * 100.0 / t),
                        infirmary_pct: round1(p.infirmaries as f64 * 100.0 / t),
                        rainbow_rate_pct: round1(p.rainbows as f64 * 100.0 / tr),
                        avg_stat_gain_per_turn: round1(p.stat_gain_sum as f64 / t),
                    }
                })
                .collect();

            scenario_benchmarks.push(ScenarioBenchmarks {
                scenario_id: sid,
                sample_runs: sc.total_runs,
                turn_log_runs: sc.turn_log_runs,
                score_percentiles: score_band,
                stat_sum_percentiles: stat_band,
                turn_curves,
                phase_benchmarks,
            });
        }

        // Build Decks output
        let mut decks: Vec<DeckPerformanceRow> = deck_map
            .into_iter()
            .map(|(deck_hash, d)| {
                let n = d.runs.max(1) as f64;
                let band = computePercentiles(&d.scores);
                let mut avg_stats = [0.0; 5];
                for (avg, total) in avg_stats.iter_mut().zip(d.stats_total.iter()) {
                    *avg = round1(*total / n);
                }
                DeckPerformanceRow {
                    deck_hash,
                    type_label: formatDeckTypeLabel(&d.type_counts),
                    type_counts: d.type_counts,
                    cards: d.cards,
                    scenarios: d.scenarios.into_iter().collect(),
                    trainees: d.trainees.into_iter().collect(),
                    runs: d.runs,
                    manual_runs: d.manual_runs,
                    independent_runs: d.independent_runs,
                    unique_players: d.players.len() as u64,
                    best_score: d.best_score,
                    avg_score: round1(d.scores.iter().sum::<f64>() / n),
                    p50_score: band.p50,
                    p90_score: band.p90,
                    score_floor: if d.score_floor == i64::MAX {
                        0
                    } else {
                        d.score_floor
                    },
                    best_stat_sum: d.best_stat_sum,
                    avg_stat_sum: round1(d.stat_sum_total / n),
                    avg_stats,
                    avg_unspent_sp: round1(d.sp_total / n),
                    avg_races: round1(d.races_total / n),
                    best_fans: d.best_fans,
                    avg_fans: round1(d.fans_total / n),
                    avg_3star_sparks: round2(d.sparks_3star_total / n),
                    avg_parse_pct: round1(d.parse_pct_total / n),
                    hinted_skill_ids: d.hinted_skills.into_iter().collect(),
                    sample_run_ids: d.sample_runs.into_iter().map(|(_, id)| id).collect(),
                }
            })
            .collect();
        decks.sort_by(|a, b| {
            b.runs
                .cmp(&a.runs)
                .then_with(|| b.best_score.cmp(&a.best_score))
        });

        // Build Support Cards output (with LB breakdown attached to each row)
        let mut lb_slices_by_card_scen: HashMap<(i32, i32), Vec<CardLimitBreakSlice>> =
            HashMap::new();
        for (&(card_id, sid, lb), acc) in &card_lb_map {
            if lb < 0 {
                continue;
            }
            let n = acc.runs.max(1) as f64;
            let avg_score = acc.scores.iter().sum::<f64>() / n;
            let sc_avg = scenario_avg_score.get(&sid).copied().unwrap_or(avg_score);
            let band = computePercentiles(&acc.scores);
            lb_slices_by_card_scen
                .entry((card_id, sid))
                .or_default()
                .push(CardLimitBreakSlice {
                    limit_break: lb,
                    runs: acc.runs,
                    avg_score: round1(avg_score),
                    p90_score: band.p90,
                    avg_stat_sum: round1(acc.stat_sum_total / n),
                    score_lift: round1(avg_score - sc_avg),
                });
        }
        for slices in lb_slices_by_card_scen.values_mut() {
            slices.sort_by_key(|s| s.limit_break);
        }

        // Snapshot card-wide (all-LB) turn-log counts & skill hint totals so per-LB excess rates
        // compare strictly against scenario runs WITHOUT this card at ANY limit break.
        let card_all_lb_hints: HashMap<(i32, i32), (u64, HashMap<i32, u64>)> = card_lb_map
            .iter()
            .filter(|(&(_, _, lb), _)| lb == -1)
            .map(|(&(card_id, sid, _), acc)| {
                let skill_counts: HashMap<i32, u64> = acc
                    .skill_hints
                    .iter()
                    .map(|(&sk, &(seen, _))| (sk, seen))
                    .collect();
                ((card_id, sid), (acc.turn_log_runs, skill_counts))
            })
            .collect();

        let mut card_rows: Vec<SupportCardAnalyticsRow> = card_lb_map
            .into_iter()
            .map(|((card_id, sid, lb), acc)| {
                let n = acc.runs.max(1) as f64;
                let tl_n = acc.turn_log_runs.max(1) as f64;
                let sc = scenarios.get(&sid);
                let sc_runs = sc.map_or(1, |s| s.total_runs.max(1)) as f64;
                let sc_parsed_tl_runs = sc.map_or(0, |s| s.parsed_telemetry_runs);
                let (card_all_tl_runs, card_all_skill_seen) = card_all_lb_hints
                    .get(&(card_id, sid))
                    .map(|(tl, map)| (*tl, Some(map)))
                    .unwrap_or((acc.turn_log_runs, None));
                let avg_score = acc.scores.iter().sum::<f64>() / n;
                let sc_avg = scenario_avg_score.get(&sid).copied().unwrap_or(avg_score);
                let band = computePercentiles(&acc.scores);

                let mut attributed_stat_gain_per_run = [0.0; 5];
                if acc.turn_log_runs > 0 {
                    for (avg, total) in attributed_stat_gain_per_run
                        .iter_mut()
                        .zip(acc.attributed_stat_gain.iter())
                    {
                        *avg = round1(*total / tl_n);
                    }
                }

                // Compute excess hint rates compared against parsed scenario runs WITHOUT this card (any LB)
                let mut hint_rates: Vec<CardSkillHintStat> = acc
                    .skill_hints
                    .iter()
                    .filter_map(|(&skill_id, &(seen, lvl_sum))| {
                        if acc.turn_log_runs == 0 || seen == 0 {
                            return None;
                        }
                        let rate = seen as f64 * 100.0 / tl_n;
                        let total_sc_seen = sc
                            .and_then(|s| s.skill_run_counts.get(&skill_id))
                            .copied()
                            .unwrap_or(seen);
                        let card_total_seen = card_all_skill_seen
                            .and_then(|m| m.get(&skill_id).copied())
                            .unwrap_or(seen);
                        let without_runs = sc_parsed_tl_runs.saturating_sub(card_all_tl_runs);
                        let without_seen = total_sc_seen.saturating_sub(card_total_seen);
                        let baseline = if without_runs > 0 {
                            without_seen as f64 * 100.0 / without_runs as f64
                        } else {
                            0.0
                        };
                        let excess = (rate - baseline).max(0.0);
                        Some(CardSkillHintStat {
                            skill_id,
                            runs_seen: seen,
                            rate_pct: round1(rate),
                            baseline_rate_pct: round1(baseline),
                            excess_rate_pct: round1(excess),
                            avg_hint_level: round2(lvl_sum as f64 / seen as f64),
                        })
                    })
                    .collect();
                hint_rates.sort_by(|a, b| {
                    b.excess_rate_pct
                        .total_cmp(&a.excess_rate_pct)
                        .then_with(|| b.rate_pct.total_cmp(&a.rate_pct))
                });
                hint_rates.truncate(16);

                let mut synergies: Vec<CardSynergyEntry> = acc
                    .co_cards
                    .into_iter()
                    .map(|(partner_card_id, (co_runs, score_sum))| CardSynergyEntry {
                        partner_card_id,
                        co_runs,
                        avg_score: round1(score_sum / co_runs.max(1) as f64),
                    })
                    .collect();
                synergies.sort_by(|a, b| {
                    b.co_runs
                        .cmp(&a.co_runs)
                        .then_with(|| b.avg_score.total_cmp(&a.avg_score))
                });
                synergies.truncate(6);

                let specialty_rate_pct = if acc.appearances_total > 0 {
                    round1(acc.specialty_total as f64 * 100.0 / acc.appearances_total as f64)
                } else {
                    0.0
                };
                let avg_bond_at_turn_24 = (acc.bond_24_count > 0)
                    .then(|| round1(acc.bond_24_sum / acc.bond_24_count as f64));
                let median_turn_to_orange_bond = (!acc.turns_to_orange.is_empty())
                    .then(|| computePercentiles(&acc.turns_to_orange).p50);

                SupportCardAnalyticsRow {
                    support_card_id: card_id,
                    card_type: cardTypeName(*self.card_types.get(&(card_id as u32)).unwrap_or(&99))
                        .to_string(),
                    scenario_id: sid,
                    limit_break: lb,
                    runs: acc.runs,
                    turn_log_runs: acc.turn_log_runs,
                    usage_share_pct: round1(acc.runs as f64 * 100.0 / sc_runs),
                    avg_score: round1(avg_score),
                    p90_score: band.p90,
                    best_score: acc.best_score,
                    score_lift_vs_scenario: round1(avg_score - sc_avg),
                    avg_stat_sum: round1(acc.stat_sum_total / n),
                    avg_races: round1(acc.races_total / n),
                    avg_appearances_per_run: if acc.turn_log_runs > 0 {
                        round1(acc.appearances_total as f64 / tl_n)
                    } else {
                        0.0
                    },
                    specialty_rate_pct,
                    rainbow_turns_per_run: if acc.turn_log_runs > 0 {
                        round1(acc.rainbow_turns_total as f64 / tl_n)
                    } else {
                        0.0
                    },
                    avg_bond_at_turn_24,
                    median_turn_to_orange_bond,
                    attributed_stat_gain_per_run,
                    attributed_sp_gain_per_run: if acc.turn_log_runs > 0 {
                        round1(acc.attributed_sp_gain / tl_n)
                    } else {
                        0.0
                    },
                    hint_rates,
                    top_synergies: synergies,
                    lb_breakdown: lb_slices_by_card_scen
                        .get(&(card_id, sid))
                        .cloned()
                        .unwrap_or_default(),
                    top_run_ids: acc.top_runs.into_iter().map(|(_, id)| id).collect(),
                }
            })
            .collect();
        card_rows.sort_by(|a, b| {
            b.runs
                .cmp(&a.runs)
                .then_with(|| b.avg_score.total_cmp(&a.avg_score))
        });

        // Build Trainees output
        let mut trainees: Vec<TraineeMetaRow> = trainee_map
            .into_iter()
            .map(|((card_id, sid), tr)| {
                let n = tr.runs.max(1) as f64;
                let band = computePercentiles(&tr.scores);
                let mut avg_stats = [0.0; 5];
                for (avg, total) in avg_stats.iter_mut().zip(tr.stats_total.iter()) {
                    *avg = round1(*total / n);
                }
                let mut top_decks: Vec<(String, u64)> = tr.deck_counts.into_iter().collect();
                top_decks.sort_by(|a, b| b.1.cmp(&a.1));
                let mut top_cards: Vec<(i32, u64)> = tr.card_counts.into_iter().collect();
                top_cards.sort_by(|a, b| b.1.cmp(&a.1));
                let mut top_skills: Vec<(i32, f64)> = tr
                    .skill_counts
                    .into_iter()
                    .map(|(skill_id, cnt)| (skill_id, round1(cnt as f64 * 100.0 / n)))
                    .collect();
                top_skills.sort_by(|a, b| b.1.total_cmp(&a.1));
                top_skills.truncate(12);

                TraineeMetaRow {
                    card_id,
                    scenario_id: sid,
                    runs: tr.runs,
                    unique_players: tr.players.len() as u64,
                    best_score: tr.best_score,
                    avg_score: round1(tr.scores.iter().sum::<f64>() / n),
                    p50_score: band.p50,
                    p90_score: band.p90,
                    avg_stat_sum: round1(tr.stat_sum_total / n),
                    avg_stats,
                    avg_races: round1(tr.races_total / n),
                    avg_fans: round1(tr.fans_total / n),
                    spark_3star_rate_pct: round1(tr.runs_with_3star as f64 * 100.0 / n),
                    top_deck_hashes: top_decks.into_iter().take(5).map(|(h, _)| h).collect(),
                    top_card_ids: top_cards.into_iter().take(10).map(|(id, _)| id).collect(),
                    top_hinted_skills: top_skills,
                }
            })
            .collect();
        trainees.sort_by(|a, b| {
            b.runs
                .cmp(&a.runs)
                .then_with(|| b.best_score.cmp(&a.best_score))
        });

        // Build recent & 30d top feeds
        let mut latest_runs = feed_rows.clone();
        latest_runs.sort_by(|a, b| b.completed_at.cmp(&a.completed_at));
        let overview_latest: Vec<TrainingRunFeedRow> =
            latest_runs.iter().take(12).cloned().collect();

        let mut top_score = feed_rows;
        top_score.sort_by(|a, b| b.rank_score.cmp(&a.rank_score));
        let cutoff_30d = Utc::now() - Duration::days(30);
        let top_runs_30d: Vec<TrainingRunFeedRow> = top_score
            .iter()
            .filter(|row| {
                DateTime::parse_from_rfc3339(&row.completed_at)
                    .map(|dt| dt.with_timezone(&Utc) >= cutoff_30d)
                    .unwrap_or(false)
            })
            .take(12)
            .cloned()
            .collect();

        latest_runs.truncate(MAX_RECENT_RUNS_FEED);

        let files = vec![
            "overview.json.gz".to_string(),
            "decks.json.gz".to_string(),
            "cards.json.gz".to_string(),
            "benchmarks.json.gz".to_string(),
            "trainees.json.gz".to_string(),
            "runs.json.gz".to_string(),
        ];

        CompiledTrainingBundle {
            manifest: TrainingManifestOutput {
                schema_version: TRAINING_SCHEMA_VERSION,
                generated_at: generated_at.clone(),
                dataset_version: self.dataset_version.clone(),
                total_runs,
                manual_runs,
                independent_runs,
                turns_analyzed,
                files,
            },
            overview: TrainingOverviewOutput {
                schema_version: TRAINING_SCHEMA_VERSION,
                generated_at: generated_at.clone(),
                dataset_version: self.dataset_version.clone(),
                total_runs,
                manual_runs,
                independent_runs,
                turn_log_runs,
                turns_analyzed,
                unique_players: all_players.len() as u64,
                unique_decks: all_decks.len() as u64,
                best_score,
                best_stat_sum,
                best_fans,
                scenarios: scenario_overviews,
                latest_runs: overview_latest,
                top_runs_30d,
            },
            decks: DecksOutput {
                schema_version: TRAINING_SCHEMA_VERSION,
                generated_at: generated_at.clone(),
                total_decks: decks.len(),
                decks,
            },
            cards: SupportCardsOutput {
                schema_version: TRAINING_SCHEMA_VERSION,
                generated_at: generated_at.clone(),
                total_rows: card_rows.len(),
                cards: card_rows,
            },
            benchmarks: BenchmarksOutput {
                schema_version: TRAINING_SCHEMA_VERSION,
                generated_at: generated_at.clone(),
                scenarios: scenario_benchmarks,
            },
            trainees: TraineesOutput {
                schema_version: TRAINING_SCHEMA_VERSION,
                generated_at: generated_at.clone(),
                trainees,
            },
            runs: RunsFeedOutput {
                schema_version: TRAINING_SCHEMA_VERSION,
                generated_at,
                total_runs: latest_runs.len(),
                runs: latest_runs,
            },
        }
    }
}

pub fn canonicalDeckSlots(deck: &[DeckCardSlot]) -> Vec<DeckCardSlot> {
    let mut slots: Vec<DeckCardSlot> = deck.iter().filter(|s| s.card_id > 0).cloned().collect();
    slots.sort_by_key(|s| (s.card_id, s.limit_break));
    slots
}

pub fn canonicalDeckHash(deck: &[DeckCardSlot]) -> String {
    let slots = canonicalDeckSlots(deck);
    if slots.is_empty() {
        return String::new();
    }
    let key = slots
        .iter()
        .map(|s| format!("{}:{}", s.card_id, s.limit_break.clamp(0, 4)))
        .collect::<Vec<_>>()
        .join(",");
    let digest = Sha256::digest(key.as_bytes());
    hex::encode(&digest[..4])
}

/// Computes a log-rarity spark luck score (0..100+ scale) from blue/pink/green/white stars.
pub fn computeSparkLuckScore(sparks: &SparkSummary) -> f64 {
    let blue_pts = match sparks.blue_stars {
        3 => 28.0,
        2 => 10.0,
        1 => 3.0,
        _ => 0.0,
    };
    let pink_pts = match sparks.pink_stars {
        3 => 24.0,
        2 => 9.0,
        1 => 3.0,
        _ => 0.0,
    };
    let green_pts = match sparks.green_stars {
        3 => 16.0,
        2 => 6.0,
        1 => 2.0,
        _ => 0.0,
    };
    let white_pts =
        (f64::from(sparks.white_count) * 2.2) + (f64::from(sparks.white_3star_count) * 6.5);
    let combo_bonus = if sparks.blue_stars == 3 && sparks.pink_stars == 3 {
        15.0
    } else {
        0.0
    };
    blue_pts + pink_pts + green_pts + white_pts + combo_bonus
}

pub fn computePercentiles(values: &[f64]) -> PercentileBand {
    if values.is_empty() {
        return PercentileBand::default();
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    PercentileBand {
        p10: round1(percentileSorted(&sorted, 0.10)),
        p25: round1(percentileSorted(&sorted, 0.25)),
        p50: round1(percentileSorted(&sorted, 0.50)),
        p75: round1(percentileSorted(&sorted, 0.75)),
        p90: round1(percentileSorted(&sorted, 0.90)),
        p95: round1(percentileSorted(&sorted, 0.95)),
        p99: round1(percentileSorted(&sorted, 0.99)),
    }
}

fn percentileSorted(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    if sorted.len() == 1 {
        return sorted[0];
    }
    let pos = q.clamp(0.0, 1.0) * (sorted.len() - 1) as f64;
    let lo = pos.floor() as usize;
    let hi = pos.ceil() as usize;
    let frac = pos - lo as f64;
    sorted[lo] + (sorted[hi] - sorted[lo]) * frac
}

pub fn computeParsePercentile(sorted_scores: &[f64], value: f64) -> f64 {
    if sorted_scores.is_empty() {
        return 50.0;
    }
    if sorted_scores.len() == 1 {
        return 100.0;
    }
    let idx = sorted_scores.partition_point(|&v| v < value);
    let pct = (idx as f64 * 100.0) / (sorted_scores.len() - 1) as f64;
    pct.clamp(0.0, 100.0)
}

fn computeDeckTypeCounts(deck: &[DeckCardSlot], card_types: &HashMap<u32, u32>) -> [u8; 7] {
    let mut counts = [0u8; 7];
    for slot in deck {
        match card_types.get(&(slot.card_id as u32)).copied() {
            Some(0) => counts[0] += 1, // Spd
            Some(1) => counts[1] += 1, // Sta
            Some(2) => counts[2] += 1, // Pow
            Some(3) => counts[3] += 1, // Gut
            Some(4) => counts[4] += 1, // Wit
            Some(5) => counts[5] += 1, // Friend
            Some(6) => counts[6] += 1, // Group
            _ => {}
        }
    }
    counts
}

fn formatDeckTypeLabel(counts: &[u8; 7]) -> String {
    const LABELS: [&str; 7] = ["Spd", "Sta", "Pow", "Gut", "Wit", "Frd", "Grp"];
    let parts: Vec<String> = counts
        .iter()
        .enumerate()
        .filter(|(_, &c)| c > 0)
        .map(|(i, &c)| format!("{c}{}", LABELS[i]))
        .collect();
    if parts.is_empty() {
        "Custom".to_string()
    } else {
        parts.join(" ")
    }
}

fn cardTypeName(raw: u32) -> &'static str {
    match raw {
        0 => "speed",
        1 => "stamina",
        2 => "power",
        3 => "guts",
        4 => "wit",
        5 => "friend",
        6 => "group",
        _ => "unknown",
    }
}

fn pushTopSample(buf: &mut Vec<(i64, String)>, score: i64, id: String, cap: usize) {
    buf.push((score, id));
    buf.sort_by(|a, b| b.0.cmp(&a.0));
    if buf.len() > cap {
        buf.truncate(cap);
    }
}

fn round1(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::training::{CardRunTelemetry, ParentRecord, RunExecutionTelemetry};

    fn sampleRun(
        id: &str,
        acct: &str,
        scenario_id: i32,
        score: i64,
        deck: Vec<DeckCardSlot>,
        hints: BTreeMap<i32, i32>,
    ) -> NormalizedTrainingRun {
        let card_contribs = deck
            .iter()
            .map(|s| CardRunTelemetry {
                support_card_id: s.card_id,
                limit_break: s.limit_break,
                appearances: 30,
                specialty_appearances: 14,
                selected_appearances: 12,
                rainbow_turns: 7,
                bond_at_turn_24: Some(82),
                turn_to_orange_bond: Some(21),
                attributed_stat_gain: [180.0, 20.0, 90.0, 10.0, 40.0],
                attributed_sp_gain: 110.0,
                hints_attributed: 2,
            })
            .collect();
        NormalizedTrainingRun {
            run_id: id.to_string(),
            account_hash: acct.to_string(),
            public_player_name: Some(format!("Player_{acct}")),
            share_id: Some(format!("sh_{id}")),
            visibility: "public".to_string(),
            card_id: 100601,
            scenario_id,
            region: "global".to_string(),
            run_mode: "manual".to_string(),
            status: "completed".to_string(),
            has_turn_log: true,
            turn_count: 72,
            rank_score: score,
            stats: [1200, 800, 1000, 500, 900],
            unspent_sp: 1800,
            races_run: 14,
            fans: 240_000,
            deck,
            parents: vec![ParentRecord {
                trained_chara_id: Some(9001),
                card_id: 100401,
                lender_account_id: Some("888777666".to_string()),
                lender_name: Some("TopLender".to_string()),
                is_borrowed: true,
                rank_score: Some(22000),
                blue_stars: 3,
                pink_stars: 3,
                green_stars: 2,
                white_count: 8,
                factor_ids: vec![101, 202],
            }],
            sparks: SparkSummary {
                blue_stat: Some("speed".to_string()),
                blue_stars: 3,
                pink_type: Some("mile".to_string()),
                pink_stars: 3,
                green_stars: 2,
                white_count: 6,
                white_3star_count: 2,
                skill_spark_ids: vec![20013],
                total_3star_count: 4,
            },
            luck_score: None,
            started_at: Some("2026-12-04T10:00:00Z".to_string()),
            completed_at: "2026-12-04T10:25:00Z".to_string(),
            telemetry: Some(RunExecutionTelemetry {
                card_contributions: card_contribs,
                hinted_skills: hints,
                ..RunExecutionTelemetry::default()
            }),
        }
    }

    #[test]
    fn compilesAllFlywheelDatasetsWithExcessHintRatesAndParsePercentiles() {
        let mut types = HashMap::new();
        types.insert(30028, 0); // Spd
        types.insert(30037, 4); // Wit
        types.insert(30016, 5); // Friend

        let mut compiler = TrainingCompiler::new("2026-12-05".to_string(), types);

        let deck_a = vec![
            DeckCardSlot {
                card_id: 30028,
                limit_break: 4,
            },
            DeckCardSlot {
                card_id: 30037,
                limit_break: 4,
            },
        ];
        let deck_b = vec![
            DeckCardSlot {
                card_id: 30016,
                limit_break: 4,
            },
            DeckCardSlot {
                card_id: 30037,
                limit_break: 2,
            },
        ];

        let mut hints_a = BTreeMap::new();
        hints_a.insert(20013, 3);
        let hints_b = BTreeMap::new();

        compiler.pushRun(sampleRun(
            "r1",
            "a1",
            5,
            22000,
            deck_a.clone(),
            hints_a.clone(),
        ));
        compiler.pushRun(sampleRun("r2", "a2", 5, 24000, deck_a, hints_a));
        compiler.pushRun(sampleRun("r3", "a3", 5, 18000, deck_b, hints_b));

        let bundle = compiler.compile();
        assert_eq!(bundle.overview.total_runs, 3);
        assert_eq!(bundle.overview.unique_players, 3);
        assert_eq!(bundle.overview.unique_decks, 2);
        assert_eq!(bundle.overview.best_score, 24000);

        // Card 30028 (present in r1, r2 with skill 20013; absent in r3 without 20013) -> 100% rate vs 0% baseline = 100% excess!
        let card_30028 = bundle
            .cards
            .cards
            .iter()
            .find(|c| c.support_card_id == 30028 && c.limit_break == -1)
            .expect("30028 rollup present");
        assert_eq!(card_30028.runs, 2);
        assert!(card_30028.score_lift_vs_scenario > 0.0);
        let hint = card_30028
            .hint_rates
            .iter()
            .find(|h| h.skill_id == 20013)
            .expect("skill 20013 attributed");
        assert_eq!(hint.rate_pct, 100.0);
        assert_eq!(hint.baseline_rate_pct, 0.0);
        assert_eq!(hint.excess_rate_pct, 100.0);

        // Parse percentiles: r2 (24000) should be 100.0, r3 (18000) should be 0.0
        let r2 = bundle.runs.runs.iter().find(|r| r.run_id == "r2").unwrap();
        let r3 = bundle.runs.runs.iter().find(|r| r.run_id == "r3").unwrap();
        assert_eq!(r2.parse_pct, 100.0);
        assert_eq!(r3.parse_pct, 0.0);
    }

    #[test]
    fn filtersTopRuns30dStrictlyAndExcludesSameCardOtherLbsFromExcessHintBaseline() {
        let mut types = HashMap::new();
        types.insert(30028, 0);
        types.insert(30037, 4);

        let mut compiler = TrainingCompiler::new("2026-12-05".to_string(), types);
        let mut hints = BTreeMap::new();
        hints.insert(200132, 2);

        // Old high-score run (> 30 days ago): must NOT appear in top_runs_30d!
        let mut old_run = sampleRun(
            "old-high",
            "a0",
            5,
            30000,
            vec![DeckCardSlot {
                card_id: 30028,
                limit_break: 4,
            }],
            hints.clone(),
        );
        old_run.completed_at = (Utc::now() - Duration::days(45)).to_rfc3339();

        // Recent run with same card at LB2 (still gives skill 200132!)
        let mut recent_lb2 = sampleRun(
            "recent-lb2",
            "a1",
            5,
            21000,
            vec![DeckCardSlot {
                card_id: 30028,
                limit_break: 2,
            }],
            hints,
        );
        recent_lb2.completed_at = (Utc::now() - Duration::days(2)).to_rfc3339();

        // Recent run WITHOUT card 30028 and WITHOUT skill 200132
        let mut recent_without = sampleRun(
            "recent-no-card",
            "a2",
            5,
            19000,
            vec![DeckCardSlot {
                card_id: 30037,
                limit_break: 4,
            }],
            BTreeMap::new(),
        );
        recent_without.completed_at = (Utc::now() - Duration::days(1)).to_rfc3339();

        compiler.pushRun(old_run);
        compiler.pushRun(recent_lb2);
        compiler.pushRun(recent_without);

        let bundle = compiler.compile();
        // top_runs_30d excludes the 45-day-old run
        assert!(bundle
            .overview
            .top_runs_30d
            .iter()
            .all(|r| r.run_id != "old-high"));
        assert_eq!(bundle.overview.top_runs_30d[0].run_id, "recent-lb2");

        // Card 30028 at LB4 must see 0% baseline (since the ONLY run without card 30028 had no hint),
        // NOT contaminated by recent_lb2 which also had card 30028!
        let lb4_row = bundle
            .cards
            .cards
            .iter()
            .find(|c| c.support_card_id == 30028 && c.limit_break == 4)
            .expect("30028 LB4 row");
        let h = lb4_row
            .hint_rates
            .iter()
            .find(|x| x.skill_id == 200132)
            .expect("hint 200132");
        assert_eq!(h.baseline_rate_pct, 0.0);
        assert_eq!(h.excess_rate_pct, 100.0);
    }

    #[test]
    fn unparsedTurnLogRunsDoNotDiluteExcessHintBaseline() {
        let mut types = HashMap::new();
        types.insert(30028, 0);
        types.insert(30037, 4);

        let mut compiler = TrainingCompiler::new("2026-12-05".to_string(), types);
        let mut generic_hint = BTreeMap::new();
        generic_hint.insert(200132, 1);

        // 1 parsed run WITH card 30028 + skill 200132
        compiler.pushRun(sampleRun(
            "parsed-with",
            "a1",
            5,
            22000,
            vec![DeckCardSlot {
                card_id: 30028,
                limit_break: 4,
            }],
            generic_hint.clone(),
        ));
        // 1 parsed run WITHOUT card 30028 that ALSO has skill 200132 (so true baseline = 100%, excess = 0%)
        compiler.pushRun(sampleRun(
            "parsed-without",
            "a2",
            5,
            21000,
            vec![DeckCardSlot {
                card_id: 30037,
                limit_break: 4,
            }],
            generic_hint,
        ));
        // 10 unparsed runs (`has_turn_log = true`, `telemetry = None`) capped by max_turn_fetches
        for i in 0..10 {
            let mut unparsed = sampleRun(
                &format!("unparsed-{i}"),
                &format!("u{i}"),
                5,
                20000,
                vec![DeckCardSlot {
                    card_id: 30037,
                    limit_break: 4,
                }],
                BTreeMap::new(),
            );
            unparsed.has_turn_log = true;
            unparsed.telemetry = None;
            compiler.pushRun(unparsed);
        }

        let bundle = compiler.compile();
        let row = bundle
            .cards
            .cards
            .iter()
            .find(|c| c.support_card_id == 30028 && c.limit_break == -1)
            .expect("30028 row");
        let hint = row
            .hint_rates
            .iter()
            .find(|h| h.skill_id == 200132)
            .expect("hint 200132");
        assert_eq!(hint.rate_pct, 100.0);
        assert_eq!(hint.baseline_rate_pct, 100.0);
        assert_eq!(hint.excess_rate_pct, 0.0);
    }
}
