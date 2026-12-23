use serde_json::Value;
use std::collections::{BTreeMap, HashMap};

use crate::types::training::{
    CardRunTelemetry, DeckCardSlot, PhaseBreakdown, RunExecutionTelemetry, TurnActionKind,
    TurnSnapshot,
};

const FACILITY_COMMAND_IDS: [(i32, usize); 35] = [
    // URA / Unity Cup / Trackblazer / Grandmasters
    (101, 0),
    (105, 1),
    (102, 2),
    (103, 3),
    (106, 4),
    // Summer Camp
    (601, 0),
    (602, 1),
    (603, 2),
    (604, 3),
    (605, 4),
    // Trackblazer / Special variant
    (901, 0),
    (902, 1),
    (903, 2),
    (904, 3),
    (906, 4),
    // Grand Concert (Grand Live)
    (1101, 0),
    (1102, 1),
    (1103, 2),
    (1104, 3),
    (1105, 4),
    // Project L'Arc
    (2101, 0),
    (2102, 1),
    (2103, 2),
    (2104, 3),
    (2105, 4),
    // U.A.F. Ready GO!
    (2201, 0),
    (2202, 1),
    (2203, 2),
    (2204, 3),
    (2205, 4),
    // Great Food Festival
    (2301, 0),
    (2302, 1),
    (2303, 2),
    (2304, 3),
    (2305, 4),
];

const SCENARIO_DATASET_KEYS: [&str; 6] = [
    "venus_data_set",
    "sport_data_set",
    "arc_data_set",
    "live_data_set",
    "team_data_set",
    "free_data_set",
];

#[derive(Debug, Clone)]
struct OfferedFacility {
    facility: usize,
    gains: [i32; 5],
    sp_gain: i32,
    fail_rate: Option<i32>,
    partner_positions: Vec<i32>,
    hint_partner_positions: Vec<i32>,
}

#[derive(Debug, Clone)]
struct ExtractedTurnRaw {
    turn: i32,
    stats: [i32; 5],
    skill_points: i32,
    energy: i32,
    max_energy: i32,
    mood: i32,
    fans: i64,
    total_races: Option<i32>,
    conditions: Vec<i32>,
    evaluation_value: Option<i32>,
    explicit_action: Option<String>,
    offered_facilities: Vec<OfferedFacility>,
    bonds_by_target: HashMap<i32, i32>,
    skill_tips: BTreeMap<i32, i32>,
    had_race_event: bool,
}

/// Parses an ordered or unordered list of R2 turn JSON documents into structured FFLogs-style
/// execution telemetry, handling both lossless `cygames.single_mode.turn.v1` and fallback
/// `TrainingTurn` payloads.
pub fn parseTurnDocuments(
    turn_docs: &[Value],
    deck: &[DeckCardSlot],
    card_types: &HashMap<u32, u32>,
) -> RunExecutionTelemetry {
    let mut raw_turns: Vec<ExtractedTurnRaw> =
        turn_docs.iter().filter_map(extractRawTurn).collect();
    if raw_turns.is_empty() {
        return RunExecutionTelemetry::default();
    }

    raw_turns.sort_by_key(|t| t.turn);
    // Keep last observation per turn number if duplicates exist
    let mut deduped: Vec<ExtractedTurnRaw> = Vec::with_capacity(raw_turns.len());
    for item in raw_turns {
        if let Some(last) = deduped.last_mut() {
            if last.turn == item.turn {
                *last = item;
                continue;
            }
        }
        deduped.push(item);
    }

    let mut card_stats: Vec<CardRunTelemetry> = deck
        .iter()
        .map(|slot| CardRunTelemetry {
            support_card_id: slot.card_id,
            limit_break: slot.limit_break,
            ..CardRunTelemetry::default()
        })
        .collect();

    let mut turns_out = Vec::with_capacity(deduped.len());
    let mut hinted_skills: BTreeMap<i32, i32> = BTreeMap::new();
    let mut phases = [
        PhaseBreakdown::default(),
        PhaseBreakdown::default(),
        PhaseBreakdown::default(),
        PhaseBreakdown::default(),
    ];
    let mut total_rainbows = 0u32;
    let mut total_failures = 0u32;
    let mut risky_clicks = 0u32;
    let mut wasted_energy_turns = 0u32;
    let mut current_rainbow_streak = 0u32;
    let mut max_consecutive_rainbows = 0u32;

    for idx in 0..deduped.len() {
        let cur = &deduped[idx];
        let next = deduped.get(idx + 1);
        let prev = idx.checked_sub(1).and_then(|p| deduped.get(p));

        // Track deck card bond milestones and appearances on offered facilities
        let mut orange_bonds = 0i32;
        for (slot_idx, slot) in deck.iter().enumerate() {
            let pos = (slot_idx + 1) as i32;
            let bond = cur
                .bonds_by_target
                .get(&pos)
                .or_else(|| cur.bonds_by_target.get(&slot.card_id))
                .copied()
                .unwrap_or(0);
            if bond >= 80 {
                orange_bonds += 1;
                if let Some(entry) = card_stats.get_mut(slot_idx) {
                    if entry.turn_to_orange_bond.is_none() {
                        entry.turn_to_orange_bond = Some(cur.turn);
                    }
                }
            }
            if cur.turn <= 24 {
                if let Some(entry) = card_stats.get_mut(slot_idx) {
                    entry.bond_at_turn_24 = Some(bond);
                }
            }
        }

        let card_type_of = |slot_idx: usize| -> Option<usize> {
            let card_id = deck.get(slot_idx)?.card_id;
            let raw_type = *card_types.get(&(card_id as u32))?;
            (raw_type <= 4).then_some(raw_type as usize)
        };

        let mut seen_turn_slots = std::collections::HashSet::new();
        for fac in &cur.offered_facilities {
            for &partner_pos in &fac.partner_positions {
                if let Some(slot_idx) = resolveDeckSlotIndex(partner_pos, deck) {
                    if !seen_turn_slots.insert(slot_idx) {
                        continue;
                    }
                    if let Some(entry) = card_stats.get_mut(slot_idx) {
                        entry.appearances += 1;
                        if card_type_of(slot_idx) == Some(fac.facility) {
                            entry.specialty_appearances += 1;
                        }
                    }
                }
            }
        }

        // Compute deltas from previous turn for trajectory display
        let prev_stats = prev.map(|p| p.stats).unwrap_or(cur.stats);
        let stat_deltas = [
            cur.stats[0] - prev_stats[0],
            cur.stats[1] - prev_stats[1],
            cur.stats[2] - prev_stats[2],
            cur.stats[3] - prev_stats[3],
            cur.stats[4] - prev_stats[4],
        ];
        let sp_delta = prev.map_or(0, |p| cur.skill_points - p.skill_points);

        // Compute new skill hints acquired up to this turn
        let mut hints_gained = Vec::new();
        for (&skill_id, &lvl) in &cur.skill_tips {
            let prev_lvl = prev
                .and_then(|p| p.skill_tips.get(&skill_id))
                .copied()
                .unwrap_or(0);
            if lvl > prev_lvl {
                hints_gained.push((skill_id, lvl));
            }
            let entry = hinted_skills.entry(skill_id).or_insert(0);
            if lvl > *entry {
                *entry = lvl;
            }
        }

        // Infer what action the player took on THIS turn by comparing cur -> next
        let (
            action,
            selected_facility,
            fail_rate,
            failed_training,
            partners_on_selected,
            is_rainbow,
        ) = inferTurnAction(cur, next, deck, &card_type_of);

        if action == TurnActionKind::Rest && cur.max_energy > 0 && cur.energy >= cur.max_energy - 15
        {
            wasted_energy_turns += 1;
        }
        if let Some(fr) = fail_rate {
            if action == TurnActionKind::Training && fr >= 20 {
                risky_clicks += 1;
            }
        }
        if failed_training {
            total_failures += 1;
        }
        if is_rainbow {
            total_rainbows += 1;
            current_rainbow_streak += 1;
            max_consecutive_rainbows = max_consecutive_rainbows.max(current_rainbow_streak);
        } else {
            current_rainbow_streak = 0;
        }

        // Attribute training stat & SP gains evenly across deck partners present on selected facility
        if action == TurnActionKind::Training {
            if let (Some(fac_idx), Some(next_turn)) = (selected_facility, next) {
                let next_deltas = [
                    (next_turn.stats[0] - cur.stats[0]).max(0),
                    (next_turn.stats[1] - cur.stats[1]).max(0),
                    (next_turn.stats[2] - cur.stats[2]).max(0),
                    (next_turn.stats[3] - cur.stats[3]).max(0),
                    (next_turn.stats[4] - cur.stats[4]).max(0),
                ];
                let next_sp = (next_turn.skill_points - cur.skill_points).max(0);
                let deck_partners: Vec<usize> = partners_on_selected
                    .iter()
                    .filter_map(|&cid| deck.iter().position(|d| d.card_id == cid))
                    .collect();
                let share = if deck_partners.is_empty() {
                    0.0
                } else {
                    1.0 / deck_partners.len() as f64
                };
                for slot_idx in deck_partners {
                    if let Some(entry) = card_stats.get_mut(slot_idx) {
                        entry.selected_appearances += 1;
                        let pos = (slot_idx + 1) as i32;
                        let bond = cur
                            .bonds_by_target
                            .get(&pos)
                            .or_else(|| cur.bonds_by_target.get(&entry.support_card_id))
                            .copied()
                            .unwrap_or(0);
                        if bond >= 80 && card_type_of(slot_idx) == Some(fac_idx) {
                            entry.rainbow_turns += 1;
                        }
                        for (attr, delta) in entry
                            .attributed_stat_gain
                            .iter_mut()
                            .zip(next_deltas.iter())
                        {
                            *attr += f64::from(*delta) * share;
                        }
                        entry.attributed_sp_gain += f64::from(next_sp) * share;
                    }
                }

                // Credit skill hint events to cards that had `!` (`tips_event_partner_array`) on the chosen facility
                let next_hint_gained = next_turn
                    .skill_tips
                    .iter()
                    .any(|(&sid, &lvl)| lvl > cur.skill_tips.get(&sid).copied().unwrap_or(0));
                if next_hint_gained {
                    if let Some(offered) = cur
                        .offered_facilities
                        .iter()
                        .find(|f| f.facility == fac_idx)
                    {
                        for &hint_pos in &offered.hint_partner_positions {
                            if let Some(slot_idx) = resolveDeckSlotIndex(hint_pos, deck) {
                                if let Some(entry) = card_stats.get_mut(slot_idx) {
                                    entry.hints_attributed += 1;
                                }
                            }
                        }
                    }
                }
            }
        }

        // Phase accumulation
        let phase_idx = phaseIndexForTurn(cur.turn);
        let phase = &mut phases[phase_idx];
        phase.turns += 1;
        match action {
            TurnActionKind::Training => phase.trainings += 1,
            TurnActionKind::Rest => phase.rests += 1,
            TurnActionKind::Race => phase.races += 1,
            TurnActionKind::Recreation => phase.recreations += 1,
            TurnActionKind::Infirmary => phase.infirmaries += 1,
            TurnActionKind::Unknown => {}
        }
        if is_rainbow {
            phase.rainbows += 1;
        }
        if failed_training {
            phase.failures += 1;
        }
        if action == TurnActionKind::Training && fail_rate.is_some_and(|fr| fr >= 20) {
            phase.risky_clicks += 1;
        }
        let positive_delta_sum: i32 = stat_deltas.iter().map(|&d| d.max(0)).sum();
        phase.stat_gain_sum += positive_delta_sum;

        let stat_sum: i32 = cur.stats.iter().sum();
        let score_est = cur
            .evaluation_value
            .filter(|&v| v > 0)
            .unwrap_or_else(|| estimateStatRating(cur.stats));

        turns_out.push(TurnSnapshot {
            turn: cur.turn,
            stats: cur.stats,
            stat_deltas,
            stat_sum,
            score_est,
            skill_points: cur.skill_points,
            sp_delta,
            energy: cur.energy,
            max_energy: cur.max_energy,
            mood: cur.mood,
            fans: cur.fans,
            orange_bonds,
            action,
            selected_facility,
            is_rainbow,
            fail_rate,
            failed_training,
            partners_on_selected,
            hints_gained,
        });
    }

    RunExecutionTelemetry {
        turns: turns_out,
        card_contributions: card_stats,
        hinted_skills,
        phases,
        total_rainbows,
        total_failures,
        risky_clicks,
        wasted_energy_turns,
        max_consecutive_rainbows,
    }
}

fn phaseIndexForTurn(turn: i32) -> usize {
    if turn <= 24 {
        0
    } else if turn <= 48 {
        1
    } else if turn <= 72 {
        2
    } else {
        3
    }
}

fn resolveDeckSlotIndex(partner_ref: i32, deck: &[DeckCardSlot]) -> Option<usize> {
    if (1..=6).contains(&partner_ref) {
        let idx = (partner_ref - 1) as usize;
        return (idx < deck.len()).then_some(idx);
    }
    deck.iter().position(|d| d.card_id == partner_ref)
}

fn inferTurnAction<F>(
    cur: &ExtractedTurnRaw,
    next: Option<&ExtractedTurnRaw>,
    deck: &[DeckCardSlot],
    card_type_of: &F,
) -> (
    TurnActionKind,
    Option<usize>,
    Option<i32>,
    bool,
    Vec<i32>,
    bool,
)
where
    F: Fn(usize) -> Option<usize>,
{
    if let Some(explicit) = cur.explicit_action.as_deref() {
        let lower = explicit.to_ascii_lowercase();
        let fac = match lower.as_str() {
            "speed" | "spd" => Some(0),
            "stamina" | "sta" => Some(1),
            "power" | "pow" => Some(2),
            "guts" | "gut" => Some(3),
            "wit" | "wiz" | "wisdom" => Some(4),
            _ => None,
        };
        if let Some(f) = fac {
            let explicit_failed = next.is_some_and(|next_turn| {
                let deltas = [
                    next_turn.stats[0] - cur.stats[0],
                    next_turn.stats[1] - cur.stats[1],
                    next_turn.stats[2] - cur.stats[2],
                    next_turn.stats[3] - cur.stats[3],
                    next_turn.stats[4] - cur.stats[4],
                ];
                let pos_sum: i32 = deltas.iter().map(|&d| d.max(0)).sum();
                let neg_sum: i32 = deltas.iter().map(|&d| (-d).max(0)).sum();
                neg_sum >= 5 && pos_sum == 0
            });
            let (fr, partners, rainbow) = if explicit_failed {
                let offered_fr = cur
                    .offered_facilities
                    .iter()
                    .find(|o| o.facility == f)
                    .and_then(|o| o.fail_rate);
                (offered_fr, Vec::new(), false)
            } else {
                facilityOutcomeMeta(cur, f, deck, card_type_of)
            };
            return (
                TurnActionKind::Training,
                Some(f),
                fr,
                explicit_failed,
                partners,
                rainbow,
            );
        }
        match lower.as_str() {
            "rest" => return (TurnActionKind::Rest, None, None, false, Vec::new(), false),
            "race" => return (TurnActionKind::Race, None, None, false, Vec::new(), false),
            "recreation" | "outing" => {
                return (
                    TurnActionKind::Recreation,
                    None,
                    None,
                    false,
                    Vec::new(),
                    false,
                )
            }
            "infirmary" => {
                return (
                    TurnActionKind::Infirmary,
                    None,
                    None,
                    false,
                    Vec::new(),
                    false,
                )
            }
            _ => {}
        }
    }

    if cur.had_race_event {
        return (TurnActionKind::Race, None, None, false, Vec::new(), false);
    }

    let Some(next_turn) = next else {
        return (
            TurnActionKind::Unknown,
            None,
            None,
            false,
            Vec::new(),
            false,
        );
    };

    if let (Some(cur_r), Some(next_r)) = (cur.total_races, next_turn.total_races) {
        if next_r > cur_r {
            return (TurnActionKind::Race, None, None, false, Vec::new(), false);
        }
    }

    if next_turn.fans > cur.fans + 100 {
        return (TurnActionKind::Race, None, None, false, Vec::new(), false);
    }

    let deltas = [
        next_turn.stats[0] - cur.stats[0],
        next_turn.stats[1] - cur.stats[1],
        next_turn.stats[2] - cur.stats[2],
        next_turn.stats[3] - cur.stats[3],
        next_turn.stats[4] - cur.stats[4],
    ];
    let energy_delta = next_turn.energy - cur.energy;
    let mood_delta = next_turn.mood - cur.mood;
    let positive_sum: i32 = deltas.iter().map(|&d| d.max(0)).sum();
    let negative_sum: i32 = deltas.iter().map(|&d| (-d).max(0)).sum();

    // Detect infirmary cure: a negative status condition (1..=7) disappeared with no stat gains and modest energy restore
    let cured_bad_condition = cur
        .conditions
        .iter()
        .any(|c| (1..=7).contains(c) && !next_turn.conditions.contains(c));
    if cured_bad_condition && positive_sum == 0 && negative_sum == 0 && energy_delta <= 25 {
        return (
            TurnActionKind::Infirmary,
            None,
            None,
            false,
            Vec::new(),
            false,
        );
    }

    // Detect failed training (stats dropped and/or mood dropped with no positive gain)
    if negative_sum >= 5 && positive_sum == 0 {
        let failed_fac = cur
            .offered_facilities
            .iter()
            .max_by_key(|f| f.fail_rate.unwrap_or(0))
            .map(|f| f.facility);
        let fr = failed_fac
            .and_then(|f| cur.offered_facilities.iter().find(|o| o.facility == f))
            .and_then(|o| o.fail_rate);
        return (
            TurnActionKind::Training,
            failed_fac,
            fr,
            true,
            Vec::new(),
            false,
        );
    }

    // Match against offered facilities by closest stat + SP gain vector
    if positive_sum > 0 && !cur.offered_facilities.is_empty() {
        let sp_delta = (next_turn.skill_points - cur.skill_points).max(0);
        let mut best: Option<(usize, i32)> = None;
        for fac in &cur.offered_facilities {
            let offer_sum: i32 = fac.gains.iter().sum();
            if offer_sum <= 0 {
                continue;
            }
            let stat_dist: i32 = (0..5).map(|i| (deltas[i] - fac.gains[i]).abs()).sum();
            let sp_dist = if fac.sp_gain > 0 {
                (sp_delta - fac.sp_gain).abs() / 2
            } else {
                0
            };
            let dist = stat_dist + sp_dist;
            if best.is_none_or(|(_, best_dist)| dist < best_dist) {
                best = Some((fac.facility, dist));
            }
        }
        if let Some((fac_idx, dist)) = best {
            // Allow modest event-bonus offset, still clearly matches facility
            if dist <= positive_sum + 25 {
                let (fr, partners, rainbow) = facilityOutcomeMeta(cur, fac_idx, deck, card_type_of);
                return (
                    TurnActionKind::Training,
                    Some(fac_idx),
                    fr,
                    false,
                    partners,
                    rainbow,
                );
            }
        }
    }

    if positive_sum == 0 && energy_delta >= 20 && mood_delta == 0 {
        return (TurnActionKind::Rest, None, None, false, Vec::new(), false);
    }
    if mood_delta > 0 && positive_sum < 10 {
        return (
            TurnActionKind::Recreation,
            None,
            None,
            false,
            Vec::new(),
            false,
        );
    }
    if positive_sum >= 5 {
        // Fallback: pick stat with largest gain
        let (max_idx, _) = deltas
            .iter()
            .enumerate()
            .max_by_key(|(_, &val)| val)
            .unwrap_or((0, &0));
        let (fr, partners, rainbow) = facilityOutcomeMeta(cur, max_idx, deck, card_type_of);
        return (
            TurnActionKind::Training,
            Some(max_idx),
            fr,
            false,
            partners,
            rainbow,
        );
    }

    (
        TurnActionKind::Unknown,
        None,
        None,
        false,
        Vec::new(),
        false,
    )
}

fn facilityOutcomeMeta<F>(
    cur: &ExtractedTurnRaw,
    facility: usize,
    deck: &[DeckCardSlot],
    card_type_of: &F,
) -> (Option<i32>, Vec<i32>, bool)
where
    F: Fn(usize) -> Option<usize>,
{
    let Some(offered) = cur
        .offered_facilities
        .iter()
        .find(|f| f.facility == facility)
    else {
        return (None, Vec::new(), false);
    };
    let mut partners = Vec::new();
    let mut seen_slots = std::collections::HashSet::new();
    let mut is_rainbow = false;
    for &p in &offered.partner_positions {
        if let Some(slot_idx) = resolveDeckSlotIndex(p, deck) {
            if !seen_slots.insert(slot_idx) {
                continue;
            }
            let cid = deck[slot_idx].card_id;
            partners.push(cid);
            let pos = (slot_idx + 1) as i32;
            let bond = cur
                .bonds_by_target
                .get(&pos)
                .or_else(|| cur.bonds_by_target.get(&cid))
                .copied()
                .unwrap_or(0);
            if bond >= 80 && card_type_of(slot_idx) == Some(facility) {
                is_rainbow = true;
            }
        }
    }
    (offered.fail_rate, partners, is_rainbow)
}

fn extractRawTurn(doc: &Value) -> Option<ExtractedTurnRaw> {
    let payload = doc.get("payload").unwrap_or(doc);
    let top_turn = doc.get("turn").and_then(Value::as_i64).map(|v| v as i32);

    // Format 1: lossless cygames.single_mode.turn.v1 (`{ schema, home, events }`)
    if let Some(home) = payload.get("home").filter(|v| v.is_object()) {
        let common = home.get("single_mode_load_common").unwrap_or(home);
        let chara = common.get("chara_info")?;
        let turn = chara
            .get("turn")
            .and_then(Value::as_i64)
            .map(|v| v as i32)
            .or(top_turn)?;
        let stats = [
            jsonI32(chara.get("speed")),
            jsonI32(chara.get("stamina")),
            jsonI32(chara.get("power")),
            jsonI32(chara.get("guts")),
            jsonI32(chara.get("wiz")),
        ];
        let skill_points = jsonI32(chara.get("skill_point"));
        let energy = jsonI32(chara.get("vital"));
        let max_energy = jsonI32(chara.get("max_vital")).max(100);
        let mood = jsonI32(chara.get("motivation"));
        let fans = chara.get("fans").and_then(Value::as_i64).unwrap_or(0);
        let evaluation_value = chara
            .get("evaluation_value")
            .and_then(Value::as_i64)
            .map(|v| v as i32);

        let mut bonds_by_target = HashMap::new();
        if let Some(arr) = chara.get("evaluation_info_array").and_then(Value::as_array) {
            for item in arr {
                let target_id = jsonI32(
                    item.get("target_id")
                        .or_else(|| item.get("training_partner_id")),
                );
                let eval = jsonI32(item.get("evaluation"));
                if target_id > 0 {
                    bonds_by_target.insert(target_id, eval);
                }
            }
        }

        let conditions: Vec<i32> = chara
            .get("chara_effect_id_array")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_i64().map(|n| n as i32))
                    .collect()
            })
            .unwrap_or_default();

        let mut skill_tips = BTreeMap::new();
        if let Some(arr) = chara.get("skill_tips_array").and_then(Value::as_array) {
            for tip in arr {
                let id = resolveSkillTipId(tip);
                let level = jsonI32(tip.get("level")).max(1);
                if id > 0 {
                    skill_tips.insert(id, level);
                }
            }
        }

        let mut offered_by_fac: BTreeMap<usize, OfferedFacility> = BTreeMap::new();
        let home_info = home.get("home_info").or_else(|| common.get("home_info"));
        if let Some(cmds) = home_info
            .and_then(|h| h.get("command_info_array"))
            .and_then(Value::as_array)
        {
            for cmd in cmds {
                let cmd_id = jsonI32(cmd.get("command_id"));
                let Some(fac) = commandIdToFacility(cmd_id) else {
                    continue;
                };
                let (gains, sp_gain) = parseCommandParams(cmd.get("params_inc_dec_info_array"));
                let fail_rate = cmd
                    .get("failure_rate")
                    .and_then(Value::as_i64)
                    .map(|v| v as i32);
                let partner_positions = parseIntArray(cmd.get("training_partner_array"));
                let hint_partner_positions = parseIntArray(cmd.get("tips_event_partner_array"));
                offered_by_fac.insert(
                    fac,
                    OfferedFacility {
                        facility: fac,
                        gains,
                        sp_gain,
                        fail_rate,
                        partner_positions,
                        hint_partner_positions,
                    },
                );
            }
        }

        // Merge scenario-specific bonus command_info_array (Grandmasters/L'Arc/UAF/Grand Concert/etc.)
        for ds_key in SCENARIO_DATASET_KEYS {
            let ds = home.get(ds_key).or_else(|| common.get(ds_key));
            if let Some(cmds) = ds
                .and_then(|d| d.get("command_info_array"))
                .and_then(Value::as_array)
            {
                for cmd in cmds {
                    let cmd_id = jsonI32(cmd.get("command_id"));
                    let Some(fac) = commandIdToFacility(cmd_id) else {
                        continue;
                    };
                    let (bonus_gains, bonus_sp) =
                        parseCommandParams(cmd.get("params_inc_dec_info_array"));
                    let extra_hints = parseIntArray(cmd.get("tips_event_partner_array"));
                    let entry = offered_by_fac
                        .entry(fac)
                        .or_insert_with(|| OfferedFacility {
                            facility: fac,
                            gains: [0; 5],
                            sp_gain: 0,
                            fail_rate: cmd
                                .get("failure_rate")
                                .and_then(Value::as_i64)
                                .map(|v| v as i32),
                            partner_positions: parseIntArray(cmd.get("training_partner_array")),
                            hint_partner_positions: Vec::new(),
                        });
                    for (slot, bonus) in entry.gains.iter_mut().zip(bonus_gains.iter()) {
                        *slot += *bonus;
                    }
                    entry.sp_gain += bonus_sp;
                    for hp in extra_hints {
                        if !entry.hint_partner_positions.contains(&hp) {
                            entry.hint_partner_positions.push(hp);
                        }
                    }
                }
            }
        }
        let offered_facilities: Vec<OfferedFacility> = offered_by_fac.into_values().collect();

        let had_race_event =
            payload
                .get("events")
                .and_then(Value::as_array)
                .is_some_and(|events| {
                    events.iter().any(|ev| {
                        let data = ev.get("data").unwrap_or(ev);
                        let root = data.get("single_mode_load_common").unwrap_or(data);
                        root.get("race_reward_info").is_some_and(|v| !v.is_null())
                            || root.get("race_start_info").is_some_and(|v| !v.is_null())
                    })
                });

        let total_races = chara
            .get("total_races")
            .and_then(Value::as_i64)
            .map(|v| v as i32);

        return Some(ExtractedTurnRaw {
            turn,
            stats,
            skill_points,
            energy,
            max_energy,
            mood,
            fans,
            total_races,
            conditions,
            evaluation_value,
            explicit_action: None,
            offered_facilities,
            bonds_by_target,
            skill_tips,
            had_race_event,
        });
    }

    // Format 2: Fallback TrainingTurn (`{ turn, stats: [5], facilities: [...], evaluations: [...] }`)
    let turn = payload
        .get("turn")
        .and_then(Value::as_i64)
        .map(|v| v as i32)
        .or(top_turn)?;
    let stats_arr = payload.get("stats").and_then(Value::as_array);
    let stats = if let Some(arr) = stats_arr {
        [
            arr.first().and_then(Value::as_i64).unwrap_or(0) as i32,
            arr.get(1).and_then(Value::as_i64).unwrap_or(0) as i32,
            arr.get(2).and_then(Value::as_i64).unwrap_or(0) as i32,
            arr.get(3).and_then(Value::as_i64).unwrap_or(0) as i32,
            arr.get(4).and_then(Value::as_i64).unwrap_or(0) as i32,
        ]
    } else {
        [
            jsonI32(payload.get("speed")),
            jsonI32(payload.get("stamina")),
            jsonI32(payload.get("power")),
            jsonI32(payload.get("guts")),
            jsonI32(payload.get("wit").or_else(|| payload.get("wiz"))),
        ]
    };

    let mut bonds_by_target = HashMap::new();
    if let Some(arr) = payload.get("evaluations").and_then(Value::as_array) {
        for ev in arr {
            let cid = jsonI32(ev.get("chara_id"));
            let bond = jsonI32(ev.get("bond"));
            if cid > 0 {
                bonds_by_target.insert(cid, bond);
            }
        }
    }

    let mut offered_facilities = Vec::new();
    if let Some(facs) = payload.get("facilities").and_then(Value::as_array) {
        for f in facs {
            let fac_idx = jsonI32(f.get("facility")) as usize;
            if fac_idx >= 5 {
                continue;
            }
            let gains = f
                .get("gains")
                .and_then(Value::as_array)
                .map(|g| {
                    [
                        g.first().and_then(Value::as_i64).unwrap_or(0) as i32,
                        g.get(1).and_then(Value::as_i64).unwrap_or(0) as i32,
                        g.get(2).and_then(Value::as_i64).unwrap_or(0) as i32,
                        g.get(3).and_then(Value::as_i64).unwrap_or(0) as i32,
                        g.get(4).and_then(Value::as_i64).unwrap_or(0) as i32,
                    ]
                })
                .unwrap_or_default();
            let fail_rate = f.get("fail_rate").and_then(Value::as_i64).map(|v| v as i32);
            let partner_positions = f
                .get("partners")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|p| p.get("chara_id").and_then(Value::as_i64).map(|n| n as i32))
                        .collect()
                })
                .unwrap_or_default();
            offered_facilities.push(OfferedFacility {
                facility: fac_idx,
                gains,
                sp_gain: 0,
                fail_rate,
                partner_positions,
                hint_partner_positions: Vec::new(),
            });
        }
    }

    let mut skill_tips = BTreeMap::new();
    if let Some(arr) = payload
        .get("skill_tips")
        .or_else(|| payload.get("skills"))
        .and_then(Value::as_array)
    {
        for s in arr {
            let id = resolveSkillTipId(s);
            let level = jsonI32(s.get("level")).max(1);
            if id > 0 {
                skill_tips.insert(id, level);
            }
        }
    }

    let conditions = parseIntArray(payload.get("conditions"));
    let total_races = payload
        .get("total_races")
        .and_then(Value::as_i64)
        .map(|v| v as i32);

    Some(ExtractedTurnRaw {
        turn,
        stats,
        skill_points: jsonI32(payload.get("skill_points")),
        energy: jsonI32(payload.get("energy")),
        max_energy: jsonI32(payload.get("max_energy")).max(100),
        mood: jsonI32(payload.get("mood")),
        fans: payload.get("fans").and_then(Value::as_i64).unwrap_or(0),
        total_races,
        conditions,
        evaluation_value: payload
            .get("evaluation_value")
            .and_then(Value::as_i64)
            .map(|v| v as i32),
        explicit_action: payload
            .get("action")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        offered_facilities,
        bonds_by_target,
        skill_tips,
        had_race_event: false,
    })
}

fn parseIntArray(val: Option<&Value>) -> Vec<i32> {
    val.and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_i64().map(|n| n as i32))
                .filter(|&n| n > 0)
                .collect()
        })
        .unwrap_or_default()
}

fn parseCommandParams(val: Option<&Value>) -> ([i32; 5], i32) {
    let mut gains = [0i32; 5];
    let mut sp_gain = 0i32;
    if let Some(params) = val.and_then(Value::as_array) {
        for p in params {
            let target_type = jsonI32(p.get("target_type"));
            let v = jsonI32(p.get("value"));
            match target_type {
                1 => gains[0] += v,
                2 => gains[1] += v,
                3 => gains[2] += v,
                4 => gains[3] += v,
                5 => gains[4] += v,
                30 => sp_gain += v,
                _ => {}
            }
        }
    }
    (gains, sp_gain)
}

/// Converts a Cygames `skill_tips_array` entry (`group_id` + `rarity`) or direct `skill_id`
/// into a canonical 6-digit `skill_id` matching `skills.json` (e.g. group 20033 rarity 1 -> 200332
/// "Corner Adept ○", rarity 2 -> 200331 "Professor of Curvature").
pub fn resolveSkillTipId(tip: &Value) -> i32 {
    if let Some(skill_id) = tip
        .get("skill_id")
        .and_then(Value::as_i64)
        .filter(|&id| id > 0)
    {
        return skill_id as i32;
    }
    let group_id = jsonI32(tip.get("group_id"));
    if group_id <= 0 {
        return 0;
    }
    if group_id >= 100_000 {
        return group_id;
    }
    let rarity = jsonI32(tip.get("rarity"));
    if rarity == 2 || group_id >= 90_000 {
        group_id * 10 + 1
    } else {
        group_id * 10 + 2
    }
}

fn commandIdToFacility(command_id: i32) -> Option<usize> {
    FACILITY_COMMAND_IDS
        .iter()
        .find_map(|&(id, fac)| (id == command_id).then_some(fac))
}

fn jsonI32(val: Option<&Value>) -> i32 {
    val.and_then(Value::as_i64).unwrap_or(0) as i32
}

pub fn estimateStatRating(stats: [i32; 5]) -> i32 {
    stats.into_iter().map(singleStatRating).sum()
}

fn singleStatRating(stat: i32) -> i32 {
    const R1: [i32; 25] = [
        5, 8, 10, 13, 16, 18, 21, 24, 26, 28, 29, 30, 31, 33, 34, 35, 39, 41, 42, 43, 52, 55, 66,
        68, 68,
    ];
    const R2: [i32; 82] = [
        79, 80, 81, 83, 84, 85, 86, 88, 89, 90, 92, 93, 94, 96, 97, 98, 100, 101, 102, 103, 105,
        106, 107, 109, 110, 111, 113, 114, 115, 117, 118, 119, 121, 122, 123, 124, 126, 127, 128,
        130, 131, 132, 134, 135, 136, 138, 139, 140, 141, 143, 144, 145, 147, 148, 149, 151, 152,
        153, 155, 156, 157, 159, 160, 161, 162, 164, 165, 166, 168, 169, 170, 172, 173, 174, 176,
        177, 178, 179, 181, 182, 182, 182,
    ];
    let clamped = stat.clamp(0, 2500);
    if clamped == 0 {
        return 0;
    }
    if clamped <= 1200 {
        let mut raw = 0i32;
        let mut idx = 0usize;
        for c in 1..=clamped {
            if c <= 49 {
                idx = 0;
            } else if c <= 99 {
                idx = 1;
            } else if c % 50 == 0 {
                idx = (idx + 1).min(R1.len() - 1);
            }
            raw += R1[idx];
        }
        return (raw + 5) / 10;
    }
    if clamped <= 2000 {
        let mut raw = 38_413i32;
        let mut idx = 0usize;
        for c in 1201..=clamped {
            if c <= 1209 {
                idx = 0;
            } else if c <= 1219 {
                idx = 1;
            } else if c % 10 == 0 {
                idx = (idx + 1).min(R2.len() - 1);
            }
            raw += R2[idx];
        }
        return (raw + 5) / 10;
    }
    let mut raw = 142_796i32;
    let mut idx = 0i32;
    let mut rate = 183i32;
    for _ in 2001..=clamped {
        if idx >= 25 {
            rate += 1;
            idx = 0;
        }
        raw += rate;
        idx += 1;
    }
    (raw + 5) / 10
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parsesLosslessCygamesTurnsRainbowsBondSpeedAndSkillHints() {
        let deck = vec![
            DeckCardSlot {
                card_id: 30028,
                limit_break: 4,
            },
            DeckCardSlot {
                card_id: 30037,
                limit_break: 4,
            },
        ];
        let mut card_types = HashMap::new();
        card_types.insert(30028, 0); // Speed
        card_types.insert(30037, 4); // Wisdom

        let turns = vec![
            json!({
                "turn": 20,
                "payload": {
                    "schema": "cygames.single_mode.turn.v1",
                    "home": {
                        "single_mode_load_common": {
                            "chara_info": {
                                "turn": 20,
                                "speed": 400, "stamina": 250, "power": 300, "guts": 200, "wiz": 250,
                                "skill_point": 300, "vital": 80, "max_vital": 100, "motivation": 5, "fans": 5000,
                                "evaluation_info_array": [
                                    { "target_id": 1, "evaluation": 85 },
                                    { "target_id": 2, "evaluation": 60 }
                                ],
                                "skill_tips_array": [
                                    { "group_id": 20013, "level": 1 }
                                ]
                            },
                            "home_info": {
                                "command_info_array": [
                                    {
                                        "command_id": 101,
                                        "failure_rate": 0,
                                        "training_partner_array": [1],
                                        "params_inc_dec_info_array": [
                                            { "target_type": 1, "value": 36 },
                                            { "target_type": 3, "value": 14 },
                                            { "target_type": 30, "value": 8 }
                                        ]
                                    }
                                ]
                            }
                        }
                    }
                }
            }),
            json!({
                "turn": 21,
                "payload": {
                    "schema": "cygames.single_mode.turn.v1",
                    "home": {
                        "single_mode_load_common": {
                            "chara_info": {
                                "turn": 21,
                                "speed": 436, "stamina": 250, "power": 314, "guts": 200, "wiz": 250,
                                "skill_point": 308, "vital": 60, "max_vital": 100, "motivation": 5, "fans": 5000,
                                "evaluation_info_array": [
                                    { "target_id": 1, "evaluation": 90 },
                                    { "target_id": 2, "evaluation": 80 }
                                ],
                                "skill_tips_array": [
                                    { "group_id": 20013, "level": 2 },
                                    { "group_id": 20045, "level": 1 }
                                ]
                            },
                            "home_info": { "command_info_array": [] }
                        }
                    }
                }
            }),
        ];

        let telemetry = parseTurnDocuments(&turns, &deck, &card_types);
        assert_eq!(telemetry.turns.len(), 2);
        assert_eq!(telemetry.total_rainbows, 1);
        assert_eq!(telemetry.turns[0].action, TurnActionKind::Training);
        assert_eq!(telemetry.turns[0].selected_facility, Some(0));
        assert!(telemetry.turns[0].is_rainbow);
        assert_eq!(telemetry.card_contributions[0].rainbow_turns, 1);
        assert_eq!(
            telemetry.card_contributions[0].turn_to_orange_bond,
            Some(20)
        );
        assert_eq!(
            telemetry.card_contributions[1].turn_to_orange_bond,
            Some(21)
        );
        assert!((telemetry.card_contributions[0].attributed_stat_gain[0] - 36.0).abs() < 0.01);
        assert_eq!(telemetry.hinted_skills.get(&200132), Some(&2));
        assert_eq!(telemetry.hinted_skills.get(&200452), Some(&1));
    }

    #[test]
    fn parsesLarcUafCommandsScenarioBonusesTrainingPartnerIdsHintsAttributedAndInfirmary() {
        let deck = vec![
            DeckCardSlot {
                card_id: 30028,
                limit_break: 4,
            },
            DeckCardSlot {
                card_id: 30037,
                limit_break: 2,
            },
        ];
        let mut card_types = HashMap::new();
        card_types.insert(30028, 0); // Speed
        card_types.insert(30037, 4); // Wit

        let turns = vec![
            json!({
                "turn": 30,
                "payload": {
                    "schema": "cygames.single_mode.turn.v1",
                    "home": {
                        "single_mode_load_common": {
                            "chara_info": {
                                "turn": 30,
                                "speed": 600, "stamina": 400, "power": 500, "guts": 300, "wiz": 400,
                                "skill_point": 500, "vital": 70, "max_vital": 100, "motivation": 5, "fans": 25000,
                                "chara_effect_id_array": [],
                                "evaluation_info_array": [
                                    { "training_partner_id": 1, "evaluation": 90 },
                                    { "training_partner_id": 2, "evaluation": 85 }
                                ],
                                "skill_tips_array": []
                            },
                            "home_info": {
                                "command_info_array": [
                                    {
                                        "command_type": 1,
                                        "command_id": 2101,
                                        "failure_rate": 0,
                                        "training_partner_array": [1],
                                        "tips_event_partner_array": [1],
                                        "params_inc_dec_info_array": [
                                            { "target_type": 1, "value": 30 },
                                            { "target_type": 30, "value": 10 }
                                        ]
                                    }
                                ]
                            }
                        },
                        "sport_data_set": {
                            "command_info_array": [
                                {
                                    "command_id": 2101,
                                    "params_inc_dec_info_array": [
                                        { "target_type": 1, "value": 12 }
                                    ]
                                }
                            ]
                        }
                    }
                }
            }),
            json!({
                "turn": 31,
                "payload": {
                    "schema": "cygames.single_mode.turn.v1",
                    "home": {
                        "single_mode_load_common": {
                            "chara_info": {
                                "turn": 31,
                                "speed": 642, "stamina": 400, "power": 500, "guts": 300, "wiz": 400,
                                "skill_point": 510, "vital": 50, "max_vital": 100, "motivation": 5, "fans": 25000,
                                "chara_effect_id_array": [2],
                                "evaluation_info_array": [
                                    { "training_partner_id": 1, "evaluation": 95 }
                                ],
                                "skill_tips_array": [
                                    { "group_id": 20033, "rarity": 2, "level": 1 }
                                ]
                            },
                            "home_info": { "command_info_array": [] }
                        }
                    }
                }
            }),
            json!({
                "turn": 32,
                "payload": {
                    "schema": "cygames.single_mode.turn.v1",
                    "home": {
                        "single_mode_load_common": {
                            "chara_info": {
                                "turn": 32,
                                "speed": 642, "stamina": 400, "power": 500, "guts": 300, "wiz": 400,
                                "skill_point": 510, "vital": 70, "max_vital": 100, "motivation": 5, "fans": 25000,
                                "chara_effect_id_array": [],
                                "evaluation_info_array": [],
                                "skill_tips_array": [
                                    { "group_id": 20033, "rarity": 2, "level": 1 }
                                ]
                            },
                            "home_info": { "command_info_array": [] }
                        }
                    }
                }
            }),
        ];

        let tel = parseTurnDocuments(&turns, &deck, &card_types);
        assert_eq!(tel.turns.len(), 3);
        assert_eq!(tel.turns[0].action, TurnActionKind::Training);
        assert_eq!(tel.turns[0].selected_facility, Some(0));
        assert!(tel.turns[0].is_rainbow);
        assert_eq!(tel.card_contributions[0].hints_attributed, 1);
        assert_eq!(tel.hinted_skills.get(&200331), Some(&1)); // Gold rarity -> suffix 1
        assert_eq!(tel.turns[1].action, TurnActionKind::Infirmary);
        assert_eq!(tel.phases[1].infirmaries, 1);
    }

    #[test]
    fn detectsFailedTrainingWastedEnergyAndEmptyInput() {
        let empty = parseTurnDocuments(&[], &[], &HashMap::new());
        assert!(empty.turns.is_empty());
        assert_eq!(empty.total_failures, 0);

        let turns = vec![
            json!({
                "turn": 10,
                "stats": [300, 200, 250, 150, 200],
                "energy": 92,
                "max_energy": 100,
                "mood": 4,
                "fans": 1000,
                "action": "rest"
            }),
            json!({
                "turn": 11,
                "stats": [300, 200, 250, 150, 200],
                "energy": 100,
                "max_energy": 100,
                "mood": 4,
                "fans": 1000,
                "facilities": [
                    { "facility": 0, "fail_rate": 35, "gains": [30, 0, 10, 0, 0], "partners": [] }
                ]
            }),
            json!({
                "turn": 12,
                "stats": [285, 200, 250, 150, 200],
                "energy": 70,
                "max_energy": 100,
                "mood": 3,
                "fans": 1000
            }),
        ];
        let telemetry = parseTurnDocuments(&turns, &[], &HashMap::new());
        assert_eq!(telemetry.wasted_energy_turns, 1);
        assert_eq!(telemetry.total_failures, 1);
        assert_eq!(telemetry.risky_clicks, 1);
        assert_eq!(telemetry.turns[0].action, TurnActionKind::Rest);
        assert!(telemetry.turns[1].failed_training);
    }

    #[test]
    fn readsCharaTotalRacesDedupsAppearancesAndDetectsExplicitTrainingFailure() {
        let deck = vec![DeckCardSlot {
            card_id: 30028,
            limit_break: 4,
        }];
        let mut card_types = HashMap::new();
        card_types.insert(30028, 0);

        // 1. Format 1 with chara_info.total_races increasing despite <100 fan delta AND duplicate partner slot
        let turns_lossless = vec![
            json!({
                "turn": 12,
                "payload": {
                    "home": {
                        "chara_info": {
                            "turn": 12,
                            "speed": 200, "stamina": 200, "power": 200, "guts": 200, "wiz": 200,
                            "skill_point": 100, "vital": 80, "max_vital": 100, "motivation": 4,
                            "fans": 500, "total_races": 0
                        },
                        "home_info": {
                            "command_info_array": [
                                { "command_id": 101, "training_partner_array": [1, 1], "params_inc_dec_info_array": [{ "target_type": 1, "value": 20 }] },
                                { "command_id": 102, "training_partner_array": [1], "params_inc_dec_info_array": [{ "target_type": 3, "value": 20 }] }
                            ]
                        }
                    }
                }
            }),
            json!({
                "turn": 13,
                "payload": {
                    "home": {
                        "chara_info": {
                            "turn": 13,
                            "speed": 205, "stamina": 205, "power": 205, "guts": 205, "wiz": 205,
                            "skill_point": 130, "vital": 65, "max_vital": 100, "motivation": 4,
                            "fans": 550, "total_races": 1
                        },
                        "home_info": { "command_info_array": [] }
                    }
                }
            }),
        ];
        let tel_lossless = parseTurnDocuments(&turns_lossless, &deck, &card_types);
        assert_eq!(tel_lossless.turns[0].action, TurnActionKind::Race);
        assert_eq!(tel_lossless.card_contributions[0].appearances, 1);

        // 2. Explicit training action that fails (stat drop on next turn)
        let turns_explicit_fail = vec![
            json!({
                "turn": 20,
                "stats": [400, 300, 300, 200, 250],
                "energy": 25,
                "max_energy": 100,
                "mood": 4,
                "fans": 2000,
                "action": "speed",
                "facilities": [
                    { "facility": 0, "fail_rate": 42, "gains": [30, 0, 10, 0, 0], "partners": [{ "chara_id": 30028 }] }
                ]
            }),
            json!({
                "turn": 21,
                "stats": [385, 300, 300, 200, 250],
                "energy": 25,
                "max_energy": 100,
                "mood": 3,
                "fans": 2000
            }),
        ];
        let tel_fail = parseTurnDocuments(&turns_explicit_fail, &deck, &card_types);
        assert_eq!(tel_fail.turns[0].action, TurnActionKind::Training);
        assert!(tel_fail.turns[0].failed_training);
        assert_eq!(tel_fail.total_failures, 1);
        assert_eq!(tel_fail.risky_clicks, 1);
    }
}
