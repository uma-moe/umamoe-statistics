pub mod compiler;
pub mod source;
pub mod turn_parser;

use anyhow::{Context, Result};
use flate2::{write::GzEncoder, Compression};
use serde::Serialize;
use std::fs;
use std::io::Write;
use std::path::Path;
use tracing::info;

use crate::r2::R2Client;
use crate::types::training::CompiledTrainingBundle;

const DATA_CACHE_CONTROL: &str = "public, max-age=900";
const MANIFEST_CACHE_CONTROL: &str = "public, max-age=300";

pub fn gzipSerialize<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let raw = serde_json::to_vec(value).context("serialize training dataset JSON")?;
    let mut encoder = GzEncoder::new(Vec::new(), Compression::best());
    encoder.write_all(&raw)?;
    encoder.finish().map_err(Into::into)
}

pub fn writeBundleToDir(bundle: &CompiledTrainingBundle, output_dir: &Path) -> Result<()> {
    fs::create_dir_all(output_dir).with_context(|| format!("create {}", output_dir.display()))?;

    let write_gz = |filename: &str, bytes: Vec<u8>| -> Result<()> {
        let path = output_dir.join(filename);
        fs::write(&path, bytes).with_context(|| format!("write {}", path.display()))
    };

    write_gz("overview.json.gz", gzipSerialize(&bundle.overview)?)?;
    write_gz("decks.json.gz", gzipSerialize(&bundle.decks)?)?;
    write_gz("cards.json.gz", gzipSerialize(&bundle.cards)?)?;
    write_gz("benchmarks.json.gz", gzipSerialize(&bundle.benchmarks)?)?;
    write_gz("trainees.json.gz", gzipSerialize(&bundle.trainees)?)?;
    write_gz("runs.json.gz", gzipSerialize(&bundle.runs)?)?;

    let manifest_bytes =
        serde_json::to_vec_pretty(&bundle.manifest).context("serialize training manifest")?;
    fs::write(output_dir.join("manifest.json"), manifest_bytes)
        .with_context(|| format!("write {}/manifest.json", output_dir.display()))?;

    info!(
        dir = %output_dir.display(),
        runs = bundle.overview.total_runs,
        decks = bundle.decks.total_decks,
        "wrote training analytics bundle locally"
    );
    Ok(())
}

pub fn publishBundleToR2(bundle: &CompiledTrainingBundle, client: &R2Client) -> Result<()> {
    let items: [(&str, Vec<u8>); 6] = [
        ("overview.json.gz", gzipSerialize(&bundle.overview)?),
        ("decks.json.gz", gzipSerialize(&bundle.decks)?),
        ("cards.json.gz", gzipSerialize(&bundle.cards)?),
        ("benchmarks.json.gz", gzipSerialize(&bundle.benchmarks)?),
        ("trainees.json.gz", gzipSerialize(&bundle.trainees)?),
        ("runs.json.gz", gzipSerialize(&bundle.runs)?),
    ];

    for (filename, gz_bytes) in items {
        let key = client.objectKey(filename);
        client.putObject(
            &key,
            gz_bytes,
            "application/json",
            Some("gzip"),
            Some(DATA_CACHE_CONTROL),
        )?;
    }

    let manifest_bytes =
        serde_json::to_vec(&bundle.manifest).context("serialize training manifest")?;
    let manifest_key = client.objectKey("manifest.json");
    client.putObject(
        &manifest_key,
        manifest_bytes,
        "application/json",
        None,
        Some(MANIFEST_CACHE_CONTROL),
    )?;

    info!(
        bucket = client.bucket(),
        prefix = client.objectKey(""),
        runs = bundle.overview.total_runs,
        "published training analytics bundle to R2"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::training::{
        compiler::TrainingCompiler,
        source::{gunzipBytes, loadRunsFromLocalDir, loadSupportCardTypeMap},
    };
    use serde_json::json;
    use std::collections::HashMap;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn endToEndLocalR2MirrorBuildsAndWritesAllFlywheelDatasets() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let temp_root = std::env::temp_dir().join(format!("umamoe-training-test-{nonce}"));
        let run_dir = temp_root.join("u/123456789/runs/manual/2026-12/run-e2e-1");
        let turns_dir = run_dir.join("turns");
        let out_dir = temp_root.join("out");
        fs::create_dir_all(&turns_dir).unwrap();

        let run_meta = json!({
            "run_id": "run-e2e-1",
            "account_id": "123456789",
            "player_name": "TestTrainer",
            "card_id": 100601,
            "scenario_id": 5,
            "region": "global",
            "run_mode": "manual",
            "status": "completed",
            "rank_score": 21500,
            "final_stats": { "speed": 1220, "stamina": 780, "power": 1040, "guts": 540, "wiz": 910 },
            "deck": [
                { "support_card_id": 30028, "limit_break": 4 },
                { "support_card_id": 30037, "limit_break": 4 }
            ],
            "sparks": { "blue_stars": 3, "pink_stars": 2, "green_stars": 2, "white_count": 5, "white_3star_count": 1 },
            "summary_metrics": { "races_run": 15, "fans": 290000, "unspent_sp": 1650 },
            "completed_at": "2026-12-05T12:00:00Z"
        });
        fs::write(
            run_dir.join("run.json.gz"),
            gzipSerialize(&run_meta).unwrap(),
        )
        .unwrap();

        let turn_1 = json!({
            "turn": 18,
            "payload": {
                "schema": "cygames.single_mode.turn.v1",
                "home": {
                    "single_mode_load_common": {
                        "chara_info": {
                            "turn": 18,
                            "speed": 500, "stamina": 300, "power": 400, "guts": 200, "wiz": 350,
                            "skill_point": 400, "vital": 75, "max_vital": 100, "motivation": 5, "fans": 12000,
                            "evaluation_info_array": [{ "target_id": 1, "evaluation": 85 }],
                            "skill_tips_array": [{ "group_id": 20013, "level": 2 }]
                        },
                        "home_info": {
                            "command_info_array": [{
                                "command_id": 101,
                                "failure_rate": 0,
                                "training_partner_array": [1],
                                "params_inc_dec_info_array": [{ "target_type": 1, "value": 34 }]
                            }]
                        }
                    }
                }
            }
        });
        let turn_2 = json!({
            "turn": 19,
            "payload": {
                "schema": "cygames.single_mode.turn.v1",
                "home": {
                    "single_mode_load_common": {
                        "chara_info": {
                            "turn": 19,
                            "speed": 534, "stamina": 300, "power": 400, "guts": 200, "wiz": 350,
                            "skill_point": 412, "vital": 55, "max_vital": 100, "motivation": 5, "fans": 12000,
                            "evaluation_info_array": [{ "target_id": 1, "evaluation": 90 }],
                            "skill_tips_array": [{ "group_id": 20013, "level": 2 }]
                        },
                        "home_info": { "command_info_array": [] }
                    }
                }
            }
        });
        fs::write(
            turns_dir.join("018.json.gz"),
            gzipSerialize(&turn_1).unwrap(),
        )
        .unwrap();
        fs::write(
            turns_dir.join("019.json.gz"),
            gzipSerialize(&turn_2).unwrap(),
        )
        .unwrap();

        let card_types = loadSupportCardTypeMap().unwrap();
        let runs = loadRunsFromLocalDir(&temp_root, &card_types).unwrap();
        assert_eq!(runs.len(), 1);
        assert!(runs[0].has_turn_log);

        let mut compiler = TrainingCompiler::new("2026-12-05".to_string(), card_types);
        for run in runs {
            compiler.pushRun(run);
        }
        let bundle = compiler.compile();
        writeBundleToDir(&bundle, &out_dir).unwrap();

        assert!(out_dir.join("manifest.json").is_file());
        assert!(!out_dir.join("community.json.gz").exists());
        assert!(!out_dir.join("quests.json.gz").exists());
        let manifest_val: serde_json::Value =
            serde_json::from_slice(&fs::read(out_dir.join("manifest.json")).unwrap()).unwrap();
        let manifest_files: Vec<&str> = manifest_val["files"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v.as_str())
            .collect();
        assert!(!manifest_files
            .iter()
            .any(|f| f.contains("community") || f.contains("quests")));
        assert_eq!(manifest_files.len(), 6);
        for f in [
            "overview.json.gz",
            "decks.json.gz",
            "cards.json.gz",
            "benchmarks.json.gz",
            "trainees.json.gz",
            "runs.json.gz",
        ] {
            let gz = fs::read(out_dir.join(f)).unwrap();
            let raw = gunzipBytes(&gz).unwrap();
            let val: serde_json::Value = serde_json::from_slice(&raw).unwrap();
            assert_eq!(val["schema_version"], 1);
        }

        let _ = fs::remove_dir_all(&temp_root);
    }

    #[test]
    fn loadsCompactedMonthlyJsonlGzArchiveAndHandlesEmptyCompiler() {
        let empty_compiler = TrainingCompiler::new("2026-12-05".to_string(), HashMap::new());
        let empty_bundle = empty_compiler.compile();
        assert_eq!(empty_bundle.overview.total_runs, 0);
        assert_eq!(empty_bundle.decks.total_decks, 0);

        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let temp_root = std::env::temp_dir().join(format!("umamoe-training-arch-{nonce}"));
        let arch_dir = temp_root.join("u/999888777/archive/manual");
        fs::create_dir_all(&arch_dir).unwrap();

        let archive_line = json!({
            "v": 1,
            "run_id": "run-archived-1",
            "account_id": "999888777",
            "archived_at": "2026-12-05T00:00:00Z",
            "payload": {
                "v": 2,
                "run": {
                    "run_id": "run-archived-1",
                    "account_id": "999888777",
                    "card_id": 100101,
                    "scenario_id": 3,
                    "region": "global",
                    "run_mode": "manual",
                    "status": "completed",
                    "rank_score": 23400,
                    "final_stats": { "speed": 1300, "stamina": 700, "power": 1100, "guts": 600, "wiz": 1000 },
                    "deck": [30028, 30037],
                    "completed_at": "2026-12-04T08:00:00Z"
                },
                "turns": [
                    { "turn": 1, "stats": [100, 100, 100, 100, 100], "energy": 100, "max_energy": 100, "mood": 3, "fans": 1 },
                    { "turn": 2, "stats": [125, 100, 110, 100, 100], "energy": 80, "max_energy": 100, "mood": 3, "fans": 1 }
                ]
            }
        });
        let jsonl = format!("{archive_line}\n");
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(jsonl.as_bytes()).unwrap();
        fs::write(arch_dir.join("2026-12.jsonl.gz"), encoder.finish().unwrap()).unwrap();

        let card_types = loadSupportCardTypeMap().unwrap();
        let runs = loadRunsFromLocalDir(&temp_root, &card_types).unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].run_id, "run-archived-1");
        assert_eq!(runs[0].rank_score, 23400);
        assert!(runs[0].has_turn_log);
        assert_eq!(runs[0].telemetry.as_ref().unwrap().turns.len(), 2);

        let _ = fs::remove_dir_all(&temp_root);
    }
}
