use anyhow::{Context, Result};
use serde_json::{json, Value};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use super::Compiler;
use crate::r2::R2Client;
use crate::storage::{
    gzipBytes, mergeMasterIndex, removePath, replaceDirectory, updateMasterIndex, writeJson,
    writeJsonPlain,
};

const IMMUTABLE_CACHE_CONTROL: &str = "public, max-age=31536000, immutable";
const INDEX_CACHE_CONTROL: &str = "public, max-age=3600";
const MANIFEST_CACHE_CONTROL: &str = "public, max-age=300";

impl Compiler {
    pub(crate) fn writeOutputs(&self, output_root: &Path) -> Result<()> {
        fs::create_dir_all(output_root)
            .with_context(|| format!("create {}", output_root.display()))?;
        let dataset_root = output_root.join(&self.dataset_version);
        let staging_root = output_root.join(format!(
            ".{}.tmp-{}",
            self.dataset_version,
            std::process::id()
        ));
        let backup_root = output_root.join(format!(
            ".{}.old-{}",
            self.dataset_version,
            std::process::id()
        ));

        removePath(&staging_root)?;
        fs::create_dir_all(staging_root.join("global"))?;
        fs::create_dir_all(staging_root.join("characters"))?;

        writeJson(&staging_root.join("global/global.json"), &self.globalJson())?;

        let mut character_ids: Vec<u32> = self.characters.keys().copied().collect();
        character_ids.sort_unstable();
        for character_id in character_ids {
            let character = self
                .characters
                .get(&character_id)
                .expect("character key exists");
            writeJson(
                &staging_root
                    .join("characters")
                    .join(format!("{character_id}.json")),
                &self.characterJson(character_id, character),
            )?;
        }

        let index = self.indexJson();
        writeJsonPlain(&staging_root.join("index.json"), &index)?;
        replaceDirectory(&staging_root, &dataset_root, &backup_root)?;
        updateMasterIndex(
            output_root,
            &self.dataset_version,
            &self.dataset_name,
            &self.generated_at,
            index,
        )?;

        Ok(())
    }

    pub(crate) fn publishToR2(&self, client: &R2Client, concurrency: usize) -> Result<()> {
        let global_bytes = serde_json::to_vec(&self.globalJson())?;
        let global_gz = gzipBytes(&global_bytes)?;
        client.putObject(
            &client.objectKey(&format!("{}/global/global.json", self.dataset_version)),
            global_gz,
            "application/json",
            Some("gzip"),
            Some(IMMUTABLE_CACHE_CONTROL),
        )?;

        let mut character_ids: Vec<u32> = self.characters.keys().copied().collect();
        character_ids.sort_unstable();

        let workers = concurrency.clamp(1, 8).min(character_ids.len().max(1));
        let next_idx = AtomicUsize::new(0);
        thread::scope(|scope| -> Result<()> {
            let mut handles = Vec::with_capacity(workers);
            for _ in 0..workers {
                handles.push(scope.spawn(|| -> Result<()> {
                    loop {
                        let idx = next_idx.fetch_add(1, Ordering::Relaxed);
                        let Some(&character_id) = character_ids.get(idx) else {
                            return Ok(());
                        };
                        let character = self
                            .characters
                            .get(&character_id)
                            .expect("character key exists");
                        let raw = serde_json::to_vec(&self.characterJson(character_id, character))?;
                        let gz = gzipBytes(&raw)?;
                        let key = client.objectKey(&format!(
                            "{}/characters/{character_id}.json",
                            self.dataset_version
                        ));
                        client.putObject(
                            &key,
                            gz,
                            "application/json",
                            Some("gzip"),
                            Some(IMMUTABLE_CACHE_CONTROL),
                        )?;
                    }
                }));
            }
            for handle in handles {
                match handle.join() {
                    Ok(result) => result?,
                    Err(_) => anyhow::bail!("R2 character upload thread panicked"),
                }
            }
            Ok(())
        })?;

        let index = self.indexJson();
        client.putObject(
            &client.objectKey(&format!("{}/index.json", self.dataset_version)),
            serde_json::to_vec(&index)?,
            "application/json",
            None,
            Some(INDEX_CACHE_CONTROL),
        )?;

        let datasets_key = client.objectKey("datasets.json");
        let mut master = match client.getObjectOptional(&datasets_key)? {
            Some(bytes) => {
                serde_json::from_slice::<Value>(&bytes).context("parse remote datasets.json")?
            }
            None => json!({ "datasets": [], "last_updated": self.generated_at }),
        };
        mergeMasterIndex(
            &mut master,
            &self.dataset_version,
            &self.dataset_name,
            &self.generated_at,
            client.basePathPrefix(),
            index,
        )?;
        client.putObject(
            &datasets_key,
            serde_json::to_vec(&master)?,
            "application/json",
            None,
            Some(MANIFEST_CACHE_CONTROL),
        )?;

        Ok(())
    }
}
