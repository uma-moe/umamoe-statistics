use serde_json::{Map, Value};

pub(crate) fn normalizeRaceConditionMetadata(value: Value) -> Value {
    let mut record = match value {
        Value::Object(map) => map,
        other => return other,
    };

    let meta_is_object = record.get("meta").is_some_and(Value::is_object);
    if !meta_is_object {
        return Value::Object(record);
    }

    let snapshot_id = record
        .get("snapshotId")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let cm_id = record
        .get("cmId")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();

    let is_cm19 = isCampaignMatch(&cm_id, &snapshot_id, "cm19");
    let is_cm17 = isCampaignMatch(&cm_id, &snapshot_id, "cm17");
    let is_cm = startsWithCmDigits(&cm_id) || startsWithCmDigits(&snapshot_id);

    if let Some(Value::String(label)) = record.get_mut("label") {
        if label.contains('\u{00b7}') {
            *label = label.replace('\u{00b7}', "-");
        }
    }

    if let Some(Value::Object(meta)) = record.get_mut("meta") {
        normalizeMetaFields(meta, is_cm, is_cm17, is_cm19);
    }

    Value::Object(record)
}

fn normalizeMetaFields(meta: &mut Map<String, Value>, is_cm: bool, is_cm17: bool, is_cm19: bool) {
    if let Some(Value::String(conditions)) = meta.get_mut("conditions") {
        let mut updated = if is_cm19 {
            formatInternalGroundConditionSummary(conditions)
        } else {
            conditions.clone()
        };
        if updated.contains('\u{00b7}') {
            updated = updated.replace('\u{00b7}', "-");
        }
        *conditions = updated;
    }

    if is_cm {
        if let Some(Value::String(course)) = meta.get_mut("course") {
            let mut normalized = if is_cm17 {
                replaceWordCaseSensitive(course, "Teio Sho", "Ooi")
            } else {
                course.clone()
            };
            normalized = stripTrailingG1Suffix(&normalized);
            if normalized.contains('\u{00b7}') {
                normalized = normalized.replace('\u{00b7}', "-");
            }
            *course = normalized;
        }
    }
}

pub(crate) fn formatInternalGroundConditionSummary(value: &str) -> String {
    let firm = replaceWordCaseSensitive(value, "Good ground", "Firm ground");
    replaceWordCaseInsensitive(&firm, "motivation", "mood")
}

fn isCampaignMatch(cm_id: &str, snapshot_id: &str, target: &str) -> bool {
    if cm_id.eq_ignore_ascii_case(target) {
        return true;
    }
    let Some(rest) = snapshot_id.get(..target.len()) else {
        return false;
    };
    if !rest.eq_ignore_ascii_case(target) {
        return false;
    }
    match snapshot_id.as_bytes().get(target.len()) {
        None => true,
        Some(b'-' | b'_' | b'.') => true,
        Some(_) => false,
    }
}

fn startsWithCmDigits(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() >= 3
        && (bytes[0] == b'c' || bytes[0] == b'C')
        && (bytes[1] == b'm' || bytes[1] == b'M')
        && bytes[2].is_ascii_digit()
}

fn isWordChar(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn hasWordBoundaries(haystack: &[u8], start: usize, len: usize) -> bool {
    let left_ok = start == 0 || !isWordChar(haystack[start - 1]);
    let right_idx = start + len;
    let right_ok = right_idx == haystack.len() || !isWordChar(haystack[right_idx]);
    left_ok && right_ok
}

fn replaceWordCaseSensitive(input: &str, needle: &str, replacement: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut cursor = 0;
    let bytes = input.as_bytes();
    while let Some(rel) = input[cursor..].find(needle) {
        let start = cursor + rel;
        if hasWordBoundaries(bytes, start, needle.len()) {
            out.push_str(&input[cursor..start]);
            out.push_str(replacement);
            cursor = start + needle.len();
        } else {
            out.push_str(&input[cursor..start + needle.len()]);
            cursor = start + needle.len();
        }
    }
    out.push_str(&input[cursor..]);
    out
}

fn replaceWordCaseInsensitive(input: &str, needle_lower: &str, replacement: &str) -> String {
    let nlen = needle_lower.len();
    if input.len() < nlen {
        return input.to_string();
    }
    let bytes = input.as_bytes();
    let needle_bytes = needle_lower.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut cursor = 0;
    let mut i = 0;
    while i + nlen <= bytes.len() {
        if bytes[i..i + nlen].eq_ignore_ascii_case(needle_bytes)
            && hasWordBoundaries(bytes, i, nlen)
        {
            out.push_str(&input[cursor..i]);
            out.push_str(replacement);
            i += nlen;
            cursor = i;
        } else {
            let ch_len = input[i..].chars().next().map_or(1, char::len_utf8);
            i += ch_len;
        }
    }
    out.push_str(&input[cursor..]);
    out
}

fn stripTrailingG1Suffix(input: &str) -> String {
    let trimmed_end = input.trim_end();
    if trimmed_end.len() < 3 {
        return input.to_string();
    }
    let tail_start = trimmed_end.len() - 2;
    if !trimmed_end[tail_start..].eq_ignore_ascii_case("G1") {
        return input.to_string();
    }
    let before_g1 = trimmed_end[..tail_start].trim_end();
    if let Some(prefix) = before_g1.strip_suffix(['\u{00b7}', '-']) {
        return prefix.trim_end().to_string();
    }
    input.to_string()
}
