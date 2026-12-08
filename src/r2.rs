use anyhow::{anyhow, bail, Context, Result};
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use reqwest::blocking::Client;
use reqwest::header::{
    HeaderMap, HeaderValue, CACHE_CONTROL, CONTENT_ENCODING, CONTENT_TYPE, HOST,
};
use reqwest::Method;
use sha2::{Digest, Sha256};
use std::env;
use std::thread;
use std::time::Duration;
use url::Url;

type HmacSha256 = Hmac<Sha256>;

include!("types/r2.rs");

impl R2Config {
    pub fn fromCliOrEnv(
        cli_endpoint: Option<&str>,
        cli_bucket: Option<&str>,
        cli_prefix: Option<&str>,
        cli_base_path_prefix: Option<&str>,
    ) -> Result<Option<Self>> {
        let endpoint = nonEmptyStr(cli_endpoint).or_else(|| nonEmptyEnv("R2_ENDPOINT"));
        let access_key_id = nonEmptyEnv("R2_ACCESS_KEY_ID");
        let secret_access_key = nonEmptyEnv("R2_SECRET_ACCESS_KEY");

        if endpoint.is_none() && access_key_id.is_none() && secret_access_key.is_none() {
            return Ok(None);
        }

        let endpoint = endpoint
            .ok_or_else(|| anyhow!("R2_ENDPOINT is required when R2 credentials are set"))?;
        let access_key_id = access_key_id
            .ok_or_else(|| anyhow!("R2_ACCESS_KEY_ID is required when R2_ENDPOINT is set"))?;
        let secret_access_key = secret_access_key
            .ok_or_else(|| anyhow!("R2_SECRET_ACCESS_KEY is required when R2_ENDPOINT is set"))?;

        let parsed = Url::parse(&endpoint).context("parse R2 endpoint URL")?;
        let host = parsed
            .host_str()
            .ok_or_else(|| anyhow!("R2 endpoint URL has no host"))?
            .to_string();
        let host_with_port = match parsed.port() {
            Some(port) => format!("{host}:{port}"),
            None => host,
        };

        let bucket = nonEmptyStr(cli_bucket)
            .or_else(|| nonEmptyEnv("R2_DATA_BUCKET"))
            .unwrap_or_else(|| DEFAULT_DATA_BUCKET.to_string());
        let prefix = nonEmptyStr(cli_prefix)
            .or_else(|| nonEmptyEnv("R2_STATISTICS_PREFIX"))
            .unwrap_or_else(|| DEFAULT_STATISTICS_PREFIX.to_string())
            .trim_matches('/')
            .to_string();
        let base_path_prefix = nonEmptyStr(cli_base_path_prefix)
            .or_else(|| nonEmptyEnv("UMAMOE_BASE_PATH_PREFIX"))
            .unwrap_or_else(|| {
                if prefix.is_empty() {
                    String::new()
                } else {
                    format!("/{prefix}")
                }
            });

        Ok(Some(Self {
            endpoint: endpoint.trim_end_matches('/').to_string(),
            host: host_with_port,
            access_key_id,
            secret_access_key,
            bucket,
            prefix,
            base_path_prefix: base_path_prefix.trim_end_matches('/').to_string(),
        }))
    }
}

impl R2Client {
    pub fn new(config: R2Config) -> Result<Self> {
        let http = Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .context("build R2 HTTP client")?;
        Ok(Self { http, config })
    }

    pub fn bucket(&self) -> &str {
        &self.config.bucket
    }

    pub fn basePathPrefix(&self) -> &str {
        &self.config.base_path_prefix
    }

    pub fn objectKey(&self, relative_path: &str) -> String {
        let trimmed = relative_path.trim_start_matches('/');
        if self.config.prefix.is_empty() {
            trimmed.to_string()
        } else if trimmed.is_empty() {
            self.config.prefix.clone()
        } else {
            format!("{}/{}", self.config.prefix, trimmed)
        }
    }

    pub fn putObject(
        &self,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
        content_encoding: Option<&str>,
        cache_control: Option<&str>,
    ) -> Result<()> {
        self.putObjectToBucket(
            &self.config.bucket,
            key,
            body,
            content_type,
            content_encoding,
            cache_control,
        )
    }

    pub fn putObjectToBucket(
        &self,
        bucket: &str,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
        content_encoding: Option<&str>,
        cache_control: Option<&str>,
    ) -> Result<()> {
        let canonical_uri = buildCanonicalUri(bucket, key);
        let url = format!("{}{}", self.config.endpoint, canonical_uri);

        let max_attempts = 3usize;
        for attempt in 1..=max_attempts {
            let mut headers =
                self.signedHeaders(Method::PUT.as_str(), &canonical_uri, &[], &body, Utc::now())?;
            headers.insert(
                CONTENT_TYPE,
                HeaderValue::from_str(content_type).context("invalid Content-Type header")?,
            );
            if let Some(encoding) = content_encoding {
                headers.insert(
                    CONTENT_ENCODING,
                    HeaderValue::from_str(encoding).context("invalid Content-Encoding header")?,
                );
            }
            if let Some(cc) = cache_control {
                headers.insert(
                    CACHE_CONTROL,
                    HeaderValue::from_str(cc).context("invalid Cache-Control header")?,
                );
            }

            match self
                .http
                .put(&url)
                .headers(headers)
                .body(body.clone())
                .send()
            {
                Ok(resp) if resp.status().is_success() => return Ok(()),
                Ok(resp) => {
                    let status = resp.status();
                    let text = resp.text().unwrap_or_default();
                    if status.is_server_error() && attempt < max_attempts {
                        thread::sleep(Duration::from_millis(250 * attempt as u64));
                        continue;
                    }
                    bail!(
                        "R2 PUT {bucket}/{key} returned HTTP {}: {text}",
                        status.as_u16()
                    );
                }
                Err(err) if attempt < max_attempts => {
                    let _ = err;
                    thread::sleep(Duration::from_millis(250 * attempt as u64));
                }
                Err(err) => {
                    return Err(err).with_context(|| format!("R2 PUT {bucket}/{key} failed"))
                }
            }
        }

        unreachable!("loop returns on final attempt")
    }

    pub fn getObjectOptional(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.getObjectFromBucket(&self.config.bucket, key)
    }

    pub fn getObjectFromBucket(&self, bucket: &str, key: &str) -> Result<Option<Vec<u8>>> {
        let canonical_uri = buildCanonicalUri(bucket, key);
        let url = format!("{}{}", self.config.endpoint, canonical_uri);

        let max_attempts = 3usize;
        for attempt in 1..=max_attempts {
            let headers =
                self.signedHeaders(Method::GET.as_str(), &canonical_uri, &[], &[], Utc::now())?;
            match self.http.get(&url).headers(headers).send() {
                Ok(resp) if resp.status() == reqwest::StatusCode::NOT_FOUND => return Ok(None),
                Ok(resp) if resp.status().is_success() => {
                    return Ok(Some(
                        resp.bytes()
                            .with_context(|| format!("read R2 GET {bucket}/{key} body"))?
                            .to_vec(),
                    ));
                }
                Ok(resp) => {
                    let status = resp.status();
                    let text = resp.text().unwrap_or_default();
                    if status.is_server_error() && attempt < max_attempts {
                        thread::sleep(Duration::from_millis(250 * attempt as u64));
                        continue;
                    }
                    bail!(
                        "R2 GET {bucket}/{key} returned HTTP {}: {text}",
                        status.as_u16()
                    );
                }
                Err(err) if attempt < max_attempts => {
                    let _ = err;
                    thread::sleep(Duration::from_millis(250 * attempt as u64));
                }
                Err(err) => {
                    return Err(err).with_context(|| format!("R2 GET {bucket}/{key} failed"))
                }
            }
        }

        unreachable!("loop returns on final attempt")
    }

    pub fn listKeysInBucket(&self, bucket: &str, prefix: &str) -> Result<Vec<String>> {
        let canonical_uri = buildCanonicalUri(bucket, "");
        let mut keys = Vec::new();
        let mut continuation: Option<String> = None;

        loop {
            let mut params: Vec<(&str, &str)> = vec![("list-type", "2"), ("max-keys", "1000")];
            if !prefix.is_empty() {
                params.push(("prefix", prefix));
            }
            if let Some(ref token) = continuation {
                params.push(("continuation-token", token.as_str()));
            }
            let query = buildCanonicalQuery(&params);
            let url = format!("{}{canonical_uri}?{query}", self.config.endpoint);

            let max_attempts = 3usize;
            let mut body_text = None;
            for attempt in 1..=max_attempts {
                let headers = self.signedHeaders(
                    Method::GET.as_str(),
                    &canonical_uri,
                    &params,
                    &[],
                    Utc::now(),
                )?;
                match self.http.get(&url).headers(headers).send() {
                    Ok(resp) if resp.status().is_success() => {
                        body_text = Some(resp.text().context("read R2 ListObjectsV2 XML body")?);
                        break;
                    }
                    Ok(resp) => {
                        let status = resp.status();
                        let text = resp.text().unwrap_or_default();
                        if status.is_server_error() && attempt < max_attempts {
                            thread::sleep(Duration::from_millis(250 * attempt as u64));
                            continue;
                        }
                        bail!(
                            "R2 ListObjectsV2 {bucket}/{prefix} returned HTTP {}: {text}",
                            status.as_u16()
                        );
                    }
                    Err(err) if attempt < max_attempts => {
                        let _ = err;
                        thread::sleep(Duration::from_millis(250 * attempt as u64));
                    }
                    Err(err) => {
                        return Err(err)
                            .with_context(|| format!("R2 ListObjectsV2 {bucket}/{prefix} failed"))
                    }
                }
            }

            let xml = body_text.unwrap_or_default();
            let page = parseListObjectsV2Xml(&xml);
            keys.extend(page.keys);
            if !page.is_truncated {
                break;
            }
            match page.next_continuation_token {
                Some(token) if !token.is_empty() => continuation = Some(token),
                _ => break,
            }
        }

        Ok(keys)
    }

    fn signedHeaders(
        &self,
        method: &str,
        canonical_uri: &str,
        query_params: &[(&str, &str)],
        payload: &[u8],
        now: DateTime<Utc>,
    ) -> Result<HeaderMap> {
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.format("%Y%m%d").to_string();
        let payload_hash = sha256Hex(payload);

        let canonical_query = buildCanonicalQuery(query_params);
        let canonical_headers = format!(
            "host:{}\nx-amz-content-sha256:{}\nx-amz-date:{}\n",
            self.config.host, payload_hash, amz_date
        );
        let signed_headers = "host;x-amz-content-sha256;x-amz-date";

        let canonical_request = format!(
            "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
        );

        let credential_scope = format!("{date_stamp}/auto/s3/aws4_request");
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
            sha256Hex(canonical_request.as_bytes())
        );

        let signing_key =
            deriveSigningKey(&self.config.secret_access_key, &date_stamp, "auto", "s3")?;
        let signature = hex::encode(hmacSha256(&signing_key, string_to_sign.as_bytes())?);

        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}",
            self.config.access_key_id
        );

        let mut headers = HeaderMap::new();
        headers.insert(
            HOST,
            HeaderValue::from_str(&self.config.host).context("invalid Host header")?,
        );
        headers.insert(
            "x-amz-date",
            HeaderValue::from_str(&amz_date).context("invalid x-amz-date header")?,
        );
        headers.insert(
            "x-amz-content-sha256",
            HeaderValue::from_str(&payload_hash).context("invalid x-amz-content-sha256 header")?,
        );
        headers.insert(
            "authorization",
            HeaderValue::from_str(&authorization).context("invalid authorization header")?,
        );

        Ok(headers)
    }
}

fn nonEmptyStr(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

fn nonEmptyEnv(name: &str) -> Option<String> {
    env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn sha256Hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn hmacSha256(key: &[u8], msg: &[u8]) -> Result<Vec<u8>> {
    let mut mac = HmacSha256::new_from_slice(key).context("invalid HMAC key")?;
    mac.update(msg);
    Ok(mac.finalize().into_bytes().to_vec())
}

fn deriveSigningKey(
    secret: &str,
    date_stamp: &str,
    region: &str,
    service: &str,
) -> Result<Vec<u8>> {
    let k_date = hmacSha256(format!("AWS4{secret}").as_bytes(), date_stamp.as_bytes())?;
    let k_region = hmacSha256(&k_date, region.as_bytes())?;
    let k_service = hmacSha256(&k_region, service.as_bytes())?;
    hmacSha256(&k_service, b"aws4_request")
}

fn buildCanonicalUri(bucket: &str, key: &str) -> String {
    let trimmed_key = key.trim_start_matches('/');
    let encoded_bucket = encodeSegment(bucket);
    if trimmed_key.is_empty() {
        format!("/{encoded_bucket}")
    } else {
        let encoded_key = trimmed_key
            .split('/')
            .map(encodeSegment)
            .collect::<Vec<_>>()
            .join("/");
        format!("/{encoded_bucket}/{encoded_key}")
    }
}

fn buildCanonicalQuery(params: &[(&str, &str)]) -> String {
    if params.is_empty() {
        return String::new();
    }
    let mut encoded: Vec<(String, String)> = params
        .iter()
        .map(|(k, v)| (encodeSegment(k), encodeSegment(v)))
        .collect();
    encoded.sort();
    encoded
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn encodeSegment(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        let is_unreserved =
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~');
        if is_unreserved {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push_str(&format!("{byte:02X}"));
        }
    }
    out
}

struct ListObjectsV2Page {
    keys: Vec<String>,
    is_truncated: bool,
    next_continuation_token: Option<String>,
}

fn parseListObjectsV2Xml(xml: &str) -> ListObjectsV2Page {
    let mut keys = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find("<Key>") {
        let after_start = &rest[start + 5..];
        let Some(end) = after_start.find("</Key>") else {
            break;
        };
        keys.push(unescapeXml(&after_start[..end]));
        rest = &after_start[end + 6..];
    }

    let is_truncated =
        extractXmlTag(xml, "IsTruncated").is_some_and(|val| val.eq_ignore_ascii_case("true"));
    let next_continuation_token = extractXmlTag(xml, "NextContinuationToken");

    ListObjectsV2Page {
        keys,
        is_truncated,
        next_continuation_token,
    }
}

fn extractXmlTag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)?;
    Some(unescapeXml(&xml[start..start + end]))
}

fn unescapeXml(raw: &str) -> String {
    raw.replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn canonicalUriEncodesSegmentsPreservingSlashes() {
        assert_eq!(
            buildCanonicalUri("umamoe-data", "statistics/2026-12-03/global/global.json"),
            "/umamoe-data/statistics/2026-12-03/global/global.json"
        );
        assert_eq!(
            buildCanonicalUri("umamoe-data", "/a b/c+d.json"),
            "/umamoe-data/a%20b/c%2Bd.json"
        );
    }

    #[test]
    fn objectKeyJoinsPrefixAndRelativePath() {
        let client = R2Client::new(R2Config {
            endpoint: "https://acct.r2.cloudflarestorage.com".to_string(),
            host: "acct.r2.cloudflarestorage.com".to_string(),
            access_key_id: "AKID".to_string(),
            secret_access_key: "SECRET".to_string(),
            bucket: "umamoe-data".to_string(),
            prefix: "statistics".to_string(),
            base_path_prefix: "/statistics".to_string(),
        })
        .unwrap();

        assert_eq!(
            client.objectKey("2026-12-03/global/global.json"),
            "statistics/2026-12-03/global/global.json"
        );
        assert_eq!(
            client.objectKey("/datasets.json"),
            "statistics/datasets.json"
        );
    }

    #[test]
    fn signedHeadersIsDeterministic() {
        let client = R2Client::new(R2Config {
            endpoint: "https://acct.r2.cloudflarestorage.com".to_string(),
            host: "acct.r2.cloudflarestorage.com".to_string(),
            access_key_id: "TESTKEY".to_string(),
            secret_access_key: "TESTSECRET".to_string(),
            bucket: "umamoe-data".to_string(),
            prefix: "statistics".to_string(),
            base_path_prefix: "/statistics".to_string(),
        })
        .unwrap();

        let ts = Utc.with_ymd_and_hms(2026, 12, 3, 0, 0, 0).unwrap();
        let headers_a = client
            .signedHeaders(
                "PUT",
                "/umamoe-data/statistics/datasets.json",
                &[],
                b"{}",
                ts,
            )
            .unwrap();
        let headers_b = client
            .signedHeaders(
                "PUT",
                "/umamoe-data/statistics/datasets.json",
                &[],
                b"{}",
                ts,
            )
            .unwrap();

        assert_eq!(headers_a["authorization"], headers_b["authorization"]);
        assert_eq!(headers_a["x-amz-date"], "20261203T000000Z");
    }

    #[test]
    fn partialConfigProducesExplicitError() {
        let err = R2Config::fromCliOrEnv(
            Some("https://acct.r2.cloudflarestorage.com"),
            None,
            None,
            None,
        )
        .unwrap_err();
        assert!(err.to_string().contains("R2_ACCESS_KEY_ID"));
    }

    #[test]
    fn parsesListObjectsV2XmlPagesAndUnescapesKeys() {
        let xml = r#"<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>tok+1&amp;2</NextContinuationToken><Contents><Key>u/123/runs/manual/2026-12/a/turns/001.json.gz</Key></Contents><Contents><Key>u/123/runs/manual/2026-12/a/run.json.gz</Key></Contents></ListBucketResult>"#;
        let page = parseListObjectsV2Xml(xml);
        assert!(page.is_truncated);
        assert_eq!(page.next_continuation_token.as_deref(), Some("tok+1&2"));
        assert_eq!(
            page.keys,
            vec![
                "u/123/runs/manual/2026-12/a/turns/001.json.gz",
                "u/123/runs/manual/2026-12/a/run.json.gz"
            ]
        );
    }
}
