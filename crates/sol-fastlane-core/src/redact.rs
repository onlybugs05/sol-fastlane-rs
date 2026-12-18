use url::Url;

const SENSITIVE_QUERY_KEYS: &[&str] = &[
    "api-key",
    "api_key",
    "apikey",
    "key",
    "token",
    "secret",
    "auth",
    "access_token",
];

/// Masks API keys, bearer tokens, basic auth, and opaque provider path tokens in URLs
/// before writing to logs, error messages, or telemetry responses.
pub fn redact_url(raw: &str) -> String {
    let Ok(mut url) = Url::parse(raw) else {
        return raw.to_string();
    };

    if !url.username().is_empty() || url.password().is_some() {
        let _ = url.set_username("***");
        let _ = url.set_password(Some("***"));
    }

    let pairs: Vec<(String, String)> = url
        .query_pairs()
        .map(|(k, v)| {
            let lower = k.to_ascii_lowercase();
            if SENSITIVE_QUERY_KEYS.contains(&lower.as_str()) && !v.is_empty() {
                (k.into_owned(), "***".to_string())
            } else {
                (k.into_owned(), v.into_owned())
            }
        })
        .collect();

    if !pairs.is_empty() {
        url.set_query(None);
        let mut qp = url.query_pairs_mut();
        for (k, v) in pairs {
            qp.append_pair(&k, &v);
        }
    }

    let path_segments: Vec<String> = url
        .path()
        .split('/')
        .map(|seg| {
            let is_opaque_token = seg.len() >= 20
                && seg
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
                && seg.chars().any(|c| c.is_ascii_digit())
                && seg.chars().any(|c| c.is_ascii_alphabetic());
            if is_opaque_token {
                "***".to_string()
            } else {
                seg.to_string()
            }
        })
        .collect();

    if path_segments.len() > 1 {
        let joined = path_segments.join("/");
        url.set_path(&joined);
    }

    url.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sensitive_url_credentials_are_redacted() {
        let cases = [
            (
                "https://mainnet.helius-rpc.com/?api-key=secret-123456",
                "secret-123456",
            ),
            (
                "https://cool-name.solana-mainnet.quiknode.pro/a1b2c3d4e5f6g7h8i9j0k1l2/",
                "a1b2c3d4e5f6g7h8i9j0k1l2",
            ),
            (
                "https://user:s3cr3tp4ss@rpc.example.com/?token=tok_999",
                "s3cr3tp4ss",
            ),
            (
                "https://user:s3cr3tp4ss@rpc.example.com/?token=tok_999",
                "tok_999",
            ),
        ];
        for (input, secret) in cases {
            let redacted = redact_url(input);
            assert!(
                !redacted.contains(secret),
                "expected {secret} to be redacted in {redacted}"
            );
        }

        let public = redact_url("https://api.mainnet-beta.solana.com");
        assert!(public.starts_with("https://api.mainnet-beta.solana.com"));
    }
}
