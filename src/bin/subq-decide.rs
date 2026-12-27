use serde_json::Value;
use std::{
    env, fs,
    io::{self, Read},
    path::PathBuf,
    time::Duration,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if env::args().any(|a| a == "--help" || a == "-h") {
        println!(
            "subq-decide < request.json\n\nReads a SubQ Snap decision JSON request from stdin; prints JSON to stdout.\nSUBQ_GATEWAY_URL: base URL (default http://127.0.0.1:18081)\nSUBQ_GATEWAY_KEY_FILE: bearer-key file (default ~/.config/subq-proxy/api-key)"
        );
        return Ok(());
    }
    let base = env::var("SUBQ_GATEWAY_URL").unwrap_or_else(|_| "http://127.0.0.1:18081".into());
    let url = reqwest::Url::parse(&format!("{}/v1/systemone", base.trim_end_matches('/')))?;
    let local = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    if (url.scheme() != "https" && !(url.scheme() == "http" && local))
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("Gateway must use HTTPS (HTTP allowed only on loopback), without credentials, query or fragment".into());
    }
    let path = match env::var_os("SUBQ_GATEWAY_KEY_FILE") {
        Some(path) => PathBuf::from(path),
        None => env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from(env::var_os("HOME").unwrap_or_default()).join(".config")
            })
            .join("subq-proxy/api-key"),
    };
    let key = fs::read_to_string(path).map_err(|_| "Could not read gateway key file")?;
    let mut body = String::new();
    io::stdin()
        .take(13 * 1024 * 1024 + 1)
        .read_to_string(&mut body)?;
    if body.len() > 13 * 1024 * 1024 {
        return Err("Decision request exceeds 13 MiB".into());
    }
    let mut request: Value = serde_json::from_str(&body).map_err(|_| "Invalid decision JSON")?;
    subq_proxy::decisions::validate(&mut request).map_err(|e| e.message)?;
    let response = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(300))
        .build()?
        .post(url)
        .bearer_auth(key.trim())
        .json(&request)
        .send()
        .await
        .map_err(|_| "Gateway request failed")?;
    let status = response.status();
    let value: Value = response
        .json()
        .await
        .map_err(|_| "Invalid gateway JSON response")?;
    println!("{}", serde_json::to_string(&value)?);
    if !status.is_success() {
        return Err(format!("Gateway returned HTTP {}", status.as_u16()).into());
    }
    Ok(())
}
