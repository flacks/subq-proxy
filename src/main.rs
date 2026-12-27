use std::{env, fs};
use subq_proxy::server::{Gateway, router};

fn secret(variable: &str) -> Result<Option<String>, Box<dyn std::error::Error>> {
    match env::var(variable) {
        Ok(path) => Ok(Some(fs::read_to_string(path)?.trim().to_owned())),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listen = env::var("SUBQ_LISTEN").unwrap_or_else(|_| "127.0.0.1:18081".into());
    let base = env::var("SUBQ_BASE_URL").unwrap_or_else(|_| "https://api.subq.ai/v1".into());
    let gateway = Gateway::new(
        &base,
        secret("SUBQ_API_KEY_FILE")?,
        secret("SUBQ_PROXY_KEY_FILE")?,
    )?;
    let listener = tokio::net::TcpListener::bind(&listen).await?;
    eprintln!("subq-proxy listening on {}", listener.local_addr()?);
    axum::serve(listener, router(gateway))
        .with_graceful_shutdown(async {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("SIGTERM handler");
            tokio::select! { _ = tokio::signal::ctrl_c() => (), _ = term.recv() => () }
        })
        .await?;
    Ok(())
}
