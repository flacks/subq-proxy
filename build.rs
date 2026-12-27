use std::{env, path::PathBuf, process::Command};

fn main() {
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    println!("cargo::rerun-if-changed=policy");
    let status = Command::new("blood")
        .current_dir("policy")
        .args([
            "build",
            "policy.apply",
            "--release",
            "--emit",
            "staticlib",
            "--emit-header",
        ])
        .arg(out.join("policy.h"))
        .arg("-o")
        .arg(out.join("libsubq_policy.a"))
        .status()
        .expect("install the Blood compiler to build the proxy");
    assert!(status.success(), "could not compile the gateway policy");
    println!("cargo::rustc-link-search=native={}", out.display());
    println!("cargo::rustc-link-lib=static=subq_policy");
}
