//! Records the Rust version the application is built with, which exception records carry in
//! the field laravel/nightwatch fills with PHP's version.

use std::process::Command;

fn main() {
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_owned());
    let version = Command::new(rustc)
        .arg("--version")
        .output()
        .ok()
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .and_then(|output| output.split_whitespace().nth(1).map(str::to_owned))
        .unwrap_or_default();
    println!("cargo::rustc-env=NIGHTWATCH_RUSTC_VERSION={version}");
    println!("cargo::rerun-if-env-changed=RUSTC");
}
